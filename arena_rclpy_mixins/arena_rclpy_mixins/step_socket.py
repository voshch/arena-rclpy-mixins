"""Serve physics step requests over a UNIX seqpacket socket, each on the thread of its connection."""

from __future__ import annotations

import contextlib
import errno
import fcntl
import os
import socket
import stat
import struct
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import Future, wait
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from rclpy.guard_condition import GuardCondition
    from rclpy.node import Node

STEP_LINK_ENV = "ARENA_STEP_LINK"
TAKEOVER_S = 5.0
REQUEST = struct.Struct("<I")
REPLY = struct.Struct("<?d")
_POLL_S = 0.05


def socket_path() -> str:
    """Per-domain socket path."""
    return f"/tmp/arena-step-{int(os.environ.get('ROS_DOMAIN_ID') or 0)}.sock"


def enabled() -> bool:
    """Serve the socket unless ARENA_STEP_LINK is ros."""
    return os.environ.get(STEP_LINK_ENV, "") != "ros"


def _served(path: str) -> bool:
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    try:
        probe.connect(path)
    except OSError:
        return False
    finally:
        probe.close()
    return True


@contextlib.contextmanager
def _path_lock(path: str) -> Iterator[None]:
    """Hold `<path>.<uid>.lock`, under which a user's servers bind and remove the socket file, the lock file stays."""
    fd = os.open(f"{path}.{os.getuid()}.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


class OnExecutor:
    """Callable that runs `step(n)` from any thread on the executor spinning `node`, after the messages already queued there."""

    def __init__(self, node: Node, step: Callable[[int], float]) -> None:
        self._node = node
        self._step = step
        self._context = node.context
        self._pending: deque[tuple[int, Future[float]]] = deque()
        self._guard: GuardCondition | None = None
        self._guard_lock = threading.Lock()

    def _run(self) -> None:
        while self._pending:
            n, future = self._pending.popleft()
            try:
                future.set_result(self._step(n))
            except Exception as exc:
                future.set_exception(exc)

    def _wake(self) -> None:
        """Hand the pending steps to the node's executor, if it has one: a task on an EventsExecutor, else a guard condition, whose trigger rmw_fastrtps can lose."""
        from rclpy.impl.implementation_singleton import rclpy_implementation

        executor = self._node.executor
        if executor is None:
            return
        if isinstance(executor, rclpy_implementation.EventsExecutor):
            executor.create_task(self._run)
            return
        with self._guard_lock:
            if self._guard is None:
                self._guard = self._node.create_guard_condition(self._run)
                executor.wake()
        self._guard.trigger()

    def __call__(self, n: int) -> float:
        future: Future[float] = Future()
        self._pending.append((n, future))
        self._wake()
        while not wait([future], _POLL_S).done:
            if not self._context.ok():
                raise RuntimeError("the node context shut down before the step ran")
            if self._pending:
                self._wake()
        return future.result()


class StepSocket:
    """Accept step clients and answer each request with `step(n)`, the sim time after n steps."""

    def __init__(self, path: str, step: Callable[[int], float], log_error: Callable[[str], object], takeover_s: float = TAKEOVER_S) -> None:
        self._path = path
        self._step = step
        self._log_error = log_error
        self._conns: set[socket.socket] = set()
        self._conns_lock = threading.Lock()
        self._closed = False
        self._takeover_s = takeover_s
        deadline = time.monotonic() + takeover_s
        while not self._take(time.monotonic() >= deadline):
            time.sleep(_POLL_S)
        threading.Thread(target=self._accept, name="step_socket", daemon=True).start()

    def _take(self, force: bool) -> bool:
        """Listen on the path unless another server answers there, with `force` even then."""
        path = self._path
        with _path_lock(path):
            if _served(path):
                if not force:
                    return False
                self._log_error(f"step link: another server still answers on {path} after {self._takeover_s:g} s, taking the path over")
            with contextlib.suppress(FileNotFoundError):
                if not stat.S_ISSOCK(os.lstat(path).st_mode):
                    raise FileExistsError(errno.EEXIST, "not a socket", path)
                os.unlink(path)
            self._listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
            self._listener.bind(path)
            os.chmod(path, 0o600)
            self._inode = os.stat(path).st_ino
            self._listener.listen(4)
        return True

    def _accept(self) -> None:
        while True:
            try:
                conn, _ = self._listener.accept()
            except OSError:
                return
            with self._conns_lock:
                if self._closed:
                    conn.close()
                    return
                self._conns.add(conn)
            threading.Thread(target=self._read, args=(conn,), name="step_socket_conn", daemon=True).start()

    def _read(self, conn: socket.socket) -> None:
        with conn:
            while True:
                try:
                    data = conn.recv(REQUEST.size, socket.MSG_TRUNC)
                except OSError:
                    break
                if len(data) != REQUEST.size:
                    if data:
                        self._log_error(f"step link: dropped a client that sent a {len(data)} byte request")
                    break
                n = REQUEST.unpack(data)[0]
                try:
                    sim_time, ok = self._step(n), True
                except Exception as exc:
                    self._log_error(f"step link: Step({n}) failed: {exc!r}")
                    sim_time, ok = 0.0, False
                try:
                    conn.send(REPLY.pack(ok, sim_time))
                except OSError:
                    break
        with self._conns_lock:
            self._conns.discard(conn)

    def close(self) -> None:
        with self._conns_lock:
            if self._closed:
                return
            self._closed = True
            conns, self._conns = self._conns, set()
        try:
            with _path_lock(self._path):
                if os.stat(self._path).st_ino == self._inode:
                    os.unlink(self._path)
        except FileNotFoundError:
            pass
        except OSError as exc:
            self._log_error(f"step link: cannot remove {self._path}: {exc!r}")
        with contextlib.suppress(OSError):
            self._listener.shutdown(socket.SHUT_RDWR)
        self._listener.close()
        for conn in conns:
            with contextlib.suppress(OSError):
                conn.shutdown(socket.SHUT_RDWR)


def serve(path: str, step: Callable[[int], float], log_error: Callable[[str], object], takeover_s: float = TAKEOVER_S) -> StepSocket | None:
    """A StepSocket on path, or None with the error logged when the path cannot be served."""
    try:
        return StepSocket(path, step, log_error, takeover_s)
    except OSError as exc:
        log_error(f"step link: cannot serve {path}, steps go over ros only: {exc!r}")
        return None
