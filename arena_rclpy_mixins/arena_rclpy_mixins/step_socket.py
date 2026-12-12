"""Serve physics step requests over a UNIX seqpacket socket, each on the thread of its connection."""

from __future__ import annotations

import contextlib
import os
import socket
import struct
import threading
import time
from collections.abc import Callable

STEP_LINK_ENV = "ARENA_STEP_LINK"
TAKEOVER_S = 5.0
_REQUEST = struct.Struct("<I")
_REPLY = struct.Struct("<?d")
_POLL_S = 0.05


def socket_path() -> str:
    """Per-domain socket path."""
    return f"/tmp/arena-step-{int(os.environ.get('ROS_DOMAIN_ID', '0'))}.sock"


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


class StepSocket:
    """Accept step clients and answer each request with `step(n)`, the sim time after n steps."""

    def __init__(self, path: str, step: Callable[[int], float], log_error: Callable[[str], object], takeover_s: float = TAKEOVER_S) -> None:
        self._path = path
        self._step = step
        self._log_error = log_error
        deadline = time.monotonic() + takeover_s
        while _served(path) and time.monotonic() < deadline:
            time.sleep(_POLL_S)
        if _served(path):
            log_error(f"step link: another server still answers on {path} after {takeover_s:g} s, taking the path over")
        with contextlib.suppress(FileNotFoundError):
            os.unlink(path)
        self._listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        self._listener.bind(path)
        self._inode = os.stat(path).st_ino
        self._listener.listen(4)
        threading.Thread(target=self._accept, name="step_socket", daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                conn, _ = self._listener.accept()
            except OSError:
                return
            threading.Thread(target=self._read, args=(conn,), name="step_socket_conn", daemon=True).start()

    def _read(self, conn: socket.socket) -> None:
        while True:
            try:
                data = conn.recv(_REQUEST.size)
            except OSError:
                return
            if len(data) != _REQUEST.size:
                conn.close()
                return
            n = _REQUEST.unpack(data)[0]
            try:
                sim_time, ok = self._step(n), True
            except Exception as exc:
                self._log_error(f"step link: Step({n}) failed: {exc!r}")
                sim_time, ok = 0.0, False
            try:
                conn.send(_REPLY.pack(ok, sim_time))
            except OSError:
                conn.close()
                return

    def close(self) -> None:
        self._listener.close()
        with contextlib.suppress(FileNotFoundError):
            if os.stat(self._path).st_ino == self._inode:
                os.unlink(self._path)
