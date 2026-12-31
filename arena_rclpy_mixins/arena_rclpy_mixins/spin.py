"""Process-spin helpers: clean rclpy teardown across SIGINT/SIGTERM."""

from __future__ import annotations

import asyncio
import asyncio.base_subprocess
import atexit
import contextlib
import errno
import faulthandler
import functools
import gc
import os
import signal
import socket
import sys
import threading
import time
import traceback
import typing
from collections.abc import Callable, Iterable, Iterator, Sequence

import rclpy
import rclpy.context
import rclpy.executors
import rclpy.node
import rclpy.signals
from rclpy.exceptions import InvalidHandle
from rclpy.executors import ExternalShutdownException
from rclpy.impl.implementation_singleton import rclpy_implementation as _rclpy
from rclpy.signals import SignalHandlerOptions

from arena_rclpy_mixins.events_executor import DrainingEventsExecutor
from arena_rclpy_mixins.stop_budget import CANCEL_S, LAUNCH_STOP_S

if typing.TYPE_CHECKING:
    from arena_rclpy_mixins import ArenaMixinNode

_LOOP_STALL_S = 10.0
_LOOP_BEAT_S = 1.0
_TEARDOWN_DEADLINE_S = 120.0
_CANCEL_AGAIN_S = 0.1
_CALLBACK_ERROR_REPEAT_S = 1.0


def create_executor() -> rclpy.executors.Executor:
    """EventsExecutor on the default context whose nodes may drop entities while it spins."""
    return typing.cast(rclpy.executors.Executor, DrainingEventsExecutor(rclpy.get_default_context()))


@contextlib.contextmanager
def spin_context(
    *,
    executor: rclpy.executors.Executor | None = None,
) -> Iterator[None]:
    """Wrap a custom mainloop: swallow shutdown-time exceptions, shut down executor + rclpy on exit."""
    try:
        yield
    except (KeyboardInterrupt, ExternalShutdownException):
        pass
    except Exception:
        if rclpy.ok():
            raise
    finally:
        with contextlib.suppress(KeyboardInterrupt):
            if executor is not None:
                executor.shutdown()
            if rclpy.ok():
                rclpy.shutdown()


@contextlib.contextmanager
def _shutdown_executor_on_signal(executor: rclpy.executors.Executor, before_stop: Callable[[], None] | None = None) -> Iterator[Callable[[], None]]:
    """Route SIGINT and SIGTERM to `before_stop` and executor.shutdown() from a helper thread, ignore SIGINT once one arrived, and yield a shutdown serialized with the helper's."""
    lock = threading.Lock()

    def _shutdown() -> None:
        with lock:
            executor.shutdown()

    if threading.current_thread() is not threading.main_thread():
        yield _shutdown
        return
    rclpy.signals.uninstall_signal_handlers()
    previous = {sig: signal.signal(sig, lambda _signum, _frame: None) for sig in (signal.SIGINT, signal.SIGTERM)}
    reader, writer = socket.socketpair()
    writer.setblocking(False)
    previous_fd = signal.set_wakeup_fd(writer.fileno(), warn_on_full_buffer=False)
    signalled = threading.Event()

    def _watch() -> None:
        while (data := reader.recv(1)) != b"\0":
            if data[0] in (signal.SIGINT, signal.SIGTERM):
                if before_stop is not None and not signalled.is_set():
                    before_stop()
                signalled.set()
                _shutdown()

    watcher = threading.Thread(target=_watch, name="spin_signal_watch", daemon=True)
    watcher.start()
    try:
        yield _shutdown
    finally:
        signal.set_wakeup_fd(previous_fd)
        writer.send(b"\0")
        watcher.join()
        reader.close()
        writer.close()
        signal.signal(signal.SIGTERM, previous[signal.SIGTERM])
        signal.signal(signal.SIGINT, signal.SIG_IGN if signalled.is_set() else previous[signal.SIGINT])


def exit_now(code: int = 0) -> typing.NoReturn:
    """Leave the process after its nodes shut down: flush the streams, run the atexit handlers and skip the native finalization."""
    sys.stdout.flush()
    sys.stderr.flush()
    atexit._run_exitfuncs()
    os._exit(code)


def spin_node(node: rclpy.node.Node, *, executor: rclpy.executors.Executor | None = None, before_stop: Callable[[], None] | None = None) -> None:
    """Spin a single node until shutdown, on the given executor or the global one, which still spins while `before_stop` runs on the first signal."""
    if executor is None:
        executor = rclpy.get_global_executor()
    with _shutdown_executor_on_signal(executor, before_stop) as shutdown, spin_context():
        try:
            executor.add_node(node)
            executor.spin()
        finally:
            with contextlib.suppress(KeyboardInterrupt):
                shutdown()
                executor.remove_node(node)
                node.destroy_node()


def _guarded(node: rclpy.node.Node, callback: Callable[..., typing.Any]) -> Callable[..., typing.Any]:
    """`callback` with an exception logged on the node instead of raised, a service then answers with its response as it stands."""

    @functools.wraps(callback)
    def call(*args: object) -> object:
        try:
            return callback(*args)
        except Exception:
            if not node.context.ok():
                raise
            node.get_logger().error(f"exception in a callback:\n{traceback.format_exc()}", throttle_duration_sec=_CALLBACK_ERROR_REPEAT_S)
            return args[-1] if args else None

    return call


def spin_nodes(nodes: Sequence[rclpy.node.Node]) -> None:
    """Spin several nodes on one events executor until shutdown, an exception in a callback they hold now is logged for its node and the spin goes on."""
    executor = create_executor()
    with _shutdown_executor_on_signal(executor) as shutdown, spin_context():
        try:
            for node in nodes:
                for entity in (*node.subscriptions, *node.timers, *node.services):
                    if entity.callback is not None:
                        entity.callback = _guarded(node, entity.callback)
                executor.add_node(node)
            executor.spin()
        finally:
            with contextlib.suppress(KeyboardInterrupt):
                shutdown()
                for node in nodes:
                    executor.remove_node(node)
                    node.destroy_node()


def _close_subprocess_transports() -> None:
    # gc walk: pipe transports are in loop._transports but BaseSubprocessTransport itself isn't.
    for obj in gc.get_objects():
        if isinstance(obj, asyncio.base_subprocess.BaseSubprocessTransport):
            with contextlib.suppress(Exception):
                obj.close()


def _descendants(root: int) -> list[int]:
    """Pids of the live, non-zombie descendants of `root`, read from /proc."""
    children: dict[int, list[int]] = {}
    for entry in os.scandir("/proc"):
        if not entry.name.isdigit():
            continue
        try:
            with open(f"/proc/{entry.name}/stat", "rb") as f:
                fields = f.read().rsplit(b")", 1)[1].split()
        except OSError:
            continue
        if fields[0] != b"Z":
            children.setdefault(int(fields[1]), []).append(int(entry.name))
    found: list[int] = []
    todo = [root]
    while todo:
        for child in children.get(todo.pop(), ()):
            found.append(child)
            todo.append(child)
    return found


def _kill_leftovers(node: ArenaMixinNode) -> None:
    """SIGKILL every process this one still has below it, and the process groups those lead, naming them in one log line."""
    pids = _descendants(os.getpid())
    if not pids:
        return
    own_group = os.getpgrp()
    killed = []
    for pid in pids:
        try:
            with open(f"/proc/{pid}/comm") as f:
                name = f.read().strip()
            if os.getpgid(pid) == pid != own_group:
                os.killpg(pid, signal.SIGKILL)
            os.kill(pid, signal.SIGKILL)
        except OSError:
            continue
        killed.append(f"{name}[{pid}]")
    if killed:
        node.get_logger().warning(f"killed {len(killed)} process(es) left after the launches stopped: {', '.join(killed)}")


async def _cancel_all(tasks: Iterable[asyncio.Task]) -> None:
    """Cancel the tasks, giving their cleanup half of CANCEL_S and cancelling what it still waits on in the other half."""
    left = set(tasks)
    loop = asyncio.get_running_loop()
    start = loop.time()
    pause = CANCEL_S / 2
    while left and loop.time() - start < CANCEL_S:
        for task in left:
            task.cancel()
        done, left = await asyncio.wait(left, timeout=pause)
        for task in done:
            if not task.cancelled():
                task.exception()
        pause = _CANCEL_AGAIN_S


def _suppress_shutdown_noise(ros: rclpy.context.Context, loop: asyncio.AbstractEventLoop, context: dict) -> None:
    """Exception handler of the event loop, runs inside garbage collection too and so never takes the lock of `ros`."""
    exc = context.get("exception")
    if isinstance(exc, asyncio.InvalidStateError):
        return
    if ros.handle is None or not ros.handle.ok():
        if isinstance(exc, AssertionError | InvalidHandle | _rclpy.RCLError):
            return
        if isinstance(exc, OSError) and exc.errno == errno.EBADF:
            return
    loop.default_exception_handler(context)


def _watch_loop(
    loop: asyncio.AbstractEventLoop,
    node: ArenaMixinNode,
    stop: threading.Event,
    *,
    deadline_s: float | None = None,
    on_deadline: Callable[[], None] | None = None,
) -> None:
    """Dump all threads once when the loop stops beating for _LOOP_STALL_S; past deadline_s, dump again and call on_deadline once."""
    last_beat = time.monotonic()
    dumped = False
    deadline_fired = False

    def _beat() -> None:
        nonlocal last_beat
        last_beat = time.monotonic()

    while not stop.wait(_LOOP_BEAT_S):
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(_beat)
        stalled = time.monotonic() - last_beat
        if stalled < _LOOP_STALL_S:
            dumped = False
        elif not dumped:
            dumped = True
            faulthandler.dump_traceback(all_threads=True)
            if not stop.is_set():
                node.get_logger().warning(f"event loop stalled for {stalled:.0f}s, dumping threads")
        if deadline_s is not None and not deadline_fired and stalled >= deadline_s:
            deadline_fired = True
            faulthandler.dump_traceback(all_threads=True)
            with contextlib.suppress(Exception):
                node.get_logger().warning(f"event loop stalled for {stalled:.0f}s past deadline {deadline_s:.0f}s")
            if on_deadline is not None:
                on_deadline()


def start_loop_watchdog(
    loop: asyncio.AbstractEventLoop,
    node: ArenaMixinNode,
    *,
    deadline_s: float | None = None,
    on_deadline: Callable[[], None] | None = None,
) -> threading.Event:
    """Start the loop-stall watchdog thread; returns its stop event."""
    stop = threading.Event()
    threading.Thread(
        target=_watch_loop,
        args=(loop, node, stop),
        kwargs={"deadline_s": deadline_s, "on_deadline": on_deadline},
        name="loop_watchdog",
        daemon=True,
    ).start()
    return stop


async def async_main(
    *,
    node_factory: Callable[[], ArenaMixinNode],
    aiomonitor: bool = False,
) -> bool:
    """Standard rclpy+asyncio entry: build node, spin in worker, await forever, tear down, and return whether the graceful teardown ran."""
    rclpy.init(signal_handler_options=SignalHandlerOptions.NO)
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(functools.partial(_suppress_shutdown_noise, rclpy.get_default_context()))

    node = node_factory()
    node.event_loop = loop
    executor = create_executor()
    executor.add_node(node)

    watchdog_stop = start_loop_watchdog(loop, node)

    def _spin() -> None:
        while rclpy.ok():
            try:
                executor.spin()
                return
            except ExternalShutdownException:
                return
            except (InvalidHandle, asyncio.CancelledError):
                continue
            except _rclpy.RCLError:
                if rclpy.ok():
                    raise
                return

    spin_future = loop.run_in_executor(None, _spin)

    setup_task = asyncio.create_task(node.setup())

    async def _app() -> None:
        await asyncio.wait({setup_task})
        if not node.stopping:
            setup_task.result()
        await asyncio.Event().wait()

    app_task = asyncio.create_task(_app())

    teardown_started = asyncio.Event()

    def _teardown_overrun() -> None:
        faulthandler.dump_traceback(all_threads=True)
        os.write(2, f"teardown did not finish within {_TEARDOWN_DEADLINE_S:.0f}s, exiting\n".encode())
        os._exit(1)

    teardown_deadline = threading.Timer(_TEARDOWN_DEADLINE_S, _teardown_overrun)
    teardown_deadline.daemon = True

    async def _end_setup() -> None:
        if not setup_task.done():
            setup_task.cancel()
            await asyncio.wait({setup_task}, timeout=CANCEL_S)

    async def _stop_node() -> None:
        await _end_setup()
        if setup_task.done() and not setup_task.cancelled() and (error := setup_task.exception()) is not None:
            node.get_logger().warning(f"setup raised while the node stopped: {error!r}")
        await node.teardown()

    async def _graceful_shutdown(cause: str) -> None:
        if teardown_started.is_set():
            return
        teardown_started.set()
        teardown_deadline.start()
        node.get_logger().info(f"{cause}, tearing down")
        stopped = asyncio.create_task(_stop_node())
        await asyncio.wait({stopped}, timeout=node.TEARDOWN_TIMEOUT_S)
        if not stopped.done():
            stopped.cancel()
            node.get_logger().warning(f"teardown did not finish within {node.TEARDOWN_TIMEOUT_S:.0f}s, going on without it")
        elif not stopped.cancelled() and (error := stopped.exception()) is not None:
            node.get_logger().warning(f"teardown raised: {error!r}")
        app_task.cancel()

    def _begin_shutdown(cause: str) -> None:
        node.stopping = True
        loop.create_task(_graceful_shutdown(cause))

    def _c_sig_handler(signum: int, _frame: object) -> None:
        node.stopping = True
        cause = f"received {signal.Signals(signum).name}"
        loop.call_soon_threadsafe(_begin_shutdown, cause)

    def _request_shutdown(reason: str) -> None:
        loop.call_soon_threadsafe(_begin_shutdown, f"shutdown requested ({reason})")

    node._shutdown_requester = _request_shutdown

    for sig, name in ((signal.SIGINT, "SIGINT"), (signal.SIGTERM, "SIGTERM")):
        loop.add_signal_handler(
            sig,
            lambda n=name: _begin_shutdown(f"received {n}"),
        )
        signal.signal(sig, _c_sig_handler)
        signal.siginterrupt(sig, False)

    cm: contextlib.AbstractContextManager[object] = contextlib.nullcontext()
    if aiomonitor:
        config = node.aiomonitor_config()
        if config is not None:
            import aiomonitor as _aiomonitor

            try:
                cm = _aiomonitor.start_monitor(loop=loop, locals=locals(), **config)
            except OSError as e:
                node.get_logger().warning(f"aiomonitor disabled: {e!r}")

    try:
        with cm:
            done, _ = await asyncio.wait([spin_future, app_task], return_when=asyncio.FIRST_COMPLETED)

        if spin_future in done:
            spin_future.result()
        if app_task in done:
            app_task.result()
    except asyncio.CancelledError:
        node.get_logger().info("Shutting down.")
    except Exception:
        node.get_logger().error(traceback.format_exc())
        raise
    finally:
        await _end_setup()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(node.kill_launches(), timeout=LAUNCH_STOP_S)
        _kill_leftovers(node)

        current = asyncio.current_task()
        pending = [t for t in asyncio.all_tasks(loop) if t is not current and not t.done()]
        await _cancel_all(pending)

        await loop.run_in_executor(None, executor.shutdown)
        with contextlib.suppress(Exception):
            await spin_future

        watchdog_stop.set()
        executor.remove_node(node)
        node.destroy_node()
        _close_subprocess_transports()
        gc.collect()
        rclpy.try_shutdown()
        teardown_deadline.cancel()
    return teardown_started.is_set()


def run_main(
    node_cls: Callable[..., ArenaMixinNode],
    /,
    *args: object,
    aiomonitor: bool = False,
    **kwargs: object,
) -> None:
    """Sync entry. Use as `def main(): run_main(MyNode)` or via the classmethod."""
    signalled = True
    with contextlib.suppress(KeyboardInterrupt):
        signalled = asyncio.run(
            async_main(
                node_factory=lambda: node_cls(*args, **kwargs),
                aiomonitor=aiomonitor,
            )
        )
    if signalled:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
