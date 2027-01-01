"""Child process for test_spin_teardown: exercises spin.py teardown paths under a real rclpy context."""

from __future__ import annotations

import asyncio
import contextlib
import ctypes
import gc
import os
import pathlib
import subprocess
import sys
import threading
import time
import traceback

import rclpy
import rclpy.node
from arena_rclpy_mixins import spin
from arena_rclpy_mixins.node import ArenaMixinNode
from arena_rclpy_mixins.spin import create_executor, run_main, spin_context, spin_node, start_loop_watchdog
from example_interfaces.action import Fibonacci
from std_msgs.msg import String
from std_srvs.srv import SetBool

_STALL_S = 12.0
_DEADLINE_BLOCK_S = 5.0
_DEADLINE_S = 1.5
_SLOW_PUBLISH_S = 0.005
_CROWD = 300


class Storm(ArenaMixinNode):
    """Fire-and-forget publish tasks at 100 Hz, the shape of humansim's interpolation loop."""

    async def setup(self) -> None:
        self._pub = self.create_publisher(String, "teardown_probe", 10)
        self._storm = asyncio.create_task(self._run())
        print("READY", flush=True)

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            loop.create_task(self._publish_once())
            await asyncio.sleep(0.01)

    async def _publish_once(self) -> None:
        self._pub.publish(String(data="tick"))


class SlowTeardown(Storm):
    """Storm whose teardown announces itself and takes a second."""

    async def teardown(self) -> None:
        print("TEARDOWN", flush=True)
        await asyncio.sleep(1.0)


class WaitingSetup(ArenaMixinNode):
    """Waits for an action server that never comes, in a setup its teardown destroys the client of."""

    async def setup(self) -> None:
        self._action = self.create_action_client_wrapper(Fibonacci, "teardown_never_served")
        print("READY", flush=True)
        await self._action.ensure()

    async def teardown(self) -> None:
        self._action.client.destroy()
        await asyncio.sleep(1.0)
        print("TORN DOWN", flush=True)


class BrokenWait(ArenaMixinNode):
    """Loses its action client in the middle of the wait while nothing is stopping."""

    async def setup(self) -> None:
        action = self.create_action_client_wrapper(Fibonacci, "teardown_never_served")
        asyncio.get_running_loop().call_later(0.5, action.client.destroy)
        await action.ensure()


class Requester(ArenaMixinNode):
    """Keepalive publish loop, with a sync timer callback that requests shutdown, the shape of the task generator."""

    async def setup(self) -> None:
        self._pub = self.create_publisher(String, "teardown_request", 10)
        self._keepalive = asyncio.create_task(self._run())
        self._timer = self.create_timer(0.3, self._request)

    async def _run(self) -> None:
        try:
            while True:
                await asyncio.sleep(0.005)
                self._pub.publish(String(data="tick"))
        except asyncio.CancelledError:
            pass
        except Exception:
            traceback.print_exc()

    def _request(self) -> None:
        self._timer.cancel()
        self.request_shutdown("test")

    async def teardown(self) -> None:
        print("TEARDOWN", flush=True)


_IGNORE_SIGNALS = "import os, pathlib, signal, sys, time; signal.signal(signal.SIGINT, signal.SIG_IGN); signal.signal(signal.SIGTERM, signal.SIG_IGN); pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(120)"


class StubbornChildren(ArenaMixinNode):
    """Launches a process that ignores SIGINT and SIGTERM, and starts one in its own session that no signal reaches."""

    def __init__(self, name: str, out: pathlib.Path) -> None:
        super().__init__(name)
        self._out = out

    async def setup(self) -> None:
        import launch

        launched = self._out / "launched"
        await self.do_launch_tracked(launch.LaunchDescription([launch.actions.ExecuteProcess(cmd=[sys.executable, "-c", _IGNORE_SIGNALS, str(launched)])]))
        self._loner = subprocess.Popen(["sleep", "120"], start_new_session=True)
        (self._out / "loner").write_text(str(self._loner.pid))
        while not launched.exists():
            await asyncio.sleep(0.05)
        print("READY", flush=True)


_LOG_SIGNALS = """
import os, pathlib, signal, sys, time
log, name = pathlib.Path(sys.argv[1]) / "signals", sys.argv[2]
def stop(signum, _frame):
    with log.open("a") as f:
        f.write(f"{name} {signal.Signals(signum).name}\\n")
    time.sleep(0.5)
    with log.open("a") as f:
        f.write(f"{name} gone\\n")
    os._exit(0)
for sig in (signal.SIGINT, signal.SIGTERM):
    signal.signal(sig, stop)
(log.parent / name).touch()
time.sleep(120)
"""


class OrderedLaunches(ArenaMixinNode):
    """Runs two launches and stops the consumer before the source."""

    def __init__(self, name: str, out: pathlib.Path) -> None:
        super().__init__(name)
        self._out = out

    async def setup(self) -> None:
        import launch

        self._launches = [await self.do_launch_tracked(launch.LaunchDescription([launch.actions.ExecuteProcess(cmd=[sys.executable, "-c", _LOG_SIGNALS, str(self._out), name])])) for name in ("consumer", "source")]
        while not all((self._out / name).exists() for name in ("consumer", "source")):
            await asyncio.sleep(0.05)
        print("READY", flush=True)

    async def teardown(self) -> None:
        for handle in self._launches:
            await handle.shutdown()


class RunningCallback(ArenaMixinNode):
    """Has a coroutine callback running when the signal arrives."""

    async def setup(self) -> None:
        self.create_timer(0.05, self.ros_callback(self._wait))

    async def _wait(self) -> None:
        print("READY", flush=True)
        await asyncio.sleep(120)


class Stall(ArenaMixinNode):
    """Block the loop past the watchdog threshold, then report back."""

    async def setup(self) -> None:
        print("READY", flush=True)
        self._stall = asyncio.create_task(self._block())

    async def _block(self) -> None:
        time.sleep(_STALL_S)
        print("RESUMED", flush=True)


class Deadline(ArenaMixinNode):
    """Block the loop past a short watchdog deadline; on_deadline exits the process."""

    async def setup(self) -> None:
        loop = asyncio.get_running_loop()
        start_loop_watchdog(loop, self, deadline_s=_DEADLINE_S, on_deadline=lambda: os._exit(7))
        self._stall = asyncio.create_task(self._block())

    async def _block(self) -> None:
        time.sleep(_DEADLINE_BLOCK_S)


class Swallow(ArenaMixinNode):
    """Setup that swallows its cancellation and returns."""

    async def setup(self) -> None:
        print("READY", flush=True)
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            pass


class NestedCleanup(ArenaMixinNode):
    """Setup whose nested cleanups each wait for an answer that never comes."""

    async def setup(self) -> None:
        print("READY", flush=True)
        await self._wait(12)

    async def _wait(self, depth: int) -> None:
        try:
            if depth:
                await self._wait(depth - 1)
            await asyncio.sleep(3600)
        finally:
            await asyncio.sleep(60)


class EndlessTeardown(Storm):
    """Teardown that swallows every cancellation and goes on."""

    async def teardown(self) -> None:
        while True:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(3600)


class Failing(ArenaMixinNode):
    """An async timer callback raises once the executor spins."""

    async def setup(self) -> None:
        self._timer = self.create_timer(0.05, self._fail)

    async def _fail(self) -> None:
        raise RuntimeError("callback failed")


class SelfStop(ArenaMixinNode):
    """Shuts rclpy down from its own setup while the executor spins."""

    async def setup(self) -> None:
        self._pub = self.create_publisher(String, "teardown_probe", 10)
        rclpy.try_shutdown()


class FailingDuringSetup(Failing):
    """The callback raises while the setup still waits, whose end says whether rclpy was up and the launches still to be killed."""

    _launches_killed = False

    async def setup(self) -> None:
        await super().setup()
        try:
            await asyncio.sleep(3600)
        finally:
            print(f"SETUP ENDED ok={rclpy.ok()} launches_killed={self._launches_killed}", flush=True)

    async def kill_launches(self) -> None:
        self._launches_killed = True
        await super().kill_launches()


class FailingSetup(ArenaMixinNode):
    """Setup that fails by itself once the stop arrived, before the loop handles it."""

    async def setup(self) -> None:
        print("READY", flush=True)
        while not self.stopping:
            time.sleep(0.01)
        raise RuntimeError("late setup failure")


class LostFailure(ArenaMixinNode):
    """Drops a failed future in a reference cycle and collects it while the context lock is held."""

    def _collect(self) -> None:
        with self.context._lock:
            gc.collect()

    async def setup(self) -> None:
        gc.disable()
        failed = asyncio.get_running_loop().create_future()
        failed.set_exception(ValueError("lost failure"))
        lost: list[object] = [failed]
        lost.append(lost)
        del failed, lost
        collecting = threading.Thread(target=self._collect, daemon=True)
        collecting.start()
        collecting.join(10.0)
        if collecting.is_alive():
            os._exit(9)
        gc.enable()
        self.request_shutdown("collected")


class Plain(rclpy.node.Node):
    """Plain node with a timer, publishers and a service."""

    def __init__(self, publish_delay_s: float = 0.0) -> None:
        super().__init__("teardown_plain")
        self._publish_delay_s = publish_delay_s
        self._pubs = [self.create_publisher(String, f"teardown_plain_{i}", 10) for i in range(40)]
        self.create_service(SetBool, "teardown_plain_flag", lambda req, res: res)
        self._ready = False
        self.create_timer(0.05, self._tick)

    def _tick(self) -> None:
        for pub in self._pubs:
            pub.publish(String(data="tick"))
            time.sleep(self._publish_delay_s)
        if not self._ready:
            self._ready = True
            print("READY", flush=True)


class Waiting(Plain):
    """Plain node that, asked to stop, waits for three more ticks of its timer."""

    def __init__(self) -> None:
        super().__init__()
        self._ticks = 0

    def _tick(self) -> None:
        super()._tick()
        self._ticks += 1

    def await_ticks(self) -> None:
        wanted = self._ticks + 3
        deadline = time.monotonic() + 10.0
        while self._ticks < wanted and time.monotonic() < deadline:
            time.sleep(0.01)
        print(f"TICKED {self._ticks >= wanted}", flush=True)


class Idle(rclpy.node.Node):
    """Node that reports ready from a one-shot timer and then leaves the executor idle."""

    def __init__(self) -> None:
        super().__init__("teardown_idle")
        self._timer = self.create_timer(0.05, self._ready)

    def _ready(self) -> None:
        self._timer.cancel()
        print("READY", flush=True)


class Crowded(rclpy.node.Node):
    """Node with hundreds of subscriptions and a one-shot ready timer."""

    def __init__(self) -> None:
        super().__init__("teardown_crowded")
        self._subs = [self.create_subscription(String, f"teardown_crowded_{i}", lambda _msg: None, 10) for i in range(_CROWD)]
        self._timer = self.create_timer(0.05, self._ready)

    def _ready(self) -> None:
        self._timer.cancel()
        print("READY", flush=True)


class SlowFinalizer:
    """Hold interpreter finalization open after signal handlers are reset."""

    def __del__(self, write=os.write, sleep=time.sleep) -> None:
        write(1, b"FINALIZING\n")
        sleep(1.0)


_FINALIZER: SlowFinalizer | None = None


def main() -> None:
    global _FINALIZER
    mode = sys.argv[1]
    if mode == "async_storm":
        Storm.run_main("teardown_storm")
    elif mode == "async_slow_teardown":
        SlowTeardown.run_main("teardown_slow")
    elif mode == "async_waiting_setup":
        WaitingSetup.run_main("teardown_waiting_setup")
    elif mode == "async_broken_wait":
        BrokenWait.run_main("teardown_broken_wait")
    elif mode == "async_linger":
        run_main(Storm, "teardown_storm")
        print("RETURNED", flush=True)
        time.sleep(1.0)
    elif mode == "async_finalize":
        run_main(Storm, "teardown_storm")
        _FINALIZER = SlowFinalizer()
    elif mode == "async_native_exit":
        libc = ctypes.CDLL(None)
        libc.__cxa_atexit(libc.abort, None, None)
        Storm.run_main("teardown_storm")
    elif mode == "async_request":
        Requester.run_main("teardown_request")
    elif mode == "async_stubborn_children":
        StubbornChildren.run_main("teardown_stubborn", pathlib.Path(sys.argv[2]))
    elif mode == "async_running_callback":
        RunningCallback.run_main("teardown_running_callback")
    elif mode == "async_ordered_launches":
        OrderedLaunches.run_main("teardown_ordered", pathlib.Path(sys.argv[2]))
    elif mode == "async_stall":
        Stall.run_main("teardown_stall")
    elif mode == "watchdog_deadline":
        Deadline.run_main("teardown_deadline")
    elif mode == "async_swallowed_cancel":
        Swallow.run_main("teardown_swallow")
    elif mode == "async_self_stop":
        SelfStop.run_main("teardown_self_stop")
    elif mode == "async_nested_cleanup":
        NestedCleanup.run_main("teardown_nested")
    elif mode == "async_endless_teardown":
        spin._TEARDOWN_DEADLINE_S = 2.0
        EndlessTeardown.run_main("teardown_endless")
    elif mode == "callback_failure":
        Failing.run_main("teardown_callback_failure")
    elif mode == "callback_failure_during_setup":
        FailingDuringSetup.run_main("teardown_callback_failure")
    elif mode == "async_failing_setup":
        FailingSetup.run_main("teardown_failing_setup")
    elif mode == "async_lost_failure":
        LostFailure.run_main("teardown_lost_failure")
    elif mode == "sync_events":
        rclpy.init()
        spin_node(Plain(), executor=create_executor())
    elif mode == "sync_events_before_stop":
        rclpy.init()
        waiting = Waiting()
        spin_node(waiting, executor=create_executor(), before_stop=waiting.await_ticks)
    elif mode == "sync_events_linger":
        rclpy.init()
        spin_node(Plain(), executor=create_executor())
        print("RETURNED", flush=True)
        time.sleep(1.0)
    elif mode == "sync_global_finalize":
        rclpy.init()
        spin_node(Plain())
        _FINALIZER = SlowFinalizer()
    elif mode == "sync_events_slow":
        rclpy.init()
        spin_node(Plain(_SLOW_PUBLISH_S), executor=create_executor())
    elif mode == "sync_global_slow":
        rclpy.init()
        spin_node(Plain(_SLOW_PUBLISH_S))
    elif mode == "sync_events_idle":
        rclpy.init()
        spin_node(Idle(), executor=create_executor())
    elif mode == "sync_global_idle":
        rclpy.init()
        spin_node(Idle())
    elif mode == "sync_events_crowded":
        rclpy.init()
        sys.setswitchinterval(1e-6)
        spin_node(Crowded(), executor=create_executor())
    elif mode == "sync_late":
        rclpy.init()
        with spin_context():
            rclpy.shutdown()
            raise RuntimeError("late callback")
    elif mode == "sync_real":
        rclpy.init()
        with spin_context():
            raise RuntimeError("real failure")
    else:
        raise SystemExit(f"unknown mode {mode}")


if __name__ == "__main__":
    main()
