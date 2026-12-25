import threading
import time
import typing

import pytest
import rclpy.clock
import rclpy.executors
import rclpy.node
import rclpy.parameter
import rclpy.timer
from rosgraph_msgs.msg import Clock

Seen = list[tuple[object, ...]]


def _executor(kind: str) -> rclpy.executors.Executor:
    from arena_rclpy_mixins.spin import create_executor

    return {"events": create_executor, "single": rclpy.executors.SingleThreadedExecutor}[kind]()


def _none(seen: Seen, fired: threading.Event) -> typing.Callable[..., object]:
    def callback() -> None:
        seen.append(())
        fired.set()

    return callback


def _positional(seen: Seen, fired: threading.Event) -> typing.Callable[..., object]:
    def callback(info: rclpy.timer.TimerInfo) -> None:
        seen.append((info,))
        fired.set()

    return callback


def _variadic(seen: Seen, fired: threading.Event) -> typing.Callable[..., object]:
    def callback(*args: object) -> None:
        seen.append(args)
        fired.set()

    return callback


def _keyword(seen: Seen, fired: threading.Event) -> typing.Callable[..., object]:
    def callback(*, info: rclpy.timer.TimerInfo) -> None:
        seen.append((info,))
        fired.set()

    return callback


def _coroutine(seen: Seen, fired: threading.Event) -> typing.Callable[..., object]:
    async def callback(info: rclpy.timer.TimerInfo) -> None:
        seen.append((info,))
        fired.set()

    return callback


SHAPES = {
    "none": (_none, {"events": 0, "single": 0}),
    "positional": (_positional, {"events": 1, "single": 1}),
    "variadic": (_variadic, {"events": 1, "single": 0}),
    "keyword": (_keyword, {"single": 1}),
    "coroutine": (_coroutine, {"events": 1, "single": 1}),
}
CASES = [(shape, kind) for shape, (_, counts) in SHAPES.items() for kind in counts]


def _fire(kind: str, shape: str, node: rclpy.node.Node, timer_clock: rclpy.clock.Clock | None, tick: typing.Callable[[], None]) -> None:
    make, counts = SHAPES[shape]
    seen: Seen = []
    fired = threading.Event()
    executor = _executor(kind)
    executor.add_node(node)
    spinner = threading.Thread(target=executor.spin, daemon=True)
    timer = node.create_timer(0.02, make(seen, fired), clock=timer_clock)
    spinner.start()
    try:
        deadline = time.monotonic() + 10.0
        while not fired.is_set():
            assert time.monotonic() < deadline, "the timer never called back"
            assert spinner.is_alive(), "the executor died on the timer callback"
            tick()
            time.sleep(0.005)
        assert len(seen[0]) == counts[kind]
        assert all(isinstance(argument, rclpy.timer.TimerInfo) for argument in seen[0])
    finally:
        timer.cancel()
        executor.shutdown()
        spinner.join(timeout=5.0)
        node.destroy_node()


@pytest.mark.parametrize(("shape", "kind"), CASES)
def test_timer_callback_of_each_shape_fires_on_the_wall_clock(shape: str, kind: str) -> None:
    from arena_rclpy_mixins.Time import TimeNode

    _fire(kind, shape, TimeNode(f"shape_wall_{shape}_{kind}"), None, lambda: None)


@pytest.mark.parametrize(("shape", "kind"), CASES)
@pytest.mark.parametrize("wall_timer", [False, True])
def test_timer_callback_of_each_shape_fires_under_sim_time(shape: str, kind: str, wall_timer: bool) -> None:
    from arena_rclpy_mixins.Time import Time, TimeNode

    name = f"shape_sim_{shape}_{kind}_{int(wall_timer)}"
    node = TimeNode(name, parameter_overrides=[rclpy.parameter.Parameter("use_sim_time", value=True)])
    driver = rclpy.node.Node(f"{name}_driver")
    clock = driver.create_publisher(Clock, "/clock", 10)
    now = [0.0]

    def tick() -> None:
        now[0] += 0.01
        clock.publish(Clock(clock=Time.from_float(now[0]).to_msg()))

    try:
        _fire(kind, shape, node, rclpy.clock.Clock() if wall_timer else None, tick)
    finally:
        driver.destroy_node()


@pytest.mark.parametrize("shape", sorted(SHAPES))
def test_a_late_timer_is_invoked_with_the_arguments_its_shape_takes(shape: str) -> None:
    import asyncio

    from arena_rclpy_mixins.Time import _gated, _invoke

    make, _ = SHAPES[shape]
    seen: Seen = []
    info = rclpy.timer.TimerInfo()
    result = _invoke(_gated(make(seen, threading.Event()), lambda: True), info)
    if asyncio.iscoroutine(result):
        asyncio.run(result)
    assert seen == [() if shape in ("none", "variadic") else (info,)]
