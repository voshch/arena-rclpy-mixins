from __future__ import annotations

import asyncio
import time

import rclpy
from rosgraph_msgs.msg import Clock


def _publish_until(node, publisher, seconds: float, done) -> None:
    from arena_rclpy_mixins.Time import Time

    deadline = time.monotonic() + 10.0
    while not done():
        assert time.monotonic() < deadline, "the clock message never reached the node"
        publisher.publish(Clock(clock=Time.from_float(seconds).to_msg()))
        rclpy.spin_once(node, timeout_sec=0.02)


def test_on_clock_sees_each_clock_time_after_sim_time_holds_it_until_removed() -> None:
    from arena_rclpy_mixins.Time import Time, TimeNode

    node = TimeNode("on_clock_listener")
    publisher = node.create_publisher(Clock, "/clock", 10)
    seen: list[tuple[Time, Time]] = []
    try:
        remove = node.on_clock(lambda now: seen.append((now, node.sim_time)))
        _publish_until(node, publisher, 3.5, lambda: any(now == Time.from_float(3.5) for now, _ in seen))
        assert all(now == held for now, held in seen)

        remove()
        count = len(seen)
        _publish_until(node, publisher, 4.5, lambda: node.sim_time == Time.from_float(4.5))
        assert len(seen) == count
    finally:
        node.destroy_publisher(publisher)
        node.destroy_node()


def _burst(node, publisher, seconds: list[float]) -> None:
    from arena_rclpy_mixins.Time import Time

    deadline = time.monotonic() + 10.0
    while not 0 < node.count_subscribers("/clock") <= publisher.get_subscription_count():
        assert time.monotonic() < deadline, "the clock subscriptions never matched"
        rclpy.spin_once(node, timeout_sec=0.02)
    for at in seconds:
        publisher.publish(Clock(clock=Time.from_float(at).to_msg()))


def test_on_step_sees_every_clock_time_of_a_burst_until_removed() -> None:
    from arena_rclpy_mixins.Time import Time, TimeNode

    node = TimeNode("on_step_listener")
    publisher = node.create_publisher(Clock, "/clock", 10)
    seen: list[Time] = []
    behind: list[Time] = []

    def step(now: Time) -> None:
        seen.append(now)
        if node.sim_time < now:
            behind.append(now)

    try:
        remove = node.on_step(step)
        steps = [1.0, 1.5, 2.0, 2.5, 3.0]
        _burst(node, publisher, steps)
        deadline = time.monotonic() + 5.0
        while len(seen) < len(steps) and time.monotonic() < deadline:
            rclpy.spin_once(node, timeout_sec=0.02)
        assert seen == [Time.from_float(at) for at in steps]
        assert behind == []

        remove()
        _publish_until(node, publisher, 4.5, lambda: node.sim_time == Time.from_float(4.5))
        assert len(seen) == len(steps)
    finally:
        node.destroy_publisher(publisher)
        node.destroy_node()


def _rate_firings(rate_hz: float, steps: list[float]) -> list[float]:
    from arena_rclpy_mixins.Time import TimeNode

    async def fired() -> list[float]:
        node = TimeNode("rate_firings")
        publisher = node.create_publisher(Clock, "/clock", 100)
        try:
            with node.sim_time_rate(rate_hz) as (_, rate):
                _burst(node, publisher, steps)
                for _ in range(100):
                    rclpy.spin_once(node, timeout_sec=0.01)
                    await asyncio.sleep(0)
                return [rate.get_nowait() for _ in range(rate.qsize())]
        finally:
            node.destroy_publisher(publisher)
            node.destroy_node()

    return asyncio.run(fired())


def test_a_sim_time_rate_keeps_its_grid_through_a_burst() -> None:
    assert _rate_firings(1.0, [0.5, 1.0, 1.5, 2.0, 2.5, 3.0, 3.5]) == [0.0, 1.0, 1.0, 1.0]
