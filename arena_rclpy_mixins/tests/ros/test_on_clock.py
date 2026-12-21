from __future__ import annotations

import asyncio
import time

import pytest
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


def _burst(node, publisher, times: list) -> None:
    deadline = time.monotonic() + 10.0
    while not 0 < node.count_subscribers("/clock") <= publisher.get_subscription_count():
        assert time.monotonic() < deadline, "the clock subscriptions never matched"
        rclpy.spin_once(node, timeout_sec=0.02)
    for at in times:
        publisher.publish(Clock(clock=at.to_msg()))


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
        _burst(node, publisher, [Time.from_float(at) for at in steps])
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


def _rate_firings(rate_hz: float, steps_ns: list[int], *, catch_up: bool = True) -> list[tuple[float, int]]:
    from arena_rclpy_mixins.Time import Time, TimeNode

    async def fired() -> list[tuple[float, int]]:
        node = TimeNode("rate_firings")
        publisher = node.create_publisher(Clock, "/clock", 100)
        try:
            with node.sim_time_rate(rate_hz, catch_up=catch_up) as (_, rate):
                for first in range(0, len(steps_ns), 50):
                    _burst(node, publisher, [Time.from_nanoseconds(at) for at in steps_ns[first : first + 50]])
                    for _ in range(100):
                        rclpy.spin_once(node, timeout_sec=0.01)
                        await asyncio.sleep(0)
                return [(float(tick), tick.at.to_nanoseconds()) for tick in (rate.get_nowait() for _ in range(rate.qsize()))]
        finally:
            node.destroy_publisher(publisher)
            node.destroy_node()

    return asyncio.run(fired())


MS = 1_000_000
STEP_30HZ = 33_333_333


def test_a_sim_time_rate_keeps_its_grid_through_a_burst() -> None:
    assert _rate_firings(1.0, [500 * MS * i for i in range(1, 8)]) == [(0.0, 0), (1.0, 1000 * MS), (1.0, 2000 * MS), (1.0, 3000 * MS)]


@pytest.mark.parametrize(
    ("rate_hz", "step_ns", "steps", "firings"),
    [(30.0, STEP_30HZ, 30, 30), (10.0, STEP_30HZ, 30, 9), (15.0, STEP_30HZ, 30, 14), (30.0, 33_300_000, 300, 299), (10.0, 33_300_000, 300, 99)],
)
def test_a_sim_time_rate_fires_one_interval_at_a_time_on_gazebo_steps(rate_hz: float, step_ns: int, steps: int, firings: int) -> None:
    fired = _rate_firings(rate_hz, [i * step_ns for i in range(1, steps + 1)])
    assert [dt for dt, _ in fired[1:]] == [pytest.approx(1 / rate_hz)] * firings


def test_a_long_step_fires_once_for_every_interval_it_passed_each_at_its_own_time() -> None:
    assert _rate_firings(10.0, [100 * MS, 200 * MS, 500 * MS, 600 * MS]) == [(0.0, 0)] + [(0.1, k * 100 * MS) for k in range(1, 7)]


def test_a_step_past_the_catch_up_cap_fires_once_and_starts_a_new_grid() -> None:
    assert _rate_firings(10.0, [100 * MS, 1100 * MS, 1200 * MS]) == [(0.0, 0), (0.1, 100 * MS), (1.0, 1100 * MS), (0.1, 1200 * MS)]


def test_a_rate_without_catch_up_fires_once_at_the_last_interval_a_step_passed() -> None:
    assert _rate_firings(10.0, [100 * MS, 350 * MS, 400 * MS], catch_up=False) == [(0.0, 0), (0.1, 100 * MS), (0.2, 300 * MS), (0.1, 400 * MS)]


def test_a_clock_going_back_fires_once_and_starts_a_new_grid_there() -> None:
    assert _rate_firings(10.0, [100 * MS, 200 * MS, 50 * MS, 150 * MS]) == [(0.0, 0), (0.1, 100 * MS), (0.1, 200 * MS), (0.0, 50 * MS), (0.1, 150 * MS)]
