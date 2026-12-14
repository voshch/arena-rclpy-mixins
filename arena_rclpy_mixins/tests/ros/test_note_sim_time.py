from __future__ import annotations

import threading
import time

from rclpy.executors import SingleThreadedExecutor
from rosgraph_msgs.msg import Clock


def test_a_time_noted_while_a_clock_message_lands_is_kept() -> None:
    from arena_rclpy_mixins.Time import Time, TimeNode

    node = TimeNode("note_sim_time_race")
    publisher = node.create_publisher(Clock, "/clock", 10)
    noter = threading.Thread(target=node.note_sim_time, args=(Time.from_float(2.0),))

    class Comparing(Time):
        def __gt__(self, other: object) -> bool:
            if threading.current_thread() is not threading.main_thread() and noter.ident is None:
                noter.start()
                noter.join(0.5)
            return Time(self.sec, self.nanosec) > other

        def __lt__(self, other: object) -> bool:
            return Time(self.sec, self.nanosec) < other

        def __le__(self, other: object) -> bool:
            return Time(self.sec, self.nanosec) <= other

        def __ge__(self, other: object) -> bool:
            return Time(self.sec, self.nanosec) >= other

    node.note_sim_time(Comparing(1, 500_000_000))
    landed = threading.Event()
    node.on_clock(lambda now: landed.set())
    executor = SingleThreadedExecutor()
    executor.add_node(node)
    spinner = threading.Thread(target=executor.spin, daemon=True)
    spinner.start()
    try:
        deadline = time.monotonic() + 10.0
        while not landed.is_set():
            assert time.monotonic() < deadline, "the clock message never reached the node"
            publisher.publish(Clock(clock=Time.from_float(1.0).to_msg()))
            landed.wait(0.05)
        noter.join(5)
        assert noter.ident is not None
        assert node.sim_time == Time.from_float(2.0)
    finally:
        executor.shutdown()
        spinner.join(5)
        node.destroy_publisher(publisher)
        node.destroy_node()


def test_a_clock_jump_behind_a_noted_time_keeps_sim_time_at_it() -> None:
    import rclpy.parameter

    from arena_rclpy_mixins.Time import Time, TimeNode

    node = TimeNode("note_sim_time_jump", parameter_overrides=[rclpy.parameter.Parameter("use_sim_time", value=True)])
    publisher = node.create_publisher(Clock, "/clock", 10)
    executor = SingleThreadedExecutor()
    executor.add_node(node)
    spinner = threading.Thread(target=executor.spin, daemon=True)
    spinner.start()

    def clock_reaches(seconds: float) -> None:
        deadline = time.monotonic() + 10.0
        while node.get_clock().now().nanoseconds != int(seconds * 1e9):
            assert time.monotonic() < deadline, "the clock message never reached the node"
            publisher.publish(Clock(clock=Time.from_float(seconds).to_msg()))
            time.sleep(0.05)

    try:
        clock_reaches(1.0)
        node.note_sim_time(Time.from_float(2.0))
        seen: list[Time] = []
        observer = node.get_clock().create_jump_callback(
            rclpy.clock.JumpThreshold(min_forward=rclpy.duration.Duration(nanoseconds=1), min_backward=None, on_clock_change=False),
            post_callback=lambda _jump: seen.append(node.sim_time),
        )
        clock_reaches(1.5)
        observer.unregister()
        assert seen == [Time.from_float(2.0)]
        assert node.sim_time == Time.from_float(2.0)
    finally:
        executor.shutdown()
        spinner.join(5)
        node.destroy_publisher(publisher)
        node.destroy_node()


def test_a_clock_restarted_below_a_noted_time_drives_sim_time() -> None:
    import rclpy.parameter

    from arena_rclpy_mixins.Time import Time, TimeNode

    node = TimeNode("note_sim_time_restart", parameter_overrides=[rclpy.parameter.Parameter("use_sim_time", value=True)])
    publisher = node.create_publisher(Clock, "/clock", 10)
    executor = SingleThreadedExecutor()
    executor.add_node(node)
    spinner = threading.Thread(target=executor.spin, daemon=True)
    spinner.start()

    def sim_time_reaches(seconds: float) -> None:
        deadline = time.monotonic() + 10.0
        while node.sim_time != Time.from_float(seconds) or node.get_clock().now().nanoseconds != int(seconds * 1e9):
            assert time.monotonic() < deadline, f"sim_time stayed at {node.sim_time.to_seconds()} instead of {seconds}"
            publisher.publish(Clock(clock=Time.from_float(seconds).to_msg()))
            time.sleep(0.05)

    try:
        sim_time_reaches(3.0)
        node.note_sim_time(Time.from_float(4.0))
        sim_time_reaches(0.5)
        sim_time_reaches(0.75)
    finally:
        executor.shutdown()
        spinner.join(5)
        node.destroy_publisher(publisher)
        node.destroy_node()
