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
