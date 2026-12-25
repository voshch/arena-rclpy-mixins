"""A subscription created while the events executor spins gets the messages that arrived before the executor registered it."""

from __future__ import annotations

import time

import pytest

rclpy = pytest.importorskip("rclpy")


@pytest.mark.parametrize("type_name", ["UInt8MultiArray", "Int32MultiArray"])
def test_messages_that_arrive_before_registration_reach_a_late_subscription(type_name: str):
    import std_msgs.msg

    from arena_rclpy_mixins.spin import create_executor

    msg_type = getattr(std_msgs.msg, type_name)
    topic = f"late_subscription_{type_name.lower()}"
    node = rclpy.create_node(topic)
    executor = create_executor()
    executor.add_node(node)
    received: list[int] = []

    def spin_until(done, timeout_s: float) -> bool:
        deadline = time.monotonic() + timeout_s
        while not done() and time.monotonic() < deadline:
            executor.spin_once(timeout_sec=0.05)
        return done()

    try:
        publisher = node.create_publisher(msg_type, topic, 10)
        spin_until(lambda: False, 0.3)
        node.create_subscription(msg_type, topic, lambda msg: received.append(msg.data[0]), 10)
        deadline = time.monotonic() + 10.0
        while publisher.get_subscription_count() == 0:
            assert time.monotonic() < deadline
            time.sleep(0.001)
        time.sleep(0.2)
        for value in range(6):
            publisher.publish(msg_type(data=[value]))
        assert spin_until(lambda: len(received) >= 6, 5.0), received
        assert received == list(range(6))
    finally:
        executor.shutdown()
        node.destroy_node()
