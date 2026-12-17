"""Child process: waitables leave a spinning executor while events for them are still queued."""

from __future__ import annotations

import sys
import threading
import time
from collections.abc import Callable

import rclpy
import rclpy.action
import rclpy.node
import rclpy.qos
import std_msgs.msg
from example_interfaces.action import Fibonacci

from arena_rclpy_mixins.spin import create_executor

ROUNDS = 10
QUEUED_S = 0.2
DEADLINE_S = 20.0


def _wait(predicate: Callable[[], bool]) -> None:
    deadline = time.monotonic() + DEADLINE_S
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def _action_client(node: rclpy.node.Node, name: str) -> Callable[[], None]:
    client = rclpy.action.ActionClient(node, Fibonacci, name)
    feedback = node.create_publisher(Fibonacci.Impl.FeedbackMessage, f"{name}/_action/feedback", 10)
    _wait(lambda: feedback.get_subscription_count() > 0)

    def remove() -> None:
        client.destroy()
        for _ in range(3):
            feedback.publish(Fibonacci.Impl.FeedbackMessage())
        time.sleep(QUEUED_S)

    return remove


def _whole_node(node: rclpy.node.Node, name: str) -> Callable[[], None]:
    leaving = rclpy.create_node(f"leaving_{name}")
    leaving.create_subscription(std_msgs.msg.Empty, name, lambda _: None, rclpy.qos.QoSProfile(depth=1, reliability=rclpy.qos.ReliabilityPolicy.RELIABLE))
    executor = node.executor
    assert executor is not None
    executor.add_node(leaving)
    time.sleep(QUEUED_S)

    def remove() -> None:
        executor.remove_node(leaving)
        node.create_publisher(std_msgs.msg.Empty, name, rclpy.qos.QoSProfile(depth=1, reliability=rclpy.qos.ReliabilityPolicy.BEST_EFFORT))
        time.sleep(QUEUED_S)
        leaving.destroy_node()

    return remove


def main(kind: str) -> None:
    rclpy.init()
    node = rclpy.create_node("removal")
    executor = create_executor()
    executor.add_node(node)
    spin = threading.Thread(target=executor.spin)
    spin.start()
    for i in range(ROUNDS):
        remove = {"action_client": _action_client, "whole_node": _whole_node}[kind](node, f"{kind}_{i}")
        task = executor.create_task(remove)
        _wait(task.done)
        settled = executor.create_task(lambda: None)
        _wait(settled.done)
    executor.shutdown()
    spin.join()
    node.destroy_node()
    rclpy.shutdown()
    print("DONE")


if __name__ == "__main__":
    main(sys.argv[1])
