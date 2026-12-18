"""Waitables leave a spinning events executor while events for them are queued."""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys
import threading
import time
from collections.abc import Callable

import pytest

rclpy = pytest.importorskip("rclpy")

_CHILD = pathlib.Path(__file__).with_name("_removal_child.py")


@pytest.mark.parametrize("kind", ["action_client", "whole_node"])
def test_queued_events_of_a_removed_waitable_are_dropped(kind: str):
    suite = os.environ.get("ROS_DOMAIN_ID")
    env = {**os.environ, "ROS_DOMAIN_ID": str(60 + os.getpid() % 30) if suite is None else str(int(suite) + 100)}
    child = subprocess.run([sys.executable, str(_CHILD), kind], env=env, capture_output=True, text=True, timeout=90, check=False)
    assert child.returncode == 0, child.stderr
    assert "DONE" in child.stdout


def _wait(predicate: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 20.0
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def test_an_action_client_works_after_its_node_left_and_rejoined_the_executor():
    import rclpy.action
    from example_interfaces.action import Fibonacci

    from arena_rclpy_mixins.spin import create_executor

    def _execute(goal_handle: rclpy.action.server.ServerGoalHandle) -> Fibonacci.Result:
        goal_handle.succeed()
        return Fibonacci.Result(sequence=[goal_handle.request.order])

    server_node = rclpy.create_node("rejoin_server")
    client_node = rclpy.create_node("rejoin_client")
    server = rclpy.action.ActionServer(server_node, Fibonacci, "rejoin", _execute)
    client = rclpy.action.ActionClient(client_node, Fibonacci, "rejoin")
    executor = create_executor()
    executor.add_node(server_node)
    executor.add_node(client_node)
    spin = threading.Thread(target=executor.spin, daemon=True)
    spin.start()
    try:
        for order in range(3):
            executor.remove_node(client_node)
            executor.add_node(client_node)
            assert client_node in executor.get_nodes()
            _wait(client.server_is_ready)
            sent = client.send_goal_async(Fibonacci.Goal(order=order))
            _wait(sent.done)
            result = sent.result().get_result_async()
            _wait(result.done)
            assert list(result.result().result.sequence) == [order]
    finally:
        executor.shutdown()
        spin.join(timeout=10.0)
        server.destroy()
        client.destroy()
        server_node.destroy_node()
        client_node.destroy_node()


def test_nodes_join_and_leave_from_another_thread_while_it_spins():
    from std_msgs.msg import String

    from arena_rclpy_mixins.spin import create_executor

    executor = create_executor()
    host = rclpy.create_node("churn_host")
    publisher = host.create_publisher(String, "churn", 10)
    executor.add_node(host)
    errors: list[Exception] = []

    def _spin() -> None:
        try:
            executor.spin()
        except Exception as exc:
            errors.append(exc)

    spin = threading.Thread(target=_spin, daemon=True)
    spin.start()
    try:
        deadline = time.monotonic() + 5.0
        round_ = 0
        while time.monotonic() < deadline and not errors:
            guest = rclpy.create_node(f"churn_guest_{round_ % 5}")
            for _ in range(3):
                guest.create_subscription(String, "churn", lambda _msg: None, 10)
            guest.create_timer(0.002, lambda: None)
            executor.add_node(guest)
            publisher.publish(String(data="churn"))
            executor.remove_node(guest)
            guest.destroy_node()
            round_ += 1
        assert spin.is_alive(), f"the executor stopped spinning: {errors!r}"
        assert errors == []
    finally:
        executor.shutdown()
        spin.join(timeout=10.0)
        host.destroy_node()


def test_a_destroy_from_another_thread_waits_for_the_spinning_executor_thread():
    from std_msgs.msg import String

    from arena_rclpy_mixins.spin import create_executor
    from arena_rclpy_mixins.Time import TimeNode

    executor = create_executor()
    node = TimeNode("destroy_handoff")
    blocker = node.create_publisher(String, "destroy_handoff_block", 10)
    entered, release = threading.Event(), threading.Event()

    def _block(_msg: String) -> None:
        entered.set()
        release.wait(10.0)

    node.create_subscription(String, "destroy_handoff_block", _block, 10)
    leaving = node.create_subscription(String, "destroy_handoff_leave", lambda _msg: None, 10)
    executor.add_node(node)
    spin = threading.Thread(target=executor.spin, daemon=True)
    spin.start()
    try:
        deadline = time.monotonic() + 10.0
        while not entered.is_set():
            assert time.monotonic() < deadline, "the executor never ran the blocking callback"
            blocker.publish(String(data="block"))
            entered.wait(0.05)
        assert node.destroy_subscription(leaving)
        assert leaving in node.subscriptions, "the subscription was destroyed off the executor thread"
        with leaving.handle:
            pass
        release.set()
        deadline = time.monotonic() + 10.0
        while leaving in node.subscriptions:
            assert time.monotonic() < deadline, "the executor thread never destroyed the subscription"
            time.sleep(0.01)
        assert spin.is_alive()
    finally:
        release.set()
        executor.shutdown()
        spin.join(timeout=10.0)
        node.destroy_node()
