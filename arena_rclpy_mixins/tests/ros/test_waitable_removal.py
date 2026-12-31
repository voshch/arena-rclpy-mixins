"""Waitables leave a spinning events executor while events for them are queued."""

from __future__ import annotations

import math
import os
import pathlib
import subprocess
import sys
import threading
import time
import typing
from collections.abc import Callable, Iterator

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


class _Beats:
    """Counts 10 ms beats of a thread of its own, a clock that stands still while the process is frozen."""

    def __init__(self) -> None:
        self.count = 0
        self._ended = threading.Event()
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self) -> None:
        while not self._ended.wait(0.01):
            self.count += 1

    def close(self) -> None:
        self._ended.set()


@pytest.fixture
def beats() -> Iterator[_Beats]:
    clock = _Beats()
    yield clock
    clock.close()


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


def _make_entity(kind: str, node: rclpy.node.Node) -> object:
    import rclpy.action
    from example_interfaces.action import Fibonacci
    from std_msgs.msg import String
    from std_srvs.srv import Trigger

    if kind == "subscription":
        return node.create_subscription(String, "torn_entity", lambda _msg: None, 10)
    if kind == "timer":
        return node.create_timer(0.01, lambda: None)
    if kind == "client":
        return node.create_client(Trigger, "torn_entity")
    if kind == "service":
        return node.create_service(Trigger, "torn_entity", lambda _request, reply: reply)
    return rclpy.action.ActionClient(node, Fibonacci, "torn_entity")


def _destroy_entity(kind: str, node: rclpy.node.Node, entity: typing.Any) -> None:  # noqa: ANN401
    if kind == "subscription":
        node.destroy_subscription(entity)
    elif kind == "timer":
        node.destroy_timer(entity)
    elif kind == "client":
        node.destroy_client(entity)
    else:
        node.destroy_service(entity)


_LISTS = {"subscription": "subscriptions", "timer": "timers", "client": "clients", "service": "services", "action_client": "waitables"}
_TORN = [(kind, "destroy_entity") for kind in _LISTS if kind != "action_client"] + [(kind, "remove_then_destroy") for kind in _LISTS]


@pytest.mark.parametrize(("kind", "path"), _TORN)
def test_an_entity_destroyed_by_another_thread_while_the_executor_lists_it_keeps_it_spinning(kind: str, path: str):
    import rclpy.node

    from arena_rclpy_mixins.spin import create_executor
    from arena_rclpy_mixins.Time import TimeNode

    listing = _LISTS[kind]
    spinner: list[int] = []
    executor = create_executor()

    def _tear(node: rclpy.node.Node, victim: object) -> None:
        if path == "destroy_entity":
            _destroy_entity(kind, node, victim)
        else:
            executor.remove_node(node)
            node.destroy_node()

    def _read(self: rclpy.node.Node) -> list[object]:
        entities = list(getattr(rclpy.node.Node, listing).fget(self))
        victim = self.victim
        if victim is not None and victim in entities and spinner and threading.get_ident() == spinner[0]:
            self.victim = None
            tearer = threading.Thread(target=_tear, args=(self, victim), daemon=True)
            tearer.start()
            self.tearer = tearer
            tearer.join(timeout=1.5 if path == "destroy_entity" else 0.5)
        return entities

    base = TimeNode if path == "destroy_entity" else rclpy.node.Node
    node_type = type("TornNode", (base,), {"victim": None, "tearer": None, listing: property(_read)})
    host = rclpy.create_node("torn_host")
    ticks: list[float] = []
    host.create_timer(0.01, lambda: ticks.append(time.monotonic()))
    executor.add_node(host)
    errors: list[BaseException] = []

    def _spin() -> None:
        spinner.append(threading.get_ident())
        try:
            executor.spin()
        except Exception as exc:
            errors.append(exc)

    spin = threading.Thread(target=_spin, daemon=True)
    spin.start()
    node = node_type(f"torn_{kind}")
    node.victim = _make_entity(kind, node)
    try:
        executor.add_node(node)
        _wait(lambda: node.tearer is not None or bool(errors))
        node.tearer.join(timeout=10.0)
        ticked = len(ticks)
        _wait(lambda: len(ticks) > ticked + 5 or bool(errors))
        assert errors == [], f"the executor stopped spinning: {errors!r}"
        assert spin.is_alive()
        assert not node.tearer.is_alive()
    finally:
        executor.shutdown()
        spin.join(timeout=10.0)
        if path == "destroy_entity":
            node.destroy_node()
        host.destroy_node()


def test_removals_and_destroys_never_wait_on_each_other_in_a_callback_across_threads_or_at_shutdown(beats: _Beats):
    from std_msgs.msg import String

    from arena_rclpy_mixins.spin import create_executor
    from arena_rclpy_mixins.Time import TimeNode

    executor = create_executor()
    host = TimeNode("lock_host")
    guests = [TimeNode(f"lock_guest_{i}") for i in range(4)]
    for guest in guests:
        guest.create_subscription(String, "lock_topic", lambda _msg: None, 10)
        executor.add_node(guest)
    in_callback = threading.Event()
    doomed = host.create_subscription(String, "lock_doomed", lambda _msg: None, 10)

    def _tick() -> None:
        if in_callback.is_set():
            return
        executor.remove_node(guests[0])
        host.destroy_subscription(doomed)
        in_callback.set()

    host.create_timer(0.01, _tick)
    executor.add_node(host)
    spin = threading.Thread(target=executor.spin, daemon=True)
    spin.start()
    try:
        _wait(in_callback.is_set)
        assert guests[0] not in executor.get_nodes()
        assert doomed not in host.subscriptions

        started = beats.count
        removers = [threading.Thread(target=executor.remove_node, args=(guest,), daemon=True) for guest in guests[1:3]]
        for remover in removers:
            remover.start()
        for remover in removers:
            remover.join(timeout=5.0)
        assert not any(remover.is_alive() for remover in removers)
        assert beats.count - started < 200

        stopping = threading.Thread(target=executor.shutdown, daemon=True)
        stopping.start()
        started = beats.count
        executor.remove_node(guests[3])
        guests[3].destroy_node()
        stopping.join(timeout=10.0)
        assert not stopping.is_alive()
        assert beats.count - started < 300
    finally:
        executor.shutdown()
        spin.join(timeout=10.0)
        for guest in guests[:3]:
            guest.destroy_node()
        host.destroy_node()


@pytest.mark.parametrize("call", ["remove_node", "destroy_subscription"])
def test_a_callback_queued_behind_an_update_can_wait_for_a_thread_that_removes_or_destroys(call: str, beats: _Beats):
    from std_msgs.msg import String

    from arena_rclpy_mixins.spin import create_executor
    from arena_rclpy_mixins.Time import TimeNode

    executor = create_executor()
    host = TimeNode("queued_host")
    guest = TimeNode("queued_guest")
    doomed = guest.create_subscription(String, "queued_doomed", lambda _msg: None, 10)
    executor.add_node(host)
    executor.add_node(guest)
    spin = threading.Thread(target=executor.spin, daemon=True)
    spin.start()
    blocking, go, done = threading.Event(), threading.Event(), threading.Event()
    waited: list[float] = []

    def _block() -> None:
        blocking.set()
        go.wait(10.0)

    def _tear() -> None:
        if call == "remove_node":
            executor.remove_node(guest)
        else:
            guest.destroy_subscription(doomed)

    def _wait_for_tearer() -> None:
        thread = threading.Thread(target=_tear, daemon=True)
        started = beats.count
        thread.start()
        thread.join(timeout=30.0)
        waited.append(math.inf if thread.is_alive() else beats.count - started)
        done.set()

    try:
        _wait(lambda: guest in executor.get_nodes())
        time.sleep(0.5)
        executor.create_task(_block)
        _wait(blocking.is_set)
        executor.wake()
        executor.create_task(_wait_for_tearer)
        go.set()
        _wait(done.is_set)
        assert waited[0] < 500, f"{call} from another thread did not return while a callback queued behind an update waited for it"
    finally:
        go.set()
        executor.shutdown()
        spin.join(timeout=10.0)
        guest.destroy_node()
        host.destroy_node()


def test_a_node_destroyed_through_the_fallback_destroys_its_entities_at_once_and_the_executor_keeps_ticking(beats: _Beats):
    from std_msgs.msg import String
    from std_srvs.srv import Trigger

    from arena_rclpy_mixins.spin import create_executor
    from arena_rclpy_mixins.Time import TimeNode

    executor = create_executor()
    host = TimeNode("fallback_host")
    ticks: list[int] = []
    host.create_timer(0.01, lambda: ticks.append(beats.count))
    guest = TimeNode("fallback_guest")
    guest.create_publisher(String, "fallback_topic", 10)
    guest.create_subscription(String, "fallback_topic", lambda _msg: None, 10)
    guest.create_client(Trigger, "fallback_service")
    guest.create_service(Trigger, "fallback_service", lambda _request, reply: reply)
    guest.create_timer(0.5, lambda: None)
    executor.add_node(host)
    executor.add_node(guest)
    spin = threading.Thread(target=executor.spin, daemon=True)
    spin.start()
    blocking, freed = threading.Event(), threading.Event()
    took: list[int] = []

    def _block() -> None:
        blocking.set()
        time.sleep(1.5)
        freed.set()

    def _destroy() -> None:
        started = beats.count
        guest.destroy_node()
        took.append(beats.count - started)

    try:
        _wait(lambda: len(ticks) > 5)
        executor.create_task(_block)
        _wait(blocking.is_set)
        destroyer = threading.Thread(target=_destroy, daemon=True)
        destroyer.start()
        _wait(freed.is_set)
        unblocked, ticked = beats.count, len(ticks)
        executor.wake()
        destroyer.join(timeout=15.0)
        _wait(lambda: len(ticks) > ticked + 50)
        after = [unblocked, *ticks[ticked:]]
        gap = max(b - a for a, b in zip(after, after[1:], strict=False))
        assert took and took[0] < 300, f"destroy_node took {took} beats of 10 ms"
        assert gap < 50, f"the executor stood still for {gap} beats of 10 ms after it was free again"
    finally:
        executor.shutdown()
        spin.join(timeout=10.0)
        host.destroy_node()


def test_a_destroy_from_another_thread_is_done_when_it_returns_also_while_the_executor_is_busy():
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
    free = node.create_subscription(String, "destroy_handoff_free", lambda _msg: None, 10)
    busy = node.create_subscription(String, "destroy_handoff_busy", lambda _msg: None, 10)
    executor.add_node(node)
    spin = threading.Thread(target=executor.spin, daemon=True)
    spin.start()
    try:
        assert node.destroy_subscription(free)
        assert free not in node.subscriptions, "the destroy returned before it ran"
        deadline = time.monotonic() + 10.0
        while not entered.is_set():
            assert time.monotonic() < deadline, "the executor never ran the blocking callback"
            blocker.publish(String(data="block"))
            entered.wait(0.05)
        assert node.destroy_subscription(busy)
        assert busy not in node.subscriptions, "the destroy returned before it ran"
        release.set()
        assert spin.is_alive()
    finally:
        release.set()
        executor.shutdown()
        spin.join(timeout=10.0)
        node.destroy_node()
