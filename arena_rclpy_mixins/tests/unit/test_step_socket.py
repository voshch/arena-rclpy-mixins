from __future__ import annotations

import contextlib
import os
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time

import pytest

from arena_rclpy_mixins.step_socket import OnExecutor, StepSocket, serve

REQUEST = struct.Struct("<I")
REPLY = struct.Struct("<?d")


def ask(path: str, *steps: int) -> list[tuple[bool, float]]:
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as client:
        client.settimeout(10.0)
        client.connect(path)
        answers = []
        for n in steps:
            client.send(REQUEST.pack(n))
            answers.append(REPLY.unpack(client.recv(REPLY.size)))
        return answers


def test_step_socket_answers_every_request_and_a_failed_one_with_false(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    taken: list[int] = []
    errors: list[str] = []

    def step(n: int) -> float:
        if n == 7:
            raise ValueError("no world")
        taken.append(n)
        return 0.5 * sum(taken)

    server = StepSocket(path, step, errors.append)
    try:
        assert ask(path, 2, 7, 4) == [(True, 1.0), (False, 0.0), (True, 3.0)]
    finally:
        server.close()
    assert taken == [2, 4]
    assert len(errors) == 1 and "Step(7)" in errors[0]
    assert not os.path.exists(path)


def test_step_socket_replaces_a_stale_socket_file(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    stale = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    stale.bind(path)
    stale.close()
    server = StepSocket(path, float, print, takeover_s=0.0)
    try:
        assert ask(path, 3) == [(True, 3.0)]
    finally:
        server.close()


def test_a_new_server_waits_for_the_old_one_to_close(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    old = StepSocket(path, lambda n: 1.0, print)
    errors: list[str] = []
    servers: list[StepSocket] = []
    starting = threading.Thread(target=lambda: servers.append(StepSocket(path, lambda n: 2.0, errors.append, takeover_s=60.0)))
    starting.start()
    starting.join(0.3)
    try:
        assert servers == []
        assert ask(path, 0) == [(True, 1.0)]
    finally:
        old.close()
        starting.join(30.0)
    (new,) = servers
    try:
        assert ask(path, 0) == [(True, 2.0)]
    finally:
        new.close()
    assert errors == []


def test_a_new_server_takes_the_path_over_from_one_that_keeps_answering(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    old = StepSocket(path, lambda n: 1.0, print)
    errors: list[str] = []
    try:
        new = StepSocket(path, lambda n: 2.0, errors.append, takeover_s=0.2)
        try:
            assert ask(path, 0) == [(True, 2.0)]
            assert len(errors) == 1 and "taking the path over" in errors[0]
        finally:
            new.close()
    finally:
        old.close()


def test_closing_an_old_server_keeps_the_socket_of_its_successor(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    old = StepSocket(path, lambda n: 1.0, print)
    new = StepSocket(path, lambda n: 2.0, print, takeover_s=0.0)
    try:
        old.close()
        assert ask(path, 0) == [(True, 2.0)]
    finally:
        new.close()
    assert not os.path.exists(path)


@pytest.fixture
def slow_unlink(monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    """The first removal of a file takes half a second, set once it has begun."""
    begun = threading.Event()
    unlink = os.unlink

    def slow(path: str) -> None:
        if not begun.is_set():
            begun.set()
            time.sleep(0.5)
        unlink(path)

    monkeypatch.setattr(os, "unlink", slow)
    return begun


def test_a_successor_that_starts_while_the_old_server_removes_its_file_keeps_its_own(tmp_path, slow_unlink) -> None:
    path = str(tmp_path / "step.sock")
    old = StepSocket(path, lambda n: 1.0, print)
    closing = threading.Thread(target=old.close)
    closing.start()
    assert slow_unlink.wait(10.0)
    new = StepSocket(path, lambda n: 2.0, print)
    closing.join(10.0)
    try:
        assert ask(path, 0) == [(True, 2.0)]
    finally:
        new.close()


def test_of_two_servers_starting_at_once_the_second_waits_for_the_first(tmp_path, slow_unlink) -> None:
    path = str(tmp_path / "step.sock")
    stale = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    stale.bind(path)
    stale.close()
    up: list[StepSocket] = []
    threads = [threading.Thread(target=lambda: up.append(StepSocket(path, float, print, takeover_s=30.0))) for _ in range(2)]
    threads[0].start()
    assert slow_unlink.wait(10.0)
    threads[1].start()
    threads[0].join(10.0)
    try:
        time.sleep(0.5)
        assert len(up) == 1
        assert ask(path, 3) == [(True, 3.0)]
        up[0].close()
        threads[1].join(10.0)
        assert len(up) == 2
        assert ask(path, 4) == [(True, 4.0)]
    finally:
        for server in up:
            server.close()


def _lock_file(path: str) -> str:
    return f"{path}.{os.getuid()}.lock"


def _directory_gone(path: str) -> None:
    shutil.rmtree(os.path.dirname(path))


def _lock_unusable(path: str) -> None:
    os.unlink(_lock_file(path))
    os.mkdir(_lock_file(path))


@pytest.mark.parametrize(("spoil", "logged"), [(_directory_gone, 0), (_lock_unusable, 1)])
def test_a_server_that_cannot_lock_its_path_still_closes_its_listener_and_connections(tmp_path, spoil, logged: int) -> None:
    directory = tmp_path / "run"
    directory.mkdir()
    path = str(directory / "step.sock")
    errors: list[str] = []
    server = StepSocket(path, float, errors.append)
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as client:
        client.settimeout(10.0)
        client.connect(path)
        client.send(REQUEST.pack(1))
        assert REPLY.unpack(client.recv(REPLY.size)) == (True, 1.0)
        spoil(path)
        server.close()
        assert client.recv(REPLY.size) == b""
    deadline = time.monotonic() + 10.0
    while any(t.name == "step_socket" for t in threading.enumerate()) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert [t.name for t in threading.enumerate() if t.name == "step_socket"] == []
    assert len(errors) == logged


def test_a_lock_left_by_another_user_does_not_keep_a_server_from_the_path(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = str(tmp_path / "step.sock")
    uid = os.getuid()
    monkeypatch.setattr(os, "getuid", lambda: uid + 1)
    StepSocket(path, float, print).close()
    os.chmod(_lock_file(path), 0)
    monkeypatch.setattr(os, "getuid", lambda: uid)
    server = StepSocket(path, float, print)
    try:
        assert ask(path, 3) == [(True, 3.0)]
    finally:
        server.close()
    assert sorted(os.listdir(tmp_path)) == sorted(f"step.sock.{owner}.lock" for owner in (uid, uid + 1))


def test_a_lock_that_is_a_link_gives_no_socket_and_leaves_its_target_alone(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    target = tmp_path / "target"
    os.symlink(target, _lock_file(path))
    errors: list[str] = []
    assert serve(path, float, errors.append) is None
    assert not target.exists()
    assert len(errors) == 1 and "cannot serve" in errors[0]


def test_a_second_close_leaves_a_successor_alone(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    old = StepSocket(path, lambda n: 1.0, print)
    old.close()
    new = StepSocket(path, lambda n: 2.0, print)
    try:
        old.close()
        assert ask(path, 0) == [(True, 2.0)]
    finally:
        new.close()


def test_closing_a_server_ends_the_connections_it_accepted(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    taken: list[int] = []
    server = StepSocket(path, lambda n: taken.append(n) or float(n), print)
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as client:
        client.settimeout(10.0)
        client.connect(path)
        client.send(REQUEST.pack(1))
        assert REPLY.unpack(client.recv(REPLY.size)) == (True, 1.0)
        server.close()
        with contextlib.suppress(OSError):
            client.send(REQUEST.pack(2))
        assert client.recv(REPLY.size) == b""
    assert taken == [1]


def test_serving_a_path_that_holds_a_regular_file_keeps_the_file_and_gives_no_socket(tmp_path) -> None:
    path = tmp_path / "step.sock"
    path.write_text("data")
    errors: list[str] = []
    assert serve(str(path), float, errors.append, takeover_s=0.0) is None
    assert path.read_text() == "data"
    assert len(errors) == 1 and "cannot serve" in errors[0]


def test_an_empty_ros_domain_id_names_the_domain_0_socket() -> None:
    probe = "from arena_rclpy_mixins.step_socket import socket_path\nprint(socket_path())"
    done = subprocess.run([sys.executable, "-c", probe], env={**os.environ, "ROS_DOMAIN_ID": ""}, capture_output=True, text=True, timeout=60, check=False)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "/tmp/arena-step-0.sock"


def test_closed_servers_leave_no_accept_thread(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    for _ in range(200):
        StepSocket(path, float, print, takeover_s=0.0).close()
    deadline = time.monotonic() + 10.0
    while any(t.name == "step_socket" for t in threading.enumerate()) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert [t.name for t in threading.enumerate() if t.name == "step_socket"] == []


def test_an_oversized_request_drops_its_client_without_a_step(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    ran: list[int] = []
    errors: list[str] = []
    server = StepSocket(path, lambda n: ran.append(n) or 0.0, errors.append)
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as client:
            client.settimeout(5.0)
            client.connect(path)
            client.send(struct.pack("<II", 7, 7))
            assert client.recv(64) == b""
    finally:
        server.close()
    assert ran == []
    assert errors == ["step link: dropped a client that sent a 8 byte request"]


def test_the_socket_file_is_open_to_its_owner_only(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    server = StepSocket(path, lambda n: 0.0, print)
    try:
        assert os.stat(path).st_mode & 0o777 == 0o600
    finally:
        server.close()


@pytest.fixture(params=["single_threaded", "create_executor"])
def spun_node(request):
    rclpy = pytest.importorskip("rclpy")
    import rclpy.executors

    from arena_rclpy_mixins.spin import create_executor

    private = request.param == "single_threaded"
    context = rclpy.Context() if private else rclpy.get_default_context()
    if private:
        rclpy.init(context=context)
    node = rclpy.create_node("step_socket_on_executor", context=context)
    executor = rclpy.executors.SingleThreadedExecutor(context=context) if request.param == "single_threaded" else create_executor()
    executor.add_node(node)
    thread = threading.Thread(target=executor.spin, name="spinner", daemon=True)
    thread.start()
    try:
        yield node, thread
    finally:
        executor.shutdown()
        node.destroy_node()
        if private:
            rclpy.try_shutdown(context=context)
        thread.join(10.0)


def hold_executor(node) -> threading.Event:
    busy, release = threading.Event(), threading.Event()

    def hold() -> None:
        timer.cancel()
        busy.set()
        release.wait(10.0)

    timer = node.create_timer(0.001, hold, autostart=False)
    timer.reset()
    assert busy.wait(10.0)
    return release


def test_a_step_served_on_the_executor_runs_on_the_thread_spinning_the_node(tmp_path, spun_node) -> None:
    node, spinner = spun_node
    path = str(tmp_path / "step.sock")
    threads: list[threading.Thread] = []

    def step(n: int) -> float:
        threads.append(threading.current_thread())
        return float(n)

    server = StepSocket(path, OnExecutor(node, step), print)
    try:
        assert ask(path, 2, 3) == [(True, 2.0), (True, 3.0)]
    finally:
        server.close()
    assert threads == [spinner, spinner]


def test_a_step_served_on_the_executor_answers_a_failed_step_with_false(tmp_path, spun_node) -> None:
    node, _ = spun_node
    path = str(tmp_path / "step.sock")
    errors: list[str] = []

    def step(n: int) -> float:
        raise ValueError("no world")

    server = StepSocket(path, OnExecutor(node, step), errors.append)
    try:
        assert ask(path, 1, 1) == [(False, 0.0), (False, 0.0)]
    finally:
        server.close()
    assert len(errors) == 2 and "no world" in errors[0]


def test_a_step_served_on_the_executor_that_raises_timeout_error_answers_false(tmp_path, spun_node) -> None:
    node, _ = spun_node
    path = str(tmp_path / "step.sock")
    errors: list[str] = []

    def step(n: int) -> float:
        raise TimeoutError("sim did not answer")

    server = StepSocket(path, OnExecutor(node, step), errors.append)
    try:
        assert ask(path, 1, 1) == [(False, 0.0), (False, 0.0)]
    finally:
        server.close()
    assert len(errors) == 2 and "sim did not answer" in errors[0]


def test_a_message_ready_in_the_same_wait_as_a_step_is_handled_before_the_step(tmp_path, spun_node) -> None:
    from std_msgs.msg import Empty

    node, _ = spun_node
    path = str(tmp_path / "step.sock")
    order: list[str] = []
    node.create_subscription(Empty, "on_executor_order", lambda msg: order.append("message"), 10)
    publisher = node.create_publisher(Empty, "on_executor_order", 10)
    deadline = time.monotonic() + 10.0
    while publisher.get_subscription_count() < 1 and time.monotonic() < deadline:
        time.sleep(0.05)
    server = StepSocket(path, OnExecutor(node, lambda n: order.append("step") or float(n)), print)
    try:
        release = hold_executor(node)
        publisher.publish(Empty())
        time.sleep(0.5)
        asking = threading.Thread(target=ask, args=(path, 1))
        asking.start()
        time.sleep(0.5)
        release.set()
        asking.join(10.0)
    finally:
        server.close()
    assert order == ["message", "step"]


@pytest.mark.parametrize("spun_node", ["single_threaded"], indirect=True)
def test_a_step_whose_guard_trigger_is_lost_still_runs(spun_node) -> None:
    node, _ = spun_node
    on_executor = OnExecutor(node, float)
    assert on_executor(1) == 1.0
    (guard,) = node.guards
    trigger, lost = guard.trigger, []
    guard.trigger = lambda: trigger() if lost else lost.append(1)
    answers: list[float] = []
    asking = threading.Thread(target=lambda: answers.append(on_executor(2)), daemon=True)
    asking.start()
    asking.join(5.0)
    assert lost == [1]
    assert answers == [2.0]


@pytest.mark.parametrize("spun_node", ["single_threaded"], indirect=True)
def test_a_step_waiting_on_an_executor_whose_context_shuts_down_fails(spun_node) -> None:
    import rclpy

    node, _ = spun_node
    release = hold_executor(node)
    on_executor = OnExecutor(node, float)
    threading.Timer(0.2, rclpy.shutdown, kwargs={"context": node.context}).start()
    try:
        with pytest.raises(RuntimeError, match="shut down"):
            on_executor(1)
    finally:
        release.set()
