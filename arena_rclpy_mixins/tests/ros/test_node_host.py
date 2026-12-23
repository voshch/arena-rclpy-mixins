"""Several node classes in one process: node-scoped arguments, nodes that do not start, callbacks that raise."""

from __future__ import annotations

import contextlib
import os
import pathlib
import signal
import subprocess
import sys
import time
from collections.abc import Iterator

import pytest

rclpy = pytest.importorskip("rclpy")

from arena_rclpy_mixins.testing import spin_until  # noqa: E402
from rclpy.node import Node  # noqa: E402
from std_msgs.msg import String  # noqa: E402

_PROGRAM = "from arena_rclpy_mixins.node_host import main; main()"


@contextlib.contextmanager
def _host(log: pathlib.Path, *args: str, **extra_env: str) -> Iterator[subprocess.Popen[str]]:
    env = {**os.environ, **extra_env, "PYTHONPATH": os.pathsep.join([str(pathlib.Path(__file__).parent), os.environ.get("PYTHONPATH", "")])}
    with log.open("w") as out:
        proc = subprocess.Popen([sys.executable, "-c", _PROGRAM, *args], env=env, stdout=out, stderr=subprocess.STDOUT, text=True)
        try:
            yield proc
        finally:
            proc.kill()
            proc.wait()


@pytest.fixture
def probe() -> Iterator[Node]:
    node = Node("host_probe")
    yield node
    node.destroy_node()


def _send(probe: Node, source: str, target: str, count: int) -> list[str]:
    """The messages that come back on `target` for `count` numbered ones sent on `source`, up to the last even one."""
    got: list[str] = []
    probe.create_subscription(String, target, lambda msg: got.append(msg.data), 10)
    pub = probe.create_publisher(String, source, 10)
    spin_until(rclpy, [probe], lambda: pub.get_subscription_count() == 1 and probe.count_publishers(target) == 1, 30.0)
    time.sleep(0.5)
    last = str((count - 1) // 2 * 2)
    for number in range(count):
        pub.publish(String(data=str(number)))
    spin_until(rclpy, [probe], lambda: last in got, 10.0)
    return got


def test_a_renamed_node_gets_its_own_remaps_next_to_a_node_that_exits_at_start(tmp_path: pathlib.Path, probe: Node) -> None:
    log = tmp_path / "host.log"
    remaps = ["-r", "__ns:=/hosted", "-r", "relay:__node:=renamed", "-r", "renamed:relay_in:=in", "-r", "renamed:relay_out:=out"]
    with _host(log, "_host_nodes:Exits", "_host_nodes:Relay", "--ros-args", *remaps) as proc:
        assert _send(probe, "/hosted/in", "/hosted/out", 5) == ["0", "1", "2", "3", "4"]
        assert ("renamed", "/hosted") in probe.get_node_names_and_namespaces()
        proc.send_signal(signal.SIGINT)
        assert proc.wait(timeout=30) == 0
    assert "_host_nodes:Exits did not start" in log.read_text()


def test_a_host_stopped_by_sigint_runs_its_atexit_handlers_and_flushes_its_output(tmp_path: pathlib.Path, probe: Node) -> None:
    log = tmp_path / "host.log"
    marker = tmp_path / "at_exit"
    with _host(log, "_host_nodes:WritesAtExit", HOST_AT_EXIT=str(marker)) as proc:
        assert _send(probe, "/relay_in", "/relay_out", 1) == ["0"]
        proc.send_signal(signal.SIGINT)
        assert proc.wait(timeout=30) == 0
    assert marker.read_text() == "ran"
    assert "unflushed line" in log.read_text()


def test_a_callback_that_raises_is_logged_and_the_rest_of_the_burst_arrives(tmp_path: pathlib.Path, probe: Node) -> None:
    log = tmp_path / "host.log"
    with _host(log, "_host_nodes:EveryOther") as proc:
        assert _send(probe, "/relay_in", "/relay_out", 9) == ["0", "2", "4", "6", "8"]
        assert proc.poll() is None
    assert "[relay]: exception in a callback" in log.read_text()


def test_a_host_without_a_started_node_fails(tmp_path: pathlib.Path) -> None:
    with _host(tmp_path / "host.log", "_host_nodes:Exits") as proc:
        assert proc.wait(timeout=30) == 1
