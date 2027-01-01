"""Teardown is quiet: no traceback, no invalid-context error and exit 0 on SIGINT, for async_main and spin_node alike."""

from __future__ import annotations

import os
import pathlib
import signal
import subprocess
import sys
import time

import pytest

_CHILD = pathlib.Path(__file__).with_name("_teardown_child.py")
_NOISE = ("Traceback", "context is not valid", "context is invalid", "never retrieved", "terminate called", "Fatal Python error")


def _env() -> dict[str, str]:
    suite = os.environ.get("ROS_DOMAIN_ID")
    return {**os.environ, "ROS_DOMAIN_ID": str(60 + os.getpid() % 30) if suite is None else str(int(suite) + 100)}


def _run(mode: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, str(_CHILD), mode], env=_env(), capture_output=True, text=True, timeout=90, check=False)


def _await_line(proc: subprocess.Popen[str], line: str, deadline: float) -> None:
    assert proc.stdout is not None and proc.stderr is not None
    while (read := proc.stdout.readline()).strip() != line:
        if not read:
            proc.wait(timeout=60)
            raise AssertionError(f"child exited with {proc.returncode} before printing {line}: {proc.stderr.read()}")
        assert time.monotonic() < deadline, f"child never printed {line}"


def _exits_quietly(mode: str, sig: signal.Signals = signal.SIGINT, *, again_after: str | None = None, within: float | None = None) -> tuple[str, str]:
    proc = subprocess.Popen([sys.executable, str(_CHILD), mode], env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        deadline = time.monotonic() + 60.0
        _await_line(proc, "READY", deadline)
        time.sleep(0.5)
        start = time.monotonic()
        proc.send_signal(sig)
        if again_after is not None:
            _await_line(proc, again_after, deadline + 60.0)
            proc.send_signal(sig)
        stdout, stderr = proc.communicate(timeout=60)
        took = time.monotonic() - start
    finally:
        proc.kill()
    assert proc.returncode == 0, stderr
    assert within is None or took < within, stderr
    assert not any(marker in stderr for marker in _NOISE), stderr
    return stdout, stderr


def test_async_main_sigint_is_quiet():
    _exits_quietly("async_storm")


def test_async_main_sigterm_is_quiet():
    _exits_quietly("async_storm", signal.SIGTERM)


def test_async_main_is_quiet_when_a_coroutine_callback_is_running():
    _exits_quietly("async_running_callback")


def test_async_main_absorbs_a_repeated_sigint_during_teardown():
    _exits_quietly("async_slow_teardown", again_after="TEARDOWN")


def test_async_main_absorbs_a_repeated_sigint_after_returning():
    _exits_quietly("async_linger", again_after="RETURNED")


def test_async_main_absorbs_a_repeated_sigint_during_interpreter_finalization():
    _exits_quietly("async_finalize", again_after="FINALIZING")


def test_a_node_program_exits_without_the_native_finalization():
    _exits_quietly("async_native_exit")


def test_async_main_request_shutdown_tears_down_quietly():
    proc = _run("async_request")
    assert proc.returncode == 0, proc.stderr
    assert "TEARDOWN" in proc.stdout
    assert not any(marker in proc.stderr for marker in _NOISE), proc.stderr


def test_spin_node_on_events_executor_sigint_is_quiet():
    _exits_quietly("sync_events")


def test_spin_node_still_spins_while_before_stop_runs():
    _exits_quietly("sync_events_before_stop", again_after="TICKED True")


def test_spin_node_absorbs_a_repeated_sigint_after_returning():
    _exits_quietly("sync_events_linger", again_after="RETURNED")


def test_spin_node_absorbs_a_repeated_sigint_during_interpreter_finalization():
    _exits_quietly("sync_global_finalize", again_after="FINALIZING")


def test_spin_node_on_events_executor_sigint_mid_callback_is_quiet():
    _exits_quietly("sync_events_slow")


def test_spin_node_on_events_executor_sigterm_mid_callback_is_quiet():
    _exits_quietly("sync_events_slow", signal.SIGTERM)


def test_spin_node_on_global_executor_sigint_mid_callback_is_quiet():
    _exits_quietly("sync_global_slow")


def test_spin_node_on_global_executor_sigterm_mid_callback_is_quiet():
    _exits_quietly("sync_global_slow", signal.SIGTERM)


def test_spin_node_on_idle_events_executor_sigint_is_quiet():
    _exits_quietly("sync_events_idle")


def test_spin_node_on_idle_global_executor_sigterm_is_quiet():
    _exits_quietly("sync_global_idle", signal.SIGTERM)


def test_spin_node_on_events_executor_sigterm_with_many_subscriptions_is_quiet():
    _exits_quietly("sync_events_crowded", signal.SIGTERM)


def _running(pid: int) -> bool:
    try:
        return pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


def test_async_main_kills_the_processes_its_launches_leave(tmp_path: pathlib.Path):
    from arena_rclpy_mixins.stop_budget import stop_budget_s

    proc = subprocess.Popen([sys.executable, str(_CHILD), "async_stubborn_children", str(tmp_path)], env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        _await_line(proc, "READY", time.monotonic() + 60.0)
        launched, loner = (int((tmp_path / name).read_text()) for name in ("launched", "loner"))
        start = time.monotonic()
        proc.send_signal(signal.SIGINT)
        _, stderr = proc.communicate(timeout=60)
        took = time.monotonic() - start
    finally:
        proc.kill()
    assert proc.returncode == 0, stderr
    assert took < stop_budget_s(), stderr
    assert not _running(launched), stderr
    assert not _running(loner), stderr
    assert f"sleep[{loner}]" in stderr, stderr


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_a_signal_leaves_the_order_of_the_launches_to_the_node(tmp_path: pathlib.Path, sig: signal.Signals):
    proc = subprocess.Popen([sys.executable, str(_CHILD), "async_ordered_launches", str(tmp_path)], env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        _await_line(proc, "READY", time.monotonic() + 60.0)
        proc.send_signal(sig)
        _, stderr = proc.communicate(timeout=60)
    finally:
        proc.kill()
    assert proc.returncode == 0, stderr
    assert (tmp_path / "signals").read_text().splitlines() == ["consumer SIGINT", "consumer gone", "source SIGINT", "source gone"], stderr


def test_async_main_reports_loop_stall():
    proc = subprocess.Popen([sys.executable, str(_CHILD), "async_stall"], env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert proc.stdout is not None
    deadline = time.monotonic() + 90.0
    while proc.stdout.readline().strip() != "RESUMED":
        assert time.monotonic() < deadline, "child never resumed"
    proc.send_signal(signal.SIGINT)
    _, stderr = proc.communicate(timeout=60)
    assert proc.returncode == 0, stderr
    assert "event loop stalled" in stderr, stderr
    assert "Thread 0x" in stderr, stderr


def test_watchdog_deadline_exits_process():
    proc = _run("watchdog_deadline")
    assert proc.returncode == 7, proc.stderr


def test_async_main_exits_when_teardown_overruns_its_deadline():
    proc = subprocess.Popen([sys.executable, str(_CHILD), "async_endless_teardown"], env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert proc.stdout is not None
    try:
        deadline = time.monotonic() + 60.0
        while proc.stdout.readline().strip() != "READY":
            assert time.monotonic() < deadline, "child never became ready"
        proc.send_signal(signal.SIGINT)
        _, stderr = proc.communicate(timeout=60)
    finally:
        proc.kill()
    assert proc.returncode == 1, stderr
    assert "teardown did not finish within 2s" in stderr, stderr
    assert "Thread 0x" in stderr, stderr


def test_a_signal_during_setup_ends_it_and_finishes_the_teardown():
    stdout, _ = _exits_quietly("async_waiting_setup")
    assert "TORN DOWN" in stdout


def test_a_setup_that_swallows_its_cancellation_still_ends():
    _exits_quietly("async_swallowed_cancel")


def test_nested_cleanups_that_wait_forever_end_within_the_stop_budget():
    from arena_rclpy_mixins.stop_budget import stop_budget_s

    _exits_quietly("async_nested_cleanup", within=stop_budget_s())


def test_async_main_reports_an_action_client_that_fails_during_setup():
    proc = _run("async_broken_wait")
    assert proc.returncode == 1, proc.stderr
    assert "Traceback" in proc.stderr, proc.stderr
    assert "action server is available" in proc.stderr or "InvalidHandle" in proc.stderr, proc.stderr


def test_async_main_exits_on_failing_async_callback():
    proc = _run("callback_failure")
    assert proc.returncode == 1, proc.stderr
    assert "callback failed" in proc.stderr


def test_async_main_ends_when_the_node_shuts_rclpy_down():
    proc = subprocess.run([sys.executable, str(_CHILD), "async_self_stop"], env=_env(), capture_output=True, text=True, timeout=20, check=False)
    assert proc.returncode == 0, proc.stderr
    assert not any(marker in proc.stderr for marker in _NOISE), proc.stderr


def test_a_failing_callback_ends_a_waiting_setup_first():
    proc = _run("callback_failure_during_setup")
    assert proc.returncode == 1, proc.stderr
    assert "callback failed" in proc.stderr
    assert "SETUP ENDED ok=True launches_killed=False" in proc.stdout, proc.stdout


def test_a_setup_that_fails_as_the_stop_arrives_is_named():
    _, stderr = _exits_quietly("async_failing_setup")
    assert "late setup failure" in stderr


def test_a_lost_failure_collected_under_the_context_lock_is_logged():
    proc = _run("async_lost_failure")
    assert proc.returncode == 0, proc.stderr
    assert "lost failure" in proc.stderr


def test_spin_context_swallows_after_shutdown():
    proc = _run("sync_late")
    assert proc.returncode == 0, proc.stderr
    assert "Traceback" not in proc.stderr


def test_spin_context_raises_while_running():
    proc = _run("sync_real")
    assert proc.returncode != 0
    assert "real failure" in proc.stderr
