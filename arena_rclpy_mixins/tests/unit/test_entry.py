from __future__ import annotations

import os
import signal
import subprocess
import sys
import time

_PROGRAM = "import sys; sys.path.insert(0, sys.argv[1]); from arena_rclpy_mixins.entry import run; sys.exit(run(sys.argv[2]))"


def _start(tmp_path, module: str, source: str) -> subprocess.Popen:
    (tmp_path / f"{module}.py").write_text(source)
    return subprocess.Popen([sys.executable, "-c", _PROGRAM, str(tmp_path), module], stderr=subprocess.PIPE, text=True)


def test_a_sigint_during_the_imports_ends_the_program_quietly(tmp_path):
    importing = tmp_path / "importing"
    program = _start(tmp_path, "slow_node", f"import pathlib, time\npathlib.Path({str(importing)!r}).touch()\ntime.sleep(60)\n\ndef main():\n    return 3\n")
    deadline = time.monotonic() + 30.0
    while not importing.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    os.kill(program.pid, signal.SIGINT)
    _, stderr = program.communicate(timeout=20.0)
    assert importing.exists()
    assert program.returncode == 0
    assert "Traceback" not in stderr


def test_main_returns_through_run(tmp_path):
    program = _start(tmp_path, "quick_node", "def main():\n    return 3\n")
    _, stderr = program.communicate(timeout=20.0)
    assert program.returncode == 3
    assert stderr == ""


def test_a_failing_import_still_raises(tmp_path):
    program = _start(tmp_path, "broken_node", "raise ValueError('broken')\n")
    _, stderr = program.communicate(timeout=20.0)
    assert program.returncode == 1
    assert "ValueError: broken" in stderr


def test_a_sigint_that_surfaces_as_another_exception_ends_the_program_quietly(tmp_path):
    started = tmp_path / "started"
    source = f"import pathlib, time\n\ndef main():\n    pathlib.Path({str(started)!r}).touch()\n    try:\n        time.sleep(60)\n    except KeyboardInterrupt:\n        raise RuntimeError('context is not valid')\n"
    program = _start(tmp_path, "interrupted_node", source)
    deadline = time.monotonic() + 30.0
    while not started.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    os.kill(program.pid, signal.SIGINT)
    _, stderr = program.communicate(timeout=20.0)
    assert started.exists()
    assert program.returncode == 0
    assert stderr == ""


def test_the_exit_waits_for_pools_runs_atexit_and_flushes_without_the_native_finalization(tmp_path):
    written = tmp_path / "written"
    source = (
        "import atexit, concurrent.futures, ctypes, pathlib, time\n\n"
        f"written = pathlib.Path({str(written)!r})\nlibc = ctypes.CDLL(None)\n\n"
        "def late():\n    time.sleep(1.0)\n    written.write_text('pool')\n\n"
        "def main():\n"
        "    libc.__cxa_atexit(libc.abort, None, None)\n"
        "    atexit.register(lambda: print('atexit', written.read_text()))\n"
        "    concurrent.futures.ThreadPoolExecutor().submit(late)\n"
        "    libc.puts(b'native')\n"
        "    return 3\n"
    )
    (tmp_path / "pool_node.py").write_text(source)
    program = subprocess.run([sys.executable, "-c", _PROGRAM, str(tmp_path), "pool_node"], capture_output=True, text=True, timeout=20.0, check=False)
    assert program.returncode == 3, program.stderr
    assert sorted(program.stdout.splitlines()) == ["atexit pool", "native"]
