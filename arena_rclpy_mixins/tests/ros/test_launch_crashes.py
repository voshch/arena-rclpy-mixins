"""A LaunchHandle lists the processes that ended by themselves with an error, not those that ended well or were stopped."""

from __future__ import annotations

import asyncio
import os
import signal

import launch
import launch.actions
import pytest


def _process(name: str, script: str) -> launch.actions.ExecuteProcess:
    return launch.actions.ExecuteProcess(cmd=["bash", "-c", script], name=name)


async def _until(condition) -> None:
    async with asyncio.timeout(20.0):
        while not condition():
            await asyncio.sleep(0.05)


def test_only_processes_that_crashed_are_listed(tmp_path) -> None:
    from arena_rclpy_mixins.Async import AsyncLaunchManager, ProcessCrash

    pid_file, done_file = tmp_path / "pid", tmp_path / "done"

    async def main() -> tuple[tuple[ProcessCrash, ...], tuple[ProcessCrash, ...]]:
        description = launch.LaunchDescription(
            [
                _process("well", f"touch {done_file}"),
                _process("failed", "exit 3"),
                _process("killed", f"echo $$ > {pid_file}.part; mv {pid_file}.part {pid_file}; sleep 60"),
                _process("stopped", "exec sleep 60"),
            ]
        )
        handle = await AsyncLaunchManager().launch_description(description)
        await _until(lambda: pid_file.exists() and done_file.exists())
        os.kill(int(pid_file.read_text()), signal.SIGKILL)
        await _until(lambda: len(handle.crashes) == 2)
        before = handle.crashes
        await handle.shutdown()
        return before, handle.crashes

    before, after = asyncio.run(main())
    assert {(crash.name.rsplit("-", 1)[0], crash.code) for crash in before} == {("failed", 3), ("killed", -signal.SIGKILL)}
    assert after == before


async def _launched(script: str):
    from arena_rclpy_mixins.Async import AsyncLaunchManager

    return await AsyncLaunchManager().launch_description(launch.LaunchDescription([_process("starting", script)]))


def test_a_crash_ends_what_waits_for_the_launch_and_names_the_last_error() -> None:
    from arena_rclpy_mixins.Async import ProcessCrashed

    async def main() -> bool:
        cancelled = False

        async def ready() -> None:
            nonlocal cancelled
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled = True
                raise

        handle = await _launched("printf 'RuntimeError: cannot load:\\n\\tsize mismatch\\n' >&2; exit 1")
        async with asyncio.timeout(20.0):
            with pytest.raises(ProcessCrashed, match=r"exited with code 1 \(RuntimeError: cannot load: size mismatch\)"):
                await handle.unless_crashed(ready())
        return cancelled

    assert asyncio.run(main())


def test_without_a_crash_the_result_and_the_error_of_the_work_come_through() -> None:
    async def main() -> None:
        async def answer() -> int:
            return 7

        async def fail() -> None:
            raise LookupError("own error")

        handle = await _launched("exec sleep 60")
        assert await handle.unless_crashed(answer()) == 7
        with pytest.raises(LookupError, match="own error"):
            await handle.unless_crashed(fail())
        await handle.shutdown()

    asyncio.run(main())
