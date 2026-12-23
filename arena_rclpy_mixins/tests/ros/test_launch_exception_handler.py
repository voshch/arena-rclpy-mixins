"""In-process launches leave the event loop's exception handler as the node set it."""

from __future__ import annotations

import asyncio

import launch
from launch.actions import ExecuteProcess

from arena_rclpy_mixins.Async import AsyncLaunchManager


def _raise_invalid_state() -> None:
    raise asyncio.InvalidStateError("invalid state")


def test_a_callback_error_after_a_launch_still_reaches_the_loops_own_handler() -> None:
    seen: list[BaseException | None] = []

    def handler(_loop: asyncio.AbstractEventLoop, context: dict) -> None:
        seen.append(context.get("exception"))

    async def main() -> None:
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(handler)
        await (await AsyncLaunchManager().launch_description(launch.LaunchDescription([ExecuteProcess(cmd=["true"])])))
        assert loop.get_exception_handler() is handler
        loop.call_soon(_raise_invalid_state)
        await asyncio.sleep(0.1)

    asyncio.run(main())
    assert [type(exc) for exc in seen] == [asyncio.InvalidStateError]
