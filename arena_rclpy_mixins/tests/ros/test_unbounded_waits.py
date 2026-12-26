from __future__ import annotations

import asyncio

import pytest


def _make_node(name: str):
    from arena_rclpy_mixins.Async import AsyncNode

    return AsyncNode(name)


def test_await_forever_returns_result():
    async def main():
        node = _make_node("loud_await_result")
        try:

            async def value():
                await asyncio.sleep(0.05)
                return 42

            return await node.await_forever(value(), "test value", warn_period=0.01)
        finally:
            node.destroy_node()

    assert asyncio.run(main()) == 42


def test_await_forever_propagates_exception():
    async def main():
        node = _make_node("loud_await_raise")
        try:

            async def boom():
                await asyncio.sleep(0.01)
                raise RuntimeError("boom")

            with pytest.raises(RuntimeError, match="boom"):
                await node.await_forever(boom(), "test failure", warn_period=0.01)
        finally:
            node.destroy_node()

    asyncio.run(main())


def test_await_forever_cancel_cancels_inner():
    async def main():
        node = _make_node("loud_await_cancel")
        try:
            started = asyncio.Event()
            cancelled = asyncio.Event()

            async def forever():
                started.set()
                try:
                    await asyncio.sleep(3600)
                except asyncio.CancelledError:
                    cancelled.set()
                    raise

            waiter = asyncio.ensure_future(node.await_forever(forever(), "test forever", warn_period=0.01))
            await started.wait()
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
            await asyncio.wait_for(cancelled.wait(), timeout=20.0)
        finally:
            node.destroy_node()

    asyncio.run(main())


def test_poll_returns_when_predicate_true():
    async def main():
        node = _make_node("loud_poll")
        try:
            flag = {"ready": False}

            async def flip():
                await asyncio.sleep(0.05)
                flag["ready"] = True

            flipper = asyncio.ensure_future(flip())
            await asyncio.wait_for(
                node.poll(lambda: flag["ready"], "test flag", warn_period=0.01, interval=0.005),
                timeout=20.0,
            )
            await flipper
        finally:
            node.destroy_node()

    asyncio.run(main())


def _waits():
    from example_interfaces.action import Fibonacci
    from example_interfaces.srv import AddTwoInts

    async def service(node, timeout):
        wrapper = node.create_client_wrapper(AddTwoInts, "never_served")
        asyncio.get_running_loop().call_later(0.2, node.destroy_client, wrapper.client)
        await wrapper.ensure(timeout)

    async def action(node, timeout):
        wrapper = node.create_action_client_wrapper(Fibonacci, "never_served_action")
        asyncio.get_running_loop().call_later(0.2, wrapper.client.destroy)
        await wrapper.ensure(timeout)

    return {"service": service, "action": action}


@pytest.mark.parametrize("stopping", [True, False])
@pytest.mark.parametrize("timeout", [None, 20.0])
@pytest.mark.parametrize("kind", ["service", "action"])
def test_a_wait_on_a_destroyed_client_is_cancelled_only_while_the_node_stops(kind, timeout, stopping):
    from rclpy.exceptions import InvalidHandle
    from rclpy.impl.implementation_singleton import rclpy_implementation

    async def main():
        node = _make_node("destroyed_client_wait")
        node.stopping = stopping
        try:
            expected = asyncio.CancelledError if stopping else (InvalidHandle, rclpy_implementation.RCLError)
            with pytest.raises(expected):
                await _waits()[kind](node, timeout)
        finally:
            node.destroy_node()

    asyncio.run(main())
