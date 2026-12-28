from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import dataclasses
import functools
import inspect
import os
import re
import traceback
import typing
import warnings

import launch
import launch.event_handlers
import launch.events.process
import launch.launch_service
import launch_ros.actions
import rclpy.action
import rclpy.action.client
import rclpy.client
import rclpy.node
import rclpy.qos
import rclpy.task
import typing_extensions

from arena_rclpy_mixins.stop_budget import LAUNCH_SIGKILL_S, LAUNCH_SIGTERM_S
from arena_rclpy_mixins.Time import TimeNode

if typing.TYPE_CHECKING:
    from rclpy.service import ServiceCallbackUnion
    from rclpy.subscription import SubscriptionCallbackUnion
    from rclpy.subscription_content_filter_options import ContentFilterOptions
    from rclpy.type_support import MsgT, Srv, SrvRequestT, SrvResponseT

T = typing.TypeVar('T')

TF_TOPICS = ('/tf', '/tf_static')


def tf_remaps(node: rclpy.node.Node) -> list[tuple[str, str]]:
    """The node's /tf and /tf_static remaps that change the topic."""
    return [(topic, resolved) for topic in TF_TOPICS if (resolved := node.resolve_topic_name(topic)) != topic]


@dataclasses.dataclass(frozen=True)
class ProcessCrash:
    """A launched process that ended by itself with an error code or a signal."""

    name: str
    code: int
    error: str = ""

    def __str__(self) -> str:
        return f"{self.name} exited with code {self.code}{self.error and f' ({self.error})'}"


class _LaunchWatch:
    """Notes which processes of a launch crash, each with the last error it printed."""

    _ERROR = re.compile(r"^(?:[\w.]+\.)?\w*(?:Error|Exception)\b|^\s*what\(\):")
    _LATE_OUTPUT_S = 2.0

    def __init__(self) -> None:
        self._ended: list[tuple[str, int]] = []
        self.crashed = asyncio.Event()
        self._errors: dict[str, str] = {}

    @property
    def crashes(self) -> list[ProcessCrash]:
        return [ProcessCrash(name, code, self._errors.get(name, "")) for name, code in self._ended]

    async def explained(self) -> None:
        """Wait until every crash has the error it printed, which launch can hand over after the exit."""
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(self._LATE_OUTPUT_S):
                while any(crash.error[-1:] in ("", ":") for crash in self.crashes):
                    await asyncio.sleep(0.02)

    def handlers(self) -> list[launch.actions.RegisterEventHandler]:
        return [
            launch.actions.RegisterEventHandler(launch.event_handlers.OnProcessExit(on_exit=self._on_exit)),
            launch.actions.RegisterEventHandler(launch.event_handlers.OnProcessIO(on_stderr=self._on_stderr)),
        ]

    def _on_stderr(self, event: launch.events.process.ProcessIO) -> None:
        name = event.process_name
        for line in event.text.decode(errors="replace").splitlines():
            if self._ERROR.match(line):
                self._errors[name] = line.strip()
            elif line[:1].isspace() and self._errors.get(name, "").endswith(":"):
                self._errors[name] += f" {line.strip()}"

    def _on_exit(self, event: launch.events.process.ProcessExited, context: launch.LaunchContext) -> None:
        if event.returncode != 0 and not context.is_shutdown:
            self._ended.append((event.process_name, event.returncode))
            self.crashed.set()


class ProcessCrashed(RuntimeError):
    """A process of a launch crashed while something waited for it."""


class LaunchHandle:
    """Handle to a running LaunchService, with graceful teardown.

    Cancelling the run_async task only abandons the run loop (LaunchService
    breaks out without calling _shutdown), leaving child processes orphaned.
    shutdown() emits the Shutdown event so they are terminated properly.
    """

    def __init__(self, service: launch.LaunchService, task: asyncio.Task, watch: _LaunchWatch | None = None) -> None:
        self.task = task
        self._service = service
        self._shutdown_started = False
        self._watch = _LaunchWatch() if watch is None else watch

    @property
    def crashes(self) -> tuple[ProcessCrash, ...]:
        """The processes that crashed while the launch was not shutting down."""
        return tuple(self._watch.crashes)

    async def unless_crashed(self, work: typing.Coroutine[typing.Any, typing.Any, T]) -> T:
        """The result of work, which is cancelled with a ProcessCrashed once a process of the launch crashes."""
        task = asyncio.ensure_future(work)
        crash = asyncio.ensure_future(self._watch.crashed.wait())
        try:
            await asyncio.wait({task, crash}, return_when=asyncio.FIRST_COMPLETED)
            if not task.done():
                await self._watch.explained()
                raise ProcessCrashed(", ".join(map(str, self.crashes)))
            return task.result()
        finally:
            crash.cancel()
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    def __await__(self) -> typing.Generator[typing.Any, None, int]:
        """Await the launch to completion (e.g. until its process exits)."""
        return self.task.__await__()

    async def shutdown(self) -> None:
        if not self._shutdown_started:
            self._shutdown_started = True
            coro = self._service.shutdown()
            if coro is not None:
                await coro
        await asyncio.gather(self.task, return_exceptions=True)


class IsolatedEnvironmentContext(launch.LaunchContext):
    """LaunchContext whose environment actions edit a private copy of os.environ, never the process environment."""

    _environment: dict[str, str]
    _environment_stack: list[dict[str, str]]
    _environment_reset: dict[str, str]

    @classmethod
    def adopt(cls, context: launch.LaunchContext) -> IsolatedEnvironmentContext:
        context.__class__ = cls
        isolated = typing.cast(IsolatedEnvironmentContext, context)
        isolated._environment = dict(os.environ)
        isolated._environment_stack = []
        isolated._environment_reset = dict(isolated._environment)
        return isolated

    @property
    def environment(self) -> dict[str, str]:
        return self._environment

    def _push_environment(self) -> None:
        self._environment_stack.append(dict(self._environment))

    def _pop_environment(self) -> None:
        if not self._environment_stack:
            raise RuntimeError('environment stack unexpectedly empty')
        self._replace_environment(self._environment_stack.pop())

    def _reset_environment(self) -> None:
        self._replace_environment(self._environment_reset)

    def _replace_environment(self, environment: typing.Mapping[str, str]) -> None:
        self._environment.clear()
        self._environment.update(environment)


class _NoSignals:
    """Stands in for the signal manager of a LaunchService and handles no signal."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        del loop

    def __enter__(self) -> typing.Self:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def handle(self, signum: int, handler: typing.Callable[[int], None] | None) -> None:
        pass


class EmbeddedLaunchService(launch.LaunchService):
    """LaunchService that leaves SIGINT and SIGTERM to the node it runs in, which shuts its launches down in its own order."""

    @contextlib.contextmanager
    def _prepare_run_loop(self) -> typing.Iterator[tuple[asyncio.AbstractEventLoop, asyncio.Task | None]]:
        with contextlib.ExitStack() as stack:
            manager = launch.launch_service.AsyncSafeSignalManager
            launch.launch_service.AsyncSafeSignalManager = _NoSignals
            try:
                run_loop = stack.enter_context(super()._prepare_run_loop())
            finally:
                launch.launch_service.AsyncSafeSignalManager = manager
            yield run_loop


class AsyncLaunchManager:
    def __init__(self):
        self.active_launches: set[LaunchHandle] = set()

    async def launch_description(self, description: launch.LaunchDescription) -> LaunchHandle:
        watch = _LaunchWatch()
        ls = EmbeddedLaunchService(noninteractive=True)
        IsolatedEnvironmentContext.adopt(ls.context)
        ls.include_launch_description(
            launch.LaunchDescription(
                [
                    *watch.handlers(),
                    launch.actions.SetLaunchConfiguration('sigterm_timeout', str(LAUNCH_SIGTERM_S)),
                    launch.actions.SetLaunchConfiguration('sigkill_timeout', str(LAUNCH_SIGKILL_S)),
                    description,
                ]
            )
        )
        loop = asyncio.get_running_loop()
        exception_handler = loop.get_exception_handler()
        task = asyncio.create_task(ls.run_async())
        await asyncio.sleep(0)
        loop.set_exception_handler(exception_handler)
        handle = LaunchHandle(ls, task, watch)
        self.active_launches.add(handle)
        task.add_done_callback(lambda _: self.active_launches.discard(handle))
        return handle

    async def kill_all(self):
        if not self.active_launches:
            return
        await asyncio.gather(*(h.shutdown() for h in list(self.active_launches)), return_exceptions=True)


class AsyncNode(TimeNode, rclpy.node.Node):
    """Async utils for rclpy nodes."""

    def __init__(self, node_name: str, *args: object, **kwargs: object) -> None:
        super().__init__(node_name, *args, **kwargs)
        self.__loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
        self._launch_manager = AsyncLaunchManager()

    @property
    def event_loop(self) -> asyncio.AbstractEventLoop:
        return self.__loop

    @event_loop.setter
    def event_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self.__loop = loop

    async def wait_for_service_async(
        self,
        client: rclpy.client.Client,
        timeout: float | None = None,
        interval: float = 0.1,
    ) -> bool:
        start_time = self.wall_time
        while True:
            if self.entity_ready(functools.partial(client.wait_for_service, timeout_sec=interval)):
                return True
            if timeout is not None:
                if (self.wall_time - start_time).to_seconds() >= timeout:
                    return False
            await asyncio.sleep(interval)

    def _inherit_tf(self, launch_description: launch.LaunchDescription) -> launch.LaunchDescription:
        return launch.LaunchDescription([*(launch_ros.actions.SetRemap(src, dst) for src, dst in tf_remaps(self)), launch_description])

    async def do_launch(self, launch_description: launch.LaunchDescription) -> None:
        async def _launcher():
            await self._launch_manager.launch_description(self._inherit_tf(launch_description))

        asyncio.run_coroutine_threadsafe(_launcher(), self.__loop)

    async def do_launch_tracked(self, launch_description: launch.LaunchDescription) -> LaunchHandle:
        """Like do_launch, but returns a handle so the caller can gracefully shut down just
        this launch group (terminating its child processes) on demand."""
        return await self._launch_manager.launch_description(self._inherit_tf(launch_description))

    async def kill_launches(self) -> None:
        await self._launch_manager.kill_all()

    def wait_for(self, future: typing.Awaitable[T]) -> T:
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is self.event_loop:
            warnings.warn(
                "wait_for invoked from the node's own event loop thread; this will block the loop on itself. Await the coroutine directly instead.",
                RuntimeWarning,
                stacklevel=2,
            )
            traceback.print_stack()

        async def coro() -> T:
            return await future

        return asyncio.run_coroutine_threadsafe(coro(), self.event_loop).result()

    def sync_wrap(self, fn: typing.Callable[..., typing.Awaitable[T]]) -> typing.Callable[..., T]:
        @functools.wraps(fn)
        def sync_fn(*args: object, **kwargs: object) -> T:
            return self.wait_for(fn(*args, **kwargs))

        return sync_fn

    def loop_future(self, awaitable: typing.Awaitable[T]) -> rclpy.task.Future:
        """rclpy Future resolved once awaitable completes on the event loop."""
        ros_future = rclpy.task.Future()

        async def coro() -> T:
            return await awaitable

        def on_loop_done(done: concurrent.futures.Future[T]) -> None:
            if done.cancelled():
                ros_future.set_exception(asyncio.CancelledError())  # pyright: ignore[reportArgumentType]
            elif (exc := done.exception()) is not None:
                ros_future.set_exception(exc)  # pyright: ignore[reportArgumentType]
            else:
                ros_future.set_result(done.result())

        asyncio.run_coroutine_threadsafe(coro(), self.event_loop).add_done_callback(on_loop_done)
        return ros_future

    def ros_callback[F: typing.Callable[..., object]](self, fn: F) -> F:
        """Executor-ready callback: coroutine functions run on the event loop without holding an executor thread."""
        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def ros_fn(*args: object, **kwargs: object) -> object:
                return await self.loop_future(fn(*args, **kwargs))

            return typing.cast(F, ros_fn)

        @functools.wraps(fn)
        def sync_fn(*args: object, **kwargs: object) -> object:
            result = fn(*args, **kwargs)
            if inspect.isawaitable(result):
                return self.wait_for(result)
            return result

        return typing.cast(F, sync_fn)

    async def await_ros(self, ros_future: rclpy.task.Future) -> typing.Any:  # noqa: ANN401
        """Wraps a ROS Future into an Asyncio Future so it can be awaited."""
        aio_future = self.__loop.create_future()

        def on_ros_done(fut: rclpy.task.Future) -> None:
            if aio_future.cancelled():
                return

            try:
                result = fut.result()
                self.__loop.call_soon_threadsafe(aio_future.set_result, result)
            except Exception as e:
                self.__loop.call_soon_threadsafe(aio_future.set_exception, e)

        ros_future.add_done_callback(on_ros_done)

        return await aio_future

    def create_subscription(
        self,
        msg_type: type[MsgT],
        topic: str,
        callback: SubscriptionCallbackUnion[MsgT],
        qos_profile: rclpy.client.QoSProfile | int,
        *,
        callback_group: rclpy.client.CallbackGroup | None = None,
        event_callbacks: rclpy.node.SubscriptionEventCallbacks | None = None,
        qos_overriding_options: rclpy.node.QoSOverridingOptions | None = None,
        raw: bool = False,
        content_filter_options: ContentFilterOptions | None = None,
        acceptable_buffer_backends: str | None = None,
    ) -> rclpy.node.Subscription[MsgT]:
        wrapped = self.ros_callback(callback)
        return super().create_subscription(
            msg_type,
            topic,
            wrapped,
            qos_profile,
            callback_group=callback_group,
            event_callbacks=event_callbacks,
            qos_overriding_options=qos_overriding_options,
            raw=raw,
            content_filter_options=content_filter_options,
            acceptable_buffer_backends=acceptable_buffer_backends,
        )

    def create_service(
        self,
        srv_type: type[Srv[SrvRequestT, SrvResponseT]],
        srv_name: str,
        callback: ServiceCallbackUnion[SrvRequestT, SrvResponseT],
        *,
        qos_profile: rclpy.client.QoSProfile = rclpy.qos.qos_profile_services_default,
        callback_group: rclpy.client.CallbackGroup | None = None,
    ) -> rclpy.node.Service[SrvRequestT, SrvResponseT]:
        wrapped = self.ros_callback(callback)
        return super().create_service(srv_type, srv_name, wrapped, qos_profile=qos_profile, callback_group=callback_group)

    def create_client_wrapper(
        self,
        srv_type: type,
        srv_name: str,
        timeout: float = 60.0,
        *,
        qos_profile: rclpy.client.QoSProfile = rclpy.qos.qos_profile_services_default,
        callback_group: rclpy.client.CallbackGroup | None = None,
        probe: object | None = None,
    ) -> ClientWrapper:
        return ClientWrapper(
            self,
            self.create_client(srv_type, srv_name, qos_profile=qos_profile, callback_group=callback_group),
            timeout=timeout,
            probe=probe,
        )

    def create_action_client_wrapper(self, action_type: type, action_name: str, timeout: float = 60.0, *, callback_group: rclpy.client.CallbackGroup | None = None) -> ActionClientWrapper:
        return ActionClientWrapper(
            self,
            rclpy.action.ActionClient(self, action_type, action_name, callback_group=callback_group),
            timeout=timeout,
        )


class AsyncUtil:
    @classmethod
    async def timeout(cls, coro: typing.Awaitable[T], timeout_sec: float) -> T | None:
        try:
            return await asyncio.wait_for(coro, timeout=timeout_sec)
        except TimeoutError:
            return None


ServiceT = typing.TypeVar('ServiceT')


class ClientWrapper(typing.Generic[ServiceT]):
    """Async wrapper around rclpy.client.Client."""

    def __init__(self, node: AsyncNode, client: rclpy.client.Client, timeout: float = 60.0, probe: object | None = None):
        self._node: AsyncNode = node
        self._client: rclpy.client.Client = client
        self._timeout: float = timeout
        self._probe: object | None = probe
        self._primed: bool = probe is None

    @property
    def client(self) -> rclpy.client.Client:
        return self._client

    async def prime(self) -> None:
        """Answer the caller's harmless probe, the one request the wrapper may repeat, so the first real call does not meet a dropped reply."""
        if self._primed:
            return
        probe = self._probe
        if probe is None:
            return
        for _ in range(3):
            if await self._send(probe, timeout_sec=min(2.0, self._timeout)) is not None:
                self._primed = True
                return
        self._node.get_logger().warning(f"no answer to the warm-up of {self._client.srv_name}, the first call may meet a dropped reply")

    async def _send(self, request: object, timeout_sec: float) -> typing.Any | None:  # noqa: ANN401
        ros_future = self._client.call_async(request)
        res = await AsyncUtil.timeout(self._node.await_ros(ros_future), timeout_sec=timeout_sec)
        if res is None:
            self._client.remove_pending_request(ros_future)
        return res

    async def call_timeout(
        self,
        request: object,
        timeout_sec: float | None = None,
    ) -> typing.Any | None:  # noqa: ANN401
        if timeout_sec is None:
            timeout_sec = self._timeout
        await self.prime()
        ros_future = self._client.call_async(request)
        res = await AsyncUtil.timeout(self._node.await_ros(ros_future), timeout_sec=timeout_sec)
        if res is None:
            self._client.remove_pending_request(ros_future)
            self._node.get_logger().warning(f"Service call to {self._client.srv_name} timed out after {timeout_sec} seconds")
        return res

    def call_timeout_sync(
        self,
        request: object,
        timeout_sec: float | None = None,
    ) -> typing.Any | None:  # noqa: ANN401
        if timeout_sec is None:
            timeout_sec = self._timeout

        return self._node.wait_for(
            self.call_timeout(
                request,
                timeout_sec=timeout_sec,
            )
        )

    async def call_forever(
        self,
        request: object,
        what: str | None = None,
        timeout_sec: float | None = None,
    ) -> typing.Any:  # noqa: ANN401
        """Ensure + await the response, bounded by `timeout_sec` (default the wrapper's) so a dropped reply cannot hang the caller forever."""
        await self.ensure()
        await self.prime()
        if timeout_sec is None:
            timeout_sec = self._timeout
        res = await self._send(request, timeout_sec)
        if res is None:
            raise TimeoutError(f"no {what if what is not None else 'response'} from {self._client.srv_name} within {timeout_sec}s")
        return res

    async def ensure(self, timeout_sec: float | None = None) -> bool:
        if timeout_sec is None:
            await self._node.poll(self._client.service_is_ready, f"service {self._client.srv_name}")
            return True
        return await self._node.wait_for_service_async(self._client, timeout=timeout_sec)


ActionT = typing.TypeVar('ActionT')
ResultT = typing_extensions.TypeVar('ResultT', default=typing.Any)


def _cancel_late_goal(send_future: rclpy.task.Future) -> None:
    """Cancel a goal the server accepts after its sender stopped waiting."""
    if send_future.cancelled() or send_future.exception() is not None:
        return
    goal_handle = send_future.result()
    if goal_handle is not None and goal_handle.accepted:
        goal_handle.cancel_goal_async()


class ActionClientWrapper(typing.Generic[ActionT, ResultT]):
    """Async wrapper around rclpy.action.ActionClient."""

    def __init__(self, node: AsyncNode, action_client: rclpy.action.ActionClient, timeout: float = 60.0):
        self._node: AsyncNode = node
        self._client: rclpy.action.ActionClient = action_client
        self._timeout: float = timeout

    @property
    def client(self) -> rclpy.action.ActionClient:
        return self._client

    async def send_goal(
        self,
        goal: object,
        *,
        feedback_callback: typing.Callable[[typing.Any], None] | None = None,
    ) -> rclpy.action.client.ClientGoalHandle:
        send_future = self._client.send_goal_async(goal, feedback_callback=feedback_callback)
        try:
            goal_handle = await self._node.await_ros(send_future)
        except BaseException:
            send_future.add_done_callback(_cancel_late_goal)
            raise
        if not goal_handle.accepted:
            raise RuntimeError(f"goal was rejected by action server {self._client._action_name!r}")
        return goal_handle

    async def send_goal_timeout(
        self,
        goal: object,
        timeout_sec: float | None = None,
        *,
        feedback_callback: typing.Callable[[typing.Any], None] | None = None,
    ) -> rclpy.action.client.ClientGoalHandle | None:
        if timeout_sec is None:
            timeout_sec = self._timeout
        res = await AsyncUtil.timeout(
            self.send_goal(goal, feedback_callback=feedback_callback),
            timeout_sec=timeout_sec,
        )
        if res is None:
            self._node.get_logger().warning(f"send_goal to {self._client._action_name} timed out after {timeout_sec} seconds")
        return res

    async def await_result(
        self,
        goal_handle: rclpy.action.client.ClientGoalHandle,
    ) -> ResultT:
        return await self._node.await_ros(goal_handle.get_result_async())

    async def await_result_timeout(
        self,
        goal_handle: rclpy.action.client.ClientGoalHandle,
        timeout_sec: float | None = None,
    ) -> ResultT | None:
        if timeout_sec is None:
            timeout_sec = self._timeout
        res = await AsyncUtil.timeout(
            self.await_result(goal_handle),
            timeout_sec=timeout_sec,
        )
        if res is None:
            self._node.get_logger().warning(f"await_result on {self._client._action_name} timed out after {timeout_sec} seconds")
        return res

    async def send_and_await(
        self,
        goal: object,
        timeout_sec: float | None = None,
        *,
        feedback_callback: typing.Callable[[typing.Any], None] | None = None,
    ) -> ResultT | None:
        if timeout_sec is None:
            timeout_sec = self._timeout
        goal_handle = await self.send_goal_timeout(goal, timeout_sec=timeout_sec, feedback_callback=feedback_callback)
        if goal_handle is None:
            return None
        return await self.await_result_timeout(goal_handle, timeout_sec=timeout_sec)

    async def cancel(self, goal_handle: rclpy.action.client.ClientGoalHandle) -> object:
        return await self._node.await_ros(goal_handle.cancel_goal_async())

    async def ensure(self, timeout_sec: float | None = None) -> bool:
        if timeout_sec is None:
            await self._node.poll(self._client.server_is_ready, f"action server {self._client._action_name}")
            return True
        start_time = self._node.wall_time
        interval = 0.1
        while not self._node.entity_ready(self._client.server_is_ready):
            if (self._node.wall_time - start_time).to_seconds() >= timeout_sec:
                return False
            await asyncio.sleep(interval)
        return True
