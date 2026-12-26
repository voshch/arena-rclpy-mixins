import asyncio
import contextlib
import datetime
import functools
import inspect
import math
import threading
import time
import typing

import attrs
import builtin_interfaces.msg
import rclpy.callback_groups
import rclpy.client
import rclpy.clock
import rclpy.duration
import rclpy.guard_condition
import rclpy.node
import rclpy.publisher
import rclpy.qos
import rclpy.service
import rclpy.subscription
import rclpy.time
import rclpy.timer
import rclpy.type_support
import rosgraph_msgs.msg
from rclpy.exceptions import InvalidHandle
from rclpy.impl.implementation_singleton import rclpy_implementation as _rclpy
from typing_extensions import Self

from arena_rclpy_mixins.events_executor import DrainingEventsExecutor

T = typing.TypeVar('T')


class _Header(typing.Protocol):
    @property
    def stamp(self) -> builtin_interfaces.msg.Time: ...


class _Stamped(typing.Protocol):
    @property
    def header(self) -> _Header: ...


_StampedT = typing.TypeVar('_StampedT', bound=_Stamped)


def _invoke(callback: typing.Callable[..., object], info: rclpy.timer.TimerInfo) -> object:
    """`callback` called as a timer's executor would, with `info` where its signature takes one."""
    parameters = inspect.signature(callback).parameters.values()
    for parameter in parameters:
        if parameter.annotation is rclpy.timer.TimerInfo:
            return callback(**{parameter.name: info})
    positional = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    if any(parameter.kind in positional and parameter.default is inspect.Parameter.empty for parameter in parameters):
        return callback(info)
    return callback()


def _gated[F: typing.Callable[..., object]](callback: F, due: typing.Callable[[], bool]) -> F:
    """`callback` run only while `due` holds, a coroutine function stays one."""
    if inspect.iscoroutinefunction(callback):

        @functools.wraps(callback)
        async def gated_async(*args: rclpy.timer.TimerInfo, **info: rclpy.timer.TimerInfo) -> object:
            return await callback(*args, **info) if due() else None

        return typing.cast(F, gated_async)

    @functools.wraps(callback)
    def gated(*args: rclpy.timer.TimerInfo, **info: rclpy.timer.TimerInfo) -> object:
        return callback(*args, **info) if due() else None

    return typing.cast(F, gated)


_CLOCK_QOS = rclpy.qos.QoSProfile(
    depth=1,
    reliability=rclpy.qos.ReliabilityPolicy.BEST_EFFORT,
    durability=rclpy.qos.DurabilityPolicy.VOLATILE,
    history=rclpy.qos.HistoryPolicy.KEEP_LAST,
)

_STEPS_QOS = rclpy.qos.QoSProfile(
    depth=100,
    reliability=rclpy.qos.ReliabilityPolicy.BEST_EFFORT,
    durability=rclpy.qos.DurabilityPolicy.VOLATILE,
    history=rclpy.qos.HistoryPolicy.KEEP_LAST,
)

_NANOSECONDS_PER_SECOND = 10**9
_RATE_CATCH_UP_MAX = 5


@functools.total_ordering
@attrs.define
class Time:
    """
    Wrapper for builtin_interfaces.msg.Time
    """

    sec: int = attrs.field(converter=int, default=0)
    nanosec: int = attrs.field(converter=int, default=0)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, type(self)):
            other = self.parse(other)  # type: ignore
        return self.sec == other.sec and self.nanosec == other.nanosec

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, type(self)):
            other = self.parse(other)  # type: ignore
        return (self.sec, self.nanosec) < (other.sec, other.nanosec)

    def __add__(self, other: object) -> Self:
        if not isinstance(other, type(self)):
            other = self.parse(other)  # type: ignore

        return self.from_nanoseconds(self.to_nanoseconds() + other.to_nanoseconds())

    def __sub__(self, other: object) -> Self:
        """Differences may be negative, e.g. across a sim-clock rewind or wall-clock skew."""
        if not isinstance(other, type(self)):
            other = self.parse(other)  # type: ignore
        return self.from_nanoseconds(self.to_nanoseconds() - other.to_nanoseconds())

    # Parsing

    @classmethod
    def from_rclpy(cls, v: rclpy.time.Time) -> Self:
        sec, nanosec = v.seconds_nanoseconds()
        return cls(
            sec=sec,
            nanosec=nanosec,
        )

    @classmethod
    def from_msg(cls, v: builtin_interfaces.msg.Time) -> Self:
        return cls(
            sec=v.sec,
            nanosec=v.nanosec,
        )

    @classmethod
    def from_rosgraph_msg(cls, v: rosgraph_msgs.msg.Clock) -> Self:
        return cls.from_msg(v.clock)

    @classmethod
    def from_float(cls, v: float) -> Self:
        sec = math.floor(v)
        nanosec = int((v - sec) * 1e9)
        return cls(
            sec=sec,
            nanosec=nanosec,
        )

    @classmethod
    def from_nanoseconds(cls, v: int) -> Self:
        """Normalizes so nanosec stays in [0, 1e9), which `to_msg` requires (uint32)."""
        sec, nanosec = divmod(int(v), _NANOSECONDS_PER_SECOND)
        return cls(
            sec=sec,
            nanosec=nanosec,
        )

    @classmethod
    def parse(cls, v: builtin_interfaces.msg.Time | rosgraph_msgs.msg.Clock | rclpy.time.Time | float) -> Self:
        """s.fr
        Create instance from either builtin_interfaces.msg.Time or rclpy.time.Time object.
        """
        if isinstance(v, builtin_interfaces.msg.Time):
            return cls.from_msg(v)
        elif isinstance(v, rosgraph_msgs.msg.Clock):
            return cls.from_rosgraph_msg(v)
        elif isinstance(v, rclpy.time.Time):
            return cls.from_rclpy(v)
        elif isinstance(v, (int, float)):
            return cls.from_float(v)
        else:
            raise TypeError(f'Cannot parse Time from type: {type(v)}')

    # Converting

    def to_rclpy(self) -> rclpy.time.Time:
        """
        Create rclpy.time.Time from self.
        """
        return rclpy.time.Time(
            seconds=self.sec,
            nanoseconds=self.nanosec,
        )

    def to_msg(self) -> builtin_interfaces.msg.Time:
        """
        Create builtin_interfaces.msg.Time from self.
        """
        return builtin_interfaces.msg.Time(
            sec=self.sec,
            nanosec=self.nanosec,
        )

    def to_rosgraph_msg(self) -> rosgraph_msgs.msg.Clock:
        """
        Create rosgraph_msgs.msg.Clock from self.
        """
        return rosgraph_msgs.msg.Clock(clock=self.to_msg())

    def to_seconds(self) -> float:
        """
        Convert to seconds
        """
        return self.sec + self.nanosec / 1e9

    def to_nanoseconds(self) -> int:
        """
        Convert to nanoseconds
        """
        return self.sec * _NANOSECONDS_PER_SECOND + self.nanosec


def _resolve(future: asyncio.Future[None]) -> None:
    if not future.done():
        future.set_result(None)


class RateTick(float):
    """Seconds since the previous firing of a sim-time rate, with `at`, the sim time it was due."""

    at: Time

    def __new__(cls, dt: float, at: Time) -> Self:
        tick = super().__new__(cls, dt)
        tick.at = at
        return tick


class TimeNode(rclpy.node.Node):
    """Mixin class to provide clock utilities for rclpy nodes."""

    stopping: bool = False

    def __init__(self, node_name: str, *args: object, **kwargs: object) -> None:
        super().__init__(node_name, *args, **kwargs)
        self.context.untrack_node(self)
        self.__clock_subscriber = self.create_subscription(
            rosgraph_msgs.msg.Clock,
            '/clock',
            self.__clock_callback,
            _CLOCK_QOS,
        )
        self.__sim_time: Time = Time()
        self.__noted: Time | None = None
        self.__last_clock: Time | None = None
        self.__time_lock = threading.Lock()
        self.__wall_clock: rclpy.clock.Clock | None = None
        self.__clock_waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]] = []
        self.__clock_listeners: list[typing.Callable[[Time], None]] = []
        self.__step_subscriber: rclpy.subscription.Subscription | None = None
        self.__step_listeners: list[typing.Callable[[Time], None]] = []
        self.__clock_lock = threading.Lock()
        self.__owed: dict[rclpy.timer.Timer, tuple[int, int, int]] = {}
        self.__settling = False
        self.__clock_jump = self.get_clock().create_jump_callback(
            rclpy.clock.JumpThreshold(min_forward=rclpy.duration.Duration(nanoseconds=1), min_backward=rclpy.duration.Duration(nanoseconds=-1), on_clock_change=False),
            post_callback=self.__on_clock_jump,
        )

    def __ros_time(self) -> Time | None:
        clock = self.get_clock()
        if clock.clock_type == rclpy.clock.ClockType.ROS_TIME and clock.ros_time_is_active:
            return Time.parse(clock.now())
        return None

    def __on_clock_jump(self, jump: rclpy.clock.TimeJump) -> None:
        """Holds the node clock's new time before any timer on that clock is dispatched."""
        now = self.__ros_time()
        if now is not None:
            with self.__time_lock:
                if jump.delta.nanoseconds < 0:
                    self.__noted = None
                noted = self.__noted
                self.__sim_time = noted if noted is not None and now < noted else now

    async def __settle_owed(self) -> None:
        """Moves each timer a repeated dispatch pushed back onto its grid, unless it was cancelled, retuned or reset since, and runs once one whose grid call has passed."""
        with self.__clock_lock:
            owed, self.__owed = self.__owed, {}
            self.__settling = False
        now = self.__ros_time()
        if now is None:
            return
        now_ns = now.to_nanoseconds()
        late: list[rclpy.timer.Timer] = []
        for timer, (target_ns, period_ns, pushed_ns) in owed.items():
            with contextlib.suppress(InvalidHandle):
                until = timer.time_until_next_call()
                if until is None or timer.is_canceled() or timer.timer_period_ns != period_ns or now_ns + until != pushed_ns:
                    continue
                due_ns = target_ns if target_ns > now_ns else target_ns + ((now_ns - target_ns) // period_ns + 1) * period_ns
                timer.timer_period_ns = due_ns - now_ns
                timer.reset()
                timer.timer_period_ns = period_ns
                if due_ns != target_ns:
                    late.append(timer)
        for timer in late:
            if (callback := timer.callback) is None:
                continue
            info = rclpy.timer.TimerInfo(expected_call_time=now_ns, actual_call_time=now_ns, clock_type=timer.clock.clock_type)
            result = _invoke(callback, info)
            if inspect.isawaitable(result):
                await result

    def __clock_callback(self, msg: rosgraph_msgs.msg.Clock):
        """Callback for /clock topic to update node clock when using simulated time.

        Args:
            msg (rosgraph_msgs.msg.Clock): Clock message
        """
        now = Time.from_rosgraph_msg(msg)
        ros_now = self.__ros_time()
        latest = now if ros_now is None else max(now, ros_now)
        with self.__time_lock:
            if self.__last_clock is not None and now < self.__last_clock:
                self.__noted = None
                latest = now
            self.__last_clock = now
            noted = self.__noted
            if noted is not None and latest < noted:
                latest = noted
            else:
                self.__noted = None
            self.__sim_time = latest
        with self.__clock_lock:
            listeners = list(self.__clock_listeners)
            waiters, self.__clock_waiters = self.__clock_waiters, []
        for listener in listeners:
            listener(now)
        for loop, future in waiters:
            loop.call_soon_threadsafe(_resolve, future)

    def note_sim_time(self, now: Time) -> None:
        """Advance sim_time to a time reported outside /clock, never moving it back."""
        with self.__time_lock:
            if now <= self.__sim_time:
                return
            self.__noted = now
            self.__sim_time = now
        with self.__clock_lock:
            waiters, self.__clock_waiters = self.__clock_waiters, []
        for loop, future in waiters:
            loop.call_soon_threadsafe(_resolve, future)

    def on_clock(self, callback: typing.Callable[[Time], None]) -> typing.Callable[[], None]:
        """Call `callback` with each /clock time `sim_time` takes, only the newest of a burst. Returns the removal."""
        with self.__clock_lock:
            self.__clock_listeners.append(callback)

        def remove() -> None:
            with self.__clock_lock:
                self.__clock_listeners.remove(callback)

        return remove

    def on_step(self, callback: typing.Callable[[Time], None]) -> typing.Callable[[], None]:
        """Call `callback` with the time of every /clock message, each one of a burst too, after `sim_time` reached it. Returns the removal."""
        with self.__clock_lock:
            self.__step_listeners.append(callback)
            subscribe = self.__step_subscriber is None and len(self.__step_listeners) == 1
        if subscribe:
            self.__step_subscriber = self.create_subscription(rosgraph_msgs.msg.Clock, '/clock', self.__step_callback, _STEPS_QOS)

        def remove() -> None:
            with self.__clock_lock:
                self.__step_listeners.remove(callback)

        return remove

    def __step_callback(self, msg: rosgraph_msgs.msg.Clock) -> None:
        now = Time.from_rosgraph_msg(msg)
        with self.__time_lock:
            self.__sim_time = max(self.__sim_time, now)
        with self.__clock_lock:
            listeners = list(self.__step_listeners)
        for listener in listeners:
            listener(now)

    def next_clock(self) -> asyncio.Future[None]:
        """Future resolved by the next /clock message."""
        loop = asyncio.get_running_loop()
        future: asyncio.Future[None] = loop.create_future()
        with self.__clock_lock:
            self.__clock_waiters.append((loop, future))
        return future

    async def await_sim_time(self, target: Time, freeze_timeout: float | None = None) -> bool:
        """Wait until sim time reaches target. False once /clock stays silent for freeze_timeout."""
        while True:
            future = self.next_clock()
            if self.sim_time >= target:
                return True
            try:
                await asyncio.wait_for(future, timeout=freeze_timeout)
            except TimeoutError:
                return False

    @property
    def sim_time(self) -> Time:
        """Get the latest simulated time received from /clock topic.

        Returns:
            Time: Simulated time
        """
        return Time(self.__sim_time.sec, self.__sim_time.nanosec)

    async def await_forever(
        self,
        awaitable: typing.Awaitable[T],
        what: str,
        warn_period: float = 10.0,
    ) -> T:
        """Unbounded await that narrates the wait on a fixed cadence. The caller owns cancellation."""
        task = asyncio.ensure_future(awaitable)
        loop = asyncio.get_running_loop()
        start = loop.time()
        try:
            while True:
                done, _ = await asyncio.wait({task}, timeout=warn_period)
                if done:
                    return task.result()
                self.get_logger().warning(f"waiting on {what} ({loop.time() - start:.0f}s)")
        except asyncio.CancelledError:
            task.cancel()
            raise

    def entity_ready(self, ready: typing.Callable[[], bool]) -> bool:
        """`ready()` of a ROS entity, cancelling the wait on one the stopping node already destroyed."""
        try:
            return ready()
        except (InvalidHandle, _rclpy.RCLError):
            if self.stopping:
                raise asyncio.CancelledError from None
            raise

    async def poll(
        self,
        predicate: typing.Callable[[], bool],
        what: str,
        warn_period: float = 10.0,
        interval: float = 0.1,
    ) -> None:
        """Unbounded predicate poll that narrates the wait on a fixed cadence."""
        loop = asyncio.get_running_loop()
        start = loop.time()
        next_warn = warn_period
        while not self.entity_ready(predicate):
            await asyncio.sleep(interval)
            elapsed = loop.time() - start
            if elapsed >= next_warn:
                self.get_logger().warning(f"waiting on {what} ({elapsed:.0f}s)")
                next_warn = elapsed + warn_period

    async def arrives(
        self,
        topic: str,
        msg_type: type[_StampedT],
        *,
        min_stamp: Time | None = None,
        qos: int | rclpy.qos.QoSProfile = 10,
        warn_period: float = 10.0,
    ) -> _StampedT:
        """Temp-subscribe to topic, resolve on first message with header.stamp >= min_stamp
        (any message when min_stamp is None). Unbounded, narrates at warn_period."""
        if not issubclass(msg_type, rclpy.type_support.Msg):
            raise TypeError(f"{msg_type!r} is no message type")
        result: list[_StampedT] = []

        def _callback(msg: _StampedT) -> None:
            if result:
                return
            if min_stamp is None or Time.from_msg(msg.header.stamp) >= min_stamp:
                result.append(msg)

        sub = self.create_subscription(msg_type, topic, _callback, qos)
        try:
            await self.poll(lambda: bool(result), topic, warn_period=warn_period)
        finally:
            self.destroy_subscription(sub)
        return result[0]

    async def await_sim_step(self, timeout_sec: float | None = None) -> bool:
        """Block until /clock advances past its current value (proof the sim is stepping). False on timeout."""
        start = self.sim_time.to_seconds()

        if timeout_sec is None:
            await self.poll(lambda: self.sim_time.to_seconds() > start, "sim clock step")
            return True

        async def _wait() -> None:
            while self.sim_time.to_seconds() <= start:
                await asyncio.sleep(0.01)

        try:
            await asyncio.wait_for(_wait(), timeout=timeout_sec)
        except TimeoutError:
            return False
        return True

    @property
    def wall_time(self) -> Time:
        """Get the current wall time.

        Returns:
            Time: Wall time
        """
        now = datetime.datetime.now()
        sec = int(now.timestamp())
        nanosec = int(now.microsecond * 1e3)
        return Time(sec=sec, nanosec=nanosec)

    @property
    def time(self) -> Time:
        """Get the current time. Sim time if using ROS time, wall time otherwise.

        Returns:
            Time: Current time
        """
        now = self.get_clock().now()
        sec, nanosec = now.seconds_nanoseconds()
        return Time(sec=sec, nanosec=nanosec)

    @property
    def wall_clock(self) -> rclpy.clock.Clock:
        """Steady wall clock, immune to NTP adjustments. Memoized; reusable across timers."""
        if self.__wall_clock is None:
            self.__wall_clock = rclpy.clock.Clock(clock_type=rclpy.clock.ClockType.STEADY_TIME)
        return self.__wall_clock

    def create_timer(
        self,
        timer_period_sec: float,
        callback: rclpy.timer.TimerCallbackUnion | None,
        callback_group: rclpy.callback_groups.CallbackGroup | None = None,
        clock: rclpy.clock.Clock | None = None,
        autostart: bool = True,
    ) -> rclpy.timer.Timer:
        """Timer that under sim time skips a repeated dispatch, one leaving its next call more than a period away, and moves that call back onto its grid once the queued dispatches have run."""
        timer: rclpy.timer.Timer

        def _due() -> bool:
            try:
                until = timer.time_until_next_call()
                period = timer.timer_period_ns
            except InvalidHandle:
                return False
            if until is None or until <= period or timer.clock is not self.get_clock():
                return True
            now = self.__ros_time()
            if now is None:
                return True
            pushed = now.to_nanoseconds() + until
            executor = self.executor
            with self.__clock_lock:
                owed = self.__owed.get(timer)
                target = owed[0] if owed is not None and owed[2] == pushed - period else pushed - period
                self.__owed[timer] = (target, period, pushed)
                settle = executor is not None and not self.__settling
                self.__settling = self.__settling or settle
            if settle and executor is not None:
                executor.create_task(self.__settle_owed)
            return False

        guarded = None if callback is None else _gated(callback, _due)
        timer = super().create_timer(timer_period_sec, guarded, callback_group=callback_group, clock=clock, autostart=autostart)
        return timer

    def __destroy[T](self, destroy: typing.Callable[[], T]) -> T:
        executor = self.executor
        if isinstance(executor, DrainingEventsExecutor):
            return executor.destroy(destroy)
        return destroy()

    def destroy_publisher(self, publisher: rclpy.publisher.Publisher) -> bool:
        return self.__destroy(functools.partial(super().destroy_publisher, publisher))

    def destroy_subscription(self, subscription: rclpy.subscription.Subscription) -> bool:
        return self.__destroy(functools.partial(super().destroy_subscription, subscription))

    def destroy_client(self, client: rclpy.client.Client) -> bool:
        return self.__destroy(functools.partial(super().destroy_client, client))

    def destroy_service(self, service: rclpy.service.Service) -> bool:
        return self.__destroy(functools.partial(super().destroy_service, service))

    def destroy_timer(self, timer: rclpy.timer.Timer) -> bool:
        with self.__clock_lock:
            self.__owed.pop(timer, None)
        return self.__destroy(functools.partial(super().destroy_timer, timer))

    def destroy_guard_condition(self, guard: rclpy.guard_condition.GuardCondition) -> bool:
        return self.__destroy(functools.partial(super().destroy_guard_condition, guard))

    def destroy_node(self) -> None:
        self.__destroy(super().destroy_node)

    def wall_timer(
        self,
        period_sec: float,
        callback: typing.Callable[[], None],
        *,
        callback_group: rclpy.callback_groups.CallbackGroup | None = None,
    ) -> rclpy.timer.Timer:
        """Create a timer driven by the steady wall clock, regardless of the node's `use_sim_time`."""
        return self.create_timer(
            period_sec,
            callback,
            clock=self.wall_clock,
            callback_group=callback_group,
        )

    @contextlib.contextmanager
    def sim_time_rate(self, rate: float, lifetime: float | None = None, *, catch_up: bool = True) -> typing.Generator[tuple[asyncio.Event, asyncio.Queue[RateTick]], None, None]:
        """Context manager to perform a task at a given simulated time rate.

        Usage:
            ```
            with node.sim_time_rate(10.0) as (done, rate):
                while not done.is_set():
                    tick = await rate.get()
                    # do something at tick.at, tick seconds after the previous one
            ```

        Can be canceled by setting the `done` event or exiting the context.

        Args:
            rate (float): Rate in Hz, due on a grid anchored at entry.
            lifetime (float | None): Optional lifetime in seconds for the rate context.
            catch_up (bool): A clock step past several grid times fires once for each, up to `_RATE_CATCH_UP_MAX`. Off, it fires once at the last one.

        Yields:
            asyncio.Queue: Queue of `RateTick`s, the first at entry.
        """
        interval_ns = round(_NANOSECONDS_PER_SECOND / rate)
        due_ns = self.sim_time.to_nanoseconds()
        finish_time = self.sim_time + Time.from_float(lifetime) if lifetime is not None else None
        loop = asyncio.get_running_loop()

        done = asyncio.Event()
        events: asyncio.Queue[RateTick] = asyncio.Queue()

        def _put(dt_ns: int, at_ns: int) -> None:
            loop.call_soon_threadsafe(events.put_nowait, RateTick(dt_ns / _NANOSECONDS_PER_SECOND, Time.from_nanoseconds(at_ns)))

        def _on_clock(now: Time) -> None:
            nonlocal due_ns
            if done.is_set():
                return
            now_ns = now.to_nanoseconds()
            passed = (now_ns - due_ns) // interval_ns
            if now_ns < due_ns - interval_ns or (catch_up and passed > _RATE_CATCH_UP_MAX):
                _put(max(now_ns - due_ns, 0), now_ns)
                due_ns = now_ns
                fired = True
            elif fired := passed > 0:
                if catch_up:
                    for _ in range(passed):
                        due_ns += interval_ns
                        _put(interval_ns, due_ns)
                else:
                    _put(passed * interval_ns, due_ns + passed * interval_ns)
                    due_ns += passed * interval_ns
            if finish_time is not None and now >= finish_time:
                loop.call_soon_threadsafe(done.set)
                if not fired:
                    _put(max(now_ns - due_ns, 0), now_ns)

        events.put_nowait(RateTick(0.0, Time.from_nanoseconds(due_ns)))
        remove = self.on_step(_on_clock)
        try:
            yield done, events
        finally:
            remove()


class ClockEcho[T]:
    """Publisher that resends its latest message when /clock repeats the time it last saw, at most once per `min_interval_s` of wall time, and drops it when /clock goes back."""

    def __init__(self, node: TimeNode, publisher: rclpy.publisher.Publisher, min_interval_s: float = 0.25) -> None:
        self._publisher = publisher
        self._min_interval_s = min_interval_s
        self._latest: T | None = None
        self._clock_ns: int | None = None
        self._echoed_at = -math.inf
        self._remove = node.on_clock(self._on_clock)

    @property
    def publisher(self) -> rclpy.publisher.Publisher:
        return self._publisher

    def publish(self, msg: T) -> None:
        self._latest = msg
        self._publisher.publish(msg)

    def close(self) -> None:
        """Stop echoing, the publisher stays the caller's."""
        self._remove()

    def _on_clock(self, now: Time) -> None:
        clock_ns = now.to_nanoseconds()
        if self._clock_ns is not None and clock_ns < self._clock_ns:
            self._latest = None
        repeated = clock_ns == self._clock_ns
        self._clock_ns = clock_ns
        if not repeated or self._latest is None:
            return
        wall = time.monotonic()
        if wall - self._echoed_at < self._min_interval_s:
            return
        self._echoed_at = wall
        self._publisher.publish(self._latest)
