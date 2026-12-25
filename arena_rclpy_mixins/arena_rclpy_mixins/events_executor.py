"""EventsExecutor that keeps a removed waitable registered until its queued events have run and destroys entities only on its own thread."""

from __future__ import annotations

import contextlib
import ctypes
import faulthandler
import functools
import threading
import types
import typing
import weakref

from rclpy.exceptions import InvalidHandle
from rclpy.impl.implementation_singleton import rclpy_implementation as _rclpy
from rclpy.waitable import NumberOfEntities

if typing.TYPE_CHECKING:
    import rclpy.context
    import rclpy.executors
    import rclpy.node
    import rclpy.subscription
    import rclpy.task
    import rclpy.waitable

_DESTROY_WAIT_S = 1.0
_UPDATE_WAIT_S = 1.0
_rcl = ctypes.CDLL("librcl.so")
_SET_CALLBACK = {
    "subscriptions": _rcl.rcl_subscription_set_on_new_message_callback,
    "clients": _rcl.rcl_client_set_on_new_response_callback,
    "services": _rcl.rcl_service_set_on_new_request_callback,
    "events": _rcl.rcl_event_set_callback,
}
for _function in _SET_CALLBACK.values():
    _function.argtypes = (ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p)
    _function.restype = ctypes.c_int


class _RclWaitSet(ctypes.Structure):
    """Leading fields of rcl_wait_set_t."""

    _fields_ = [field for kind in ("subscriptions", "guard_conditions", "timers", "clients", "services", "events") for field in ((kind, ctypes.POINTER(ctypes.c_void_p)), (f"size_of_{kind}", ctypes.c_size_t))]


def _alive(entity: typing.Any) -> bool:  # noqa: ANN401
    """Whether `entity` can still be entered, False once its destruction was requested."""
    try:
        entity.__enter__()
    except InvalidHandle:
        return False
    entity.__exit__(None, None, None)
    return True


class _Update:
    """Lock the spinning thread holds from listing entities until the update that registers them ended, which removals and destroys from other threads wait up to a second for."""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self._held = False
        self._executor: weakref.ref[DrainingEventsExecutor] | None = None

    def bind(self, executor: DrainingEventsExecutor) -> None:
        self._executor = weakref.ref(executor)

    def begin(self) -> None:
        if self._held:
            return
        self.lock.acquire()
        self._held = True
        if self._executor is not None and (executor := self._executor()) is not None:
            executor.create_task(self.end)

    def end(self) -> None:
        if self._held:
            self._held = False
            self.lock.release()

    def listed(self, subscription: rclpy.subscription.Subscription) -> None:
        """Have the executor take what `subscription` holds, after the update that registers it."""
        if self._executor is not None and (executor := self._executor()) is not None:
            executor.create_task(executor.take_pending, subscription)

    @contextlib.contextmanager
    def waited(self) -> typing.Iterator[None]:
        """Hold the lock for the block, or run it without the lock once a second passed."""
        locked = self.lock.acquire(timeout=_UPDATE_WAIT_S)
        try:
            yield
        finally:
            if locked:
                self.lock.release()


class _Destroying(threading.local):
    """Per thread, whether it runs a destroy of this executor off the spinning thread."""

    active = False


class _WaitableSlot:
    """A waitable as the executor holds it: once retired or destroyed it gets no new events and ignores the queued ones."""

    def __init__(self, waitable: rclpy.waitable.Waitable) -> None:
        self._waitable = waitable
        self._entities: list[tuple[str, int]] = []
        self.retired = False
        self.drained = False
        self._destroyed = False
        self._entered = 0

    @property
    def registered(self) -> bool:
        return bool(self._entities)

    def retire(self) -> None:
        self.retired = True
        for kind, pointer in self._entities:
            code = _SET_CALLBACK[kind](pointer, None, None)
            if code != 0:
                raise RuntimeError(f"could not clear the callback of a waitable's {kind}: rcl error {code}")

    @property
    def _ignoring(self) -> bool:
        return self.retired or self._destroyed

    @property
    def _futures(self) -> typing.Sequence[object]:
        return () if self._ignoring else self._waitable._futures

    def check(self) -> None:
        if not self._ignoring and not _alive(self._waitable):
            self._destroyed = True

    def __enter__(self) -> None:
        if not self._destroyed:
            self._waitable.__enter__()
            self._entered += 1

    def __exit__(self, t: type[BaseException] | None, v: BaseException | None, tb: types.TracebackType | None) -> None:
        if self._entered:
            self._entered -= 1
            self._waitable.__exit__(t, v, tb)

    def get_num_entities(self) -> rclpy.waitable.NumberOfEntities:
        if self._destroyed:
            return NumberOfEntities()
        return self._waitable.get_num_entities()

    def add_to_wait_set(self, wait_set: _rclpy.WaitSet) -> None:
        if self._destroyed:
            self._entities = []
            return
        self._waitable.add_to_wait_set(wait_set)
        entities = _RclWaitSet.from_address(wait_set.pointer)
        self._entities = [(kind, getattr(entities, kind)[i]) for kind in _SET_CALLBACK for i in range(getattr(entities, f"size_of_{kind}"))]

    def is_ready(self, wait_set: _rclpy.WaitSet) -> bool:
        if not self._ignoring:
            try:
                return self._waitable.is_ready(wait_set)
            except InvalidHandle:
                self._destroyed = True
        return True

    def take_data(self) -> object:
        if not self._ignoring:
            try:
                return self._waitable.take_data()
            except InvalidHandle:
                self._destroyed = True
        return None

    def execute(self, taken_data: object) -> typing.Coroutine[object, object, None]:
        return _ignore() if self._ignoring else self._waitable.execute(taken_data)


async def _ignore() -> None:
    pass


class _WaitablesNode:
    """Executor node slot that owns the waitables of every node."""

    subscriptions = timers = clients = services = guards = ()

    def __init__(self, update: _Update) -> None:
        self.nodes: dict[rclpy.node.Node, _NodeView] = {}
        self._slots: dict[rclpy.waitable.Waitable, _WaitableSlot] = {}
        self._update = update

    @property
    def executor(self) -> rclpy.executors.Executor:
        executor = self._executor()
        assert executor is not None
        return executor

    @executor.setter
    def executor(self, executor: rclpy.executors.Executor) -> None:
        self._executor = weakref.ref(executor)

    @property
    def waitables(self) -> list[_WaitableSlot]:
        self._update.begin()
        live = {waitable for node in tuple(self.nodes) for waitable in node.waitables}
        for waitable, slot in tuple(self._slots.items()):
            if slot.drained:
                del self._slots[waitable]
                if waitable in live:
                    live.remove(waitable)
                    self.executor.wake()
            elif waitable not in live and not slot.registered:
                del self._slots[waitable]
            elif waitable not in live and not slot.retired:
                slot.retire()
                self.executor.create_task(self._drain, slot)
        for waitable in live - self._slots.keys():
            self._slots[waitable] = _WaitableSlot(waitable)
        for slot in self._slots.values():
            slot.check()
        return list(self._slots.values())

    def _drain(self, slot: _WaitableSlot) -> None:
        slot.drained = True
        self.executor.wake()

    def clear(self) -> None:
        self.nodes.clear()
        self._slots.clear()


class _IdleNode:
    """Executor node slot that owns no entities."""

    subscriptions = timers = clients = services = waitables = guards = ()
    executor = None


class _NodeView:
    """A node as the executor sees it, without its waitables and with no entities once removed."""

    waitables = ()

    def __init__(self, node: rclpy.node.Node, update: _Update) -> None:
        self.node = node
        self.removed = False
        self._update = update
        self._listed: weakref.WeakSet[rclpy.subscription.Subscription] = weakref.WeakSet()

    def _entities(self, kind: str) -> list[typing.Any]:
        self._update.begin()
        return [] if self.removed else [entity for entity in list(getattr(self.node, kind)) if _alive(entity.handle)]

    @property
    def subscriptions(self) -> list[typing.Any]:
        subscriptions = self._entities("subscriptions")
        for subscription in subscriptions:
            if subscription not in self._listed:
                self._update.listed(subscription)
        self._listed = weakref.WeakSet(subscriptions)
        return subscriptions

    @property
    def timers(self) -> list[typing.Any]:
        return self._entities("timers")

    @property
    def clients(self) -> list[typing.Any]:
        return self._entities("clients")

    @property
    def services(self) -> list[typing.Any]:
        return self._entities("services")

    @property
    def guards(self) -> list[typing.Any]:
        return self._entities("guards")

    @property
    def executor(self) -> rclpy.executors.Executor | None:
        return self.node.executor

    @executor.setter
    def executor(self, executor: rclpy.executors.Executor) -> None:
        self.node.executor = executor

    def __getattr__(self, name: str) -> typing.Any:  # noqa: ANN401
        return getattr(self.node, name)


class DrainingEventsExecutor(_rclpy.EventsExecutor):
    """EventsExecutor that releases a removed waitable only after the events queued for it and changes its nodes and destroys their entities only on its own thread."""

    def __init__(self, context: rclpy.context.Context) -> None:
        super().__init__(context)
        faulthandler.enable()
        self._spin_lock = threading.RLock()
        self._spinner: int | None = None
        self._update = _Update()
        self._destroying = _Destroying()
        self._waitables = _WaitablesNode(self._update)
        super().add_node(self._waitables)  # pyright: ignore[reportArgumentType]
        super().add_node(_IdleNode())  # pyright: ignore[reportArgumentType]
        context.on_shutdown(self.wake)
        self._update.bind(self)

    def add_node(self, node: rclpy.node.Node) -> bool:
        if node in self._waitables.nodes:
            return False
        view = self._waitables.nodes[node] = _NodeView(node, self._update)
        node.executor = self  # pyright: ignore[reportAttributeAccessIssue]
        self.create_task(functools.partial(_rclpy.EventsExecutor.add_node, self, view))  # pyright: ignore[reportArgumentType]
        return True

    def remove_node(self, node: rclpy.node.Node) -> None:
        with self._update.waited():
            view = self._waitables.nodes.pop(node, None)
            if view is not None:
                view.removed = True
        if view is not None:
            self.wake()
            self.create_task(functools.partial(_rclpy.EventsExecutor.remove_node, self, view))  # pyright: ignore[reportArgumentType]

    def get_nodes(self) -> list[rclpy.node.Node]:
        return list(self._waitables.nodes)

    def take_pending(self, subscription: rclpy.subscription.Subscription) -> None:
        """Deliver the messages `subscription` already holds."""
        message_only = subscription._callback_type is subscription.CallbackType.MessageOnly
        while True:
            try:
                with subscription.handle:
                    taken = subscription.handle.take_message(subscription.msg_type, subscription.raw)
            except InvalidHandle:
                return
            if taken is None:
                return
            self.create_task(subscription.callback, *(taken[:1] if message_only else taken))

    def destroy[T](self, destroy: typing.Callable[[], T]) -> T:
        """Run `destroy` on the thread that spins this executor and wait for it, or on this thread if none does or it does not get to it within a second."""
        with self._spin_lock:
            direct = self._spinner is None or self._spinner == threading.get_ident() or self._destroying.active
        if direct:
            return self._destroy_here(destroy)
        claim = threading.Lock()
        done = threading.Event()
        outcome: list[T] = []
        failure: list[BaseException] = []

        def _run() -> None:
            if not claim.acquire(blocking=False):
                return
            try:
                outcome.append(destroy())
            except BaseException as exc:
                failure.append(exc)
            finally:
                done.set()

        self.create_task(_run)
        if not done.wait(_DESTROY_WAIT_S) and claim.acquire(blocking=False):
            return self._destroy_here(destroy)
        done.wait()
        if failure:
            raise failure[0]
        return outcome[0]

    def _destroy_here[T](self, destroy: typing.Callable[[], T]) -> T:
        """Run `destroy` on this thread under the update lock, the destroys it nests running here at once."""
        outer = self._destroying.active
        self._destroying.active = True
        try:
            with self._update.waited():
                return destroy()
        finally:
            self._destroying.active = outer

    @contextlib.contextmanager
    def _spinning(self) -> typing.Iterator[None]:
        with self._spin_lock:
            previous, self._spinner = self._spinner, threading.get_ident()
        try:
            yield
        finally:
            self._update.end()
            with self._spin_lock:
                self._spinner = previous

    def spin(self) -> None:
        with self._spinning():
            super().spin()

    def spin_once(self, timeout_sec: float | None = None) -> None:
        with self._spinning():
            super().spin_once(timeout_sec)

    def spin_until_future_complete(self, future: rclpy.task.Future, timeout_sec: float | None = None) -> None:
        with self._spinning():
            super().spin_until_future_complete(future, timeout_sec)

    def spin_once_until_future_complete(self, future: rclpy.task.Future, timeout_sec: float | None = None) -> None:
        with self._spinning():
            super().spin_once_until_future_complete(future, timeout_sec)

    def shutdown(self, timeout_sec: float | None = None) -> bool:
        stopped = super().shutdown(timeout_sec)
        if stopped:
            self._waitables.clear()
        return stopped
