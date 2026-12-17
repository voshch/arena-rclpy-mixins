"""EventsExecutor that keeps a removed waitable registered until its queued events have run."""

from __future__ import annotations

import ctypes
import faulthandler
import typing
import weakref

from rclpy.impl.implementation_singleton import rclpy_implementation as _rclpy

if typing.TYPE_CHECKING:
    import rclpy.context
    import rclpy.executors
    import rclpy.node
    import rclpy.waitable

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


class _WaitSet(typing.Protocol):
    """rclpy's wait set binding."""

    @property
    def pointer(self) -> int: ...


class _WaitableSlot:
    """A waitable as the executor holds it: once retired it gets no new events and ignores the queued ones."""

    def __init__(self, waitable: rclpy.waitable.Waitable) -> None:
        self._waitable = waitable
        self._entities: list[tuple[str, int]] = []
        self.retired = False
        self.drained = False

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
    def _futures(self) -> typing.Sequence[object]:
        return () if self.retired else self._waitable._futures

    def __enter__(self) -> None:
        self._waitable.__enter__()

    def __exit__(self, t: object, v: object, tb: object) -> None:
        self._waitable.__exit__(t, v, tb)

    def get_num_entities(self) -> rclpy.waitable.NumberOfEntities:
        return self._waitable.get_num_entities()

    def add_to_wait_set(self, wait_set: _WaitSet) -> None:
        self._waitable.add_to_wait_set(wait_set)
        entities = _RclWaitSet.from_address(wait_set.pointer)
        self._entities = [(kind, getattr(entities, kind)[i]) for kind in _SET_CALLBACK for i in range(getattr(entities, f"size_of_{kind}"))]

    def is_ready(self, wait_set: _WaitSet) -> bool:
        return self.retired or self._waitable.is_ready(wait_set)

    def take_data(self) -> object:
        return None if self.retired else self._waitable.take_data()

    def execute(self, taken_data: object) -> typing.Coroutine[object, object, None]:
        return _ignore() if self.retired else self._waitable.execute(taken_data)


async def _ignore() -> None:
    pass


class _WaitablesNode:
    """Executor node slot that owns the waitables of every node."""

    subscriptions = timers = clients = services = guards = ()

    def __init__(self) -> None:
        self.nodes: dict[rclpy.node.Node, _NodeView] = {}
        self._slots: dict[rclpy.waitable.Waitable, _WaitableSlot] = {}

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
        return list(self._slots.values())

    def _drain(self, slot: _WaitableSlot) -> None:
        slot.drained = True
        self.executor.wake()

    def clear(self) -> None:
        self.nodes.clear()
        self._slots.clear()


class _NodeView:
    """A node as the executor sees it, without its waitables."""

    waitables = ()

    def __init__(self, node: rclpy.node.Node) -> None:
        self.node = node

    @property
    def executor(self) -> rclpy.executors.Executor | None:
        return self.node.executor

    @executor.setter
    def executor(self, executor: rclpy.executors.Executor) -> None:
        self.node.executor = executor

    def __getattr__(self, name: str) -> typing.Any:  # noqa: ANN401
        return getattr(self.node, name)


class DrainingEventsExecutor(_rclpy.EventsExecutor):
    """EventsExecutor that releases a removed waitable only after the events queued for it."""

    def __init__(self, context: rclpy.context.Context) -> None:
        super().__init__(context)
        faulthandler.enable()
        self._waitables = _WaitablesNode()
        super().add_node(self._waitables)
        context.on_shutdown(self.wake)

    def add_node(self, node: rclpy.node.Node) -> bool:
        if node in self._waitables.nodes:
            return False
        view = self._waitables.nodes[node] = _NodeView(node)
        return super().add_node(view)

    def remove_node(self, node: rclpy.node.Node) -> None:
        view = self._waitables.nodes.pop(node, None)
        if view is not None:
            super().remove_node(view)

    def get_nodes(self) -> list[object]:
        return [node.node if isinstance(node, _NodeView) else node for node in super().get_nodes()]

    def shutdown(self, timeout_sec: float | None = None) -> bool:
        stopped = super().shutdown(timeout_sec)
        if stopped:
            self._waitables.clear()
        return stopped
