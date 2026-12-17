"""Node classes the child process of test_node_host runs."""

from __future__ import annotations

from rclpy.node import Node
from std_msgs.msg import String


class Exits(Node):
    def __init__(self) -> None:
        super().__init__("exits")
        raise SystemExit(1)


class Relay(Node):
    """Sends every message on."""

    def __init__(self) -> None:
        super().__init__("relay")
        self._pub = self.create_publisher(String, "relay_out", 10)
        self.create_subscription(String, "relay_in", self._on_message, 10)

    def _on_message(self, msg: String) -> None:
        self._pub.publish(String(data=msg.data))


class EveryOther(Relay):
    """Relay that raises on every second message."""

    def _on_message(self, msg: String) -> None:
        if int(msg.data) % 2:
            raise ValueError(msg.data)
        super()._on_message(msg)
