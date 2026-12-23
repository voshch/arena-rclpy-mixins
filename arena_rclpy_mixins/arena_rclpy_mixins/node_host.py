"""Run several node classes in one process: `<module>:<Class>... --ros-args ...`, per-node arguments scoped by node name."""

from __future__ import annotations

import gc
import importlib
import sys
import traceback
from collections.abc import Sequence

import rclpy
import rclpy.logging
from rclpy.node import Node
from rclpy.utilities import remove_ros_args

from arena_rclpy_mixins.spin import exit_now, spin_nodes


def start_nodes(targets: Sequence[str]) -> list[Node]:
    """One node per `<module>:<Class>` target, a target that fails to start is logged and left out."""
    nodes: list[Node] = []
    for target in targets:
        try:
            module, _, name = target.partition(":")
            nodes.append(getattr(importlib.import_module(module), name)())
        except (Exception, SystemExit) as exc:
            rclpy.logging.get_logger("node_host").error(f"{target} did not start, running without it: {exc!r}\n{traceback.format_exc()}")
    gc.collect()
    return nodes


def main() -> None:
    rclpy.init()
    nodes = start_nodes(remove_ros_args(sys.argv)[1:])
    if not nodes:
        rclpy.try_shutdown()
        raise SystemExit(1)
    spin_nodes(nodes)
    exit_now()
