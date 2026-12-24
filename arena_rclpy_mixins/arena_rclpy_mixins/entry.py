"""Console entry of ROS node programs that leaves quietly on a SIGINT before the node took over signals."""

import contextlib
import importlib


def run(module: str) -> object:
    """Import `module` and return its `main()`, or None once a KeyboardInterrupt escapes the import or `main()`."""
    with contextlib.suppress(KeyboardInterrupt):
        return importlib.import_module(module).main()
    return None
