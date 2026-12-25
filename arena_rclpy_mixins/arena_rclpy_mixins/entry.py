"""Console entry of ROS node programs that leaves quietly on a SIGINT before the node took over signals."""

import importlib
import signal
import time
import types

_LATE_SIGNAL_S = 0.1


def run(module: str) -> object:
    """Import `module` and return its `main()`, or None once a SIGINT ended the import or `main()`, whatever exception it surfaced as."""
    interrupted = False

    def on_sigint(signum: int, frame: types.FrameType | None) -> None:
        nonlocal interrupted
        interrupted = True
        signal.default_int_handler(signum, frame)

    def was_interrupted() -> bool:
        """Whether a SIGINT arrived, one Python handles only after rclpy shut down on it surfaces as KeyboardInterrupt from the wait."""
        time.sleep(_LATE_SIGNAL_S)
        return interrupted

    if signal.getsignal(signal.SIGINT) is signal.default_int_handler:
        signal.signal(signal.SIGINT, on_sigint)
    try:
        try:
            return importlib.import_module(module).main()
        except Exception:
            if not was_interrupted():
                raise
    except KeyboardInterrupt:
        pass
    return None
