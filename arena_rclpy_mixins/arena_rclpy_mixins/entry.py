"""Console entry of ROS node programs that leaves quietly on a SIGINT before the node took over signals."""

import atexit
import contextlib
import ctypes
import importlib
import os
import signal
import sys
import threading
import time
import types
import typing

_LATE_SIGNAL_S = 0.1


def exit_now(code: int = 0) -> typing.NoReturn:
    """Leave the process after its nodes shut down: wait for the threads, run the atexit handlers, flush the streams and skip the native finalization."""
    with contextlib.suppress(KeyboardInterrupt):
        threading._shutdown()  # pyright: ignore[reportAttributeAccessIssue]
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    atexit._run_exitfuncs()
    sys.stdout.flush()
    sys.stderr.flush()
    ctypes.CDLL(None).fflush(None)
    os._exit(code)


def run(module: str) -> typing.NoReturn:
    """Import `module`, run its `main()` and exit with the code it returns, 0 once a SIGINT ended the import or `main()`, whatever exception it surfaced as."""
    interrupted = False
    code: int | None = None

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
            code = importlib.import_module(module).main()
        except Exception:
            if not was_interrupted():
                raise
    except KeyboardInterrupt:
        pass
    exit_now(code or 0)
