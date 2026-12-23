"""Stop budgets in seconds of the nodes `async_main` runs, nested so that each stage ends before the one around it gives up."""

TEARDOWN_TIMEOUT_S = 5.0
LAUNCH_SIGTERM_S = 2.0
LAUNCH_SIGKILL_S = 1.0
MARGIN_S = 1.0
LAUNCH_STOP_S = LAUNCH_SIGTERM_S + LAUNCH_SIGKILL_S + MARGIN_S
CANCEL_S = 2.0
CHILD_TERM_WAIT_S = 2.0
CHILD_JOIN_S = 1.0


def stop_budget_s(teardown_timeout_s: float = TEARDOWN_TIMEOUT_S) -> float:
    """Longest a node with this teardown timeout takes from its first signal to its exit."""
    return teardown_timeout_s + LAUNCH_STOP_S + CANCEL_S


def child_grace_s(child_teardown_timeout_s: float = TEARDOWN_TIMEOUT_S) -> float:
    """How long a parent waits for a child process running such a node to exit before it sends SIGTERM."""
    return stop_budget_s(child_teardown_timeout_s) + MARGIN_S


def parent_teardown_timeout_s(child_teardown_timeout_s: float = TEARDOWN_TIMEOUT_S) -> float:
    """Teardown timeout of a node that stops such children: their grace, the SIGTERM wait and the output join."""
    return child_grace_s(child_teardown_timeout_s) + CHILD_TERM_WAIT_S + CHILD_JOIN_S + MARGIN_S


def launch_sigterm_timeout(teardown_timeout_s: float = TEARDOWN_TIMEOUT_S) -> str:
    """`sigterm_timeout` of the launch action that runs such a node, past its whole stop budget."""
    return str(stop_budget_s(teardown_timeout_s) + MARGIN_S)
