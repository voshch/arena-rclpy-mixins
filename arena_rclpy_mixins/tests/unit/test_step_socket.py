from __future__ import annotations

import os
import socket
import struct
import threading
import time

from arena_rclpy_mixins.step_socket import StepSocket

REQUEST = struct.Struct("<I")
REPLY = struct.Struct("<?d")


def ask(path: str, *steps: int) -> list[tuple[bool, float]]:
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as client:
        client.settimeout(10.0)
        client.connect(path)
        answers = []
        for n in steps:
            client.send(REQUEST.pack(n))
            answers.append(REPLY.unpack(client.recv(REPLY.size)))
        return answers


def test_step_socket_answers_every_request_and_a_failed_one_with_false(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    taken: list[int] = []
    errors: list[str] = []

    def step(n: int) -> float:
        if n == 7:
            raise ValueError("no world")
        taken.append(n)
        return 0.5 * sum(taken)

    server = StepSocket(path, step, errors.append)
    try:
        assert ask(path, 2, 7, 4) == [(True, 1.0), (False, 0.0), (True, 3.0)]
    finally:
        server.close()
    assert taken == [2, 4]
    assert len(errors) == 1 and "Step(7)" in errors[0]
    assert not os.path.exists(path)


def test_step_socket_replaces_a_stale_socket_file(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    stale = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    stale.bind(path)
    stale.close()
    server = StepSocket(path, float, print, takeover_s=0.0)
    try:
        assert ask(path, 3) == [(True, 3.0)]
    finally:
        server.close()


def test_a_new_server_waits_for_the_old_one_to_close(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    old = StepSocket(path, lambda n: 1.0, print)
    threading.Timer(0.3, old.close).start()
    errors: list[str] = []
    start = time.monotonic()
    new = StepSocket(path, lambda n: 2.0, errors.append)
    try:
        assert time.monotonic() - start >= 0.3
        assert ask(path, 0) == [(True, 2.0)]
    finally:
        new.close()
    assert errors == []


def test_a_new_server_takes_the_path_over_from_one_that_keeps_answering(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    old = StepSocket(path, lambda n: 1.0, print)
    errors: list[str] = []
    try:
        new = StepSocket(path, lambda n: 2.0, errors.append, takeover_s=0.2)
        try:
            assert ask(path, 0) == [(True, 2.0)]
            assert len(errors) == 1 and "taking the path over" in errors[0]
        finally:
            new.close()
    finally:
        old.close()


def test_closing_an_old_server_keeps_the_socket_of_its_successor(tmp_path) -> None:
    path = str(tmp_path / "step.sock")
    old = StepSocket(path, lambda n: 1.0, print)
    new = StepSocket(path, lambda n: 2.0, print, takeover_s=0.0)
    try:
        old.close()
        assert ask(path, 0) == [(True, 2.0)]
    finally:
        new.close()
    assert not os.path.exists(path)
