import socket
import threading
from collections.abc import Iterator
from contextlib import contextmanager

import pytest

LOOPBACK_HOST = "127.0.0.1"
PROXY_VARIABLES = ("http_proxy", "https_proxy", "all_proxy", "no_proxy")
ACCEPT_POLL_S = 0.01
LISTEN_BACKLOG = 16


class SilentListener:
    def __init__(self) -> None:
        self._socket = socket.create_server((LOOPBACK_HOST, 0), backlog=LISTEN_BACKLOG)
        self._socket.settimeout(ACCEPT_POLL_S)
        self._accepted: list[socket.socket] = []
        self._stopping = threading.Event()
        self._thread = threading.Thread(target=self._accept_until_stopped, daemon=True)
        self.address = f"{LOOPBACK_HOST}:{self._socket.getsockname()[1]}"

    @property
    def connections(self) -> int:
        return len(self._accepted)

    def start(self) -> None:
        self._thread.start()

    def close(self) -> None:
        self._stopping.set()
        self._thread.join()
        self._accept_pending()
        for connection in self._accepted:
            connection.close()
        self._socket.close()

    def _accept_until_stopped(self) -> None:
        while not self._stopping.is_set():
            try:
                connection, _ = self._socket.accept()
            except TimeoutError:
                continue
            self._accepted.append(connection)

    def _accept_pending(self) -> None:
        self._socket.setblocking(False)
        while True:
            try:
                connection, _ = self._socket.accept()
            except BlockingIOError:
                return
            self._accepted.append(connection)


def clear_proxy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in PROXY_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
        monkeypatch.delenv(variable.upper(), raising=False)


@contextmanager
def loopback_proxy() -> Iterator[SilentListener]:
    listener = SilentListener()
    listener.start()
    try:
        yield listener
    finally:
        listener.close()
