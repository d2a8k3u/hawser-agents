from collections.abc import Awaitable, Callable, Generator
from types import TracebackType
from typing import Any

from .connection import Connection

class PoolAcquireContext:
    async def __aenter__(self) -> Connection: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> None: ...

class Pool:
    def __await__(self) -> Generator[Any, None, Pool]: ...
    def acquire(self, *, timeout: float | None = None) -> PoolAcquireContext: ...
    async def execute(
        self, query: str, *args: Any, timeout: float | None = None
    ) -> str: ...
    async def fetch(
        self, query: str, *args: Any, timeout: float | None = None
    ) -> list[Any]: ...
    async def fetchrow(
        self, query: str, *args: Any, timeout: float | None = None
    ) -> Any: ...
    async def fetchval(
        self, query: str, *args: Any, column: int = 0, timeout: float | None = None
    ) -> Any: ...
    async def close(self) -> None: ...

def create_pool(
    dsn: str | None = None,
    *,
    min_size: int = 10,
    max_size: int = 10,
    setup: Callable[[Connection], Awaitable[None]] | None = None,
    server_settings: dict[str, str] | None = None,
) -> Pool: ...
