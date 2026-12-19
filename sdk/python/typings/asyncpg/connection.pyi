from typing import Any

from .transaction import Transaction

class Connection:
    def transaction(
        self,
        *,
        isolation: str | None = None,
        readonly: bool = False,
        deferrable: bool = False,
    ) -> Transaction: ...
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
    async def close(self, *, timeout: float | None = None) -> None: ...

async def connect(dsn: str | None = None) -> Connection: ...
