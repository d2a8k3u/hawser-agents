import asyncio
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager


class ServerQueue:
    def __init__(self, max_in_flight: int) -> None:
        self._max_in_flight = max_in_flight
        self._in_flight = 0
        self._waiting: dict[str, deque[asyncio.Future[None]]] = {}

    @asynccontextmanager
    async def slot(self, tenant: str) -> AsyncIterator[None]:
        await self._admitted(tenant)
        try:
            yield
        finally:
            self._release()

    async def _admitted(self, tenant: str) -> None:
        if self._in_flight < self._max_in_flight and not self._waiting:
            self._in_flight += 1
            return
        admission: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiting.setdefault(tenant, deque()).append(admission)
        try:
            await admission
        except asyncio.CancelledError:
            if not admission.cancelled():
                self._release()
            raise

    def _release(self) -> None:
        self._in_flight -= 1
        while self._waiting and self._in_flight < self._max_in_flight:
            admission = self._next_in_rotation()
            if not admission.cancelled():
                self._in_flight += 1
                admission.set_result(None)

    def _next_in_rotation(self) -> asyncio.Future[None]:
        tenant = next(iter(self._waiting))
        calls = self._waiting.pop(tenant)
        admission = calls.popleft()
        if calls:
            self._waiting[tenant] = calls
        return admission
