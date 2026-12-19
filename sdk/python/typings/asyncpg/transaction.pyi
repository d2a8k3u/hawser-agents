from types import TracebackType

class Transaction:
    async def __aenter__(self) -> None: ...
    async def __aexit__(
        self,
        extype: type[BaseException] | None,
        ex: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...
