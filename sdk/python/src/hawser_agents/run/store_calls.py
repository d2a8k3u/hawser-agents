import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import TypeVar

from hawser_agents.errors import (
    RunConflict,
    RunNotFound,
    StoreMisconfigured,
    StoreUnavailable,
    TenantRunCap,
)
from hawser_agents.stores.contract import (
    Journal,
    Parent,
    PurgeBatch,
    PurgeCursor,
    RunCatalog,
    RunQuery,
    RunSummary,
    Store,
    run_action,
    unavailable,
)

Sleep = Callable[[float], Awaitable[None]]
Stored = TypeVar("Stored")
STORE_CALL_TIMEOUT_S = 5
STORE_RETRY_BACKOFFS_S = (0.5, 1.0)
OUTCOME_UNKNOWN = "outcome unknown, resume the run to continue it"
LIST_RUNS_ACTION = "list of runs"
PURGE_ACTION = "purge of closed runs"
CATALOG_STORES_REQUIRED = (
    "list_runs, delete_tree, purge_runs and tree_run_ids need InMemoryStore, "
    "SQLiteStore or PostgresStore"
)


def run_catalog(store: Store) -> RunCatalog:
    if not isinstance(store, RunCatalog):
        raise TypeError(CATALOG_STORES_REQUIRED)
    return store


def run_not_found(run_id: str) -> RunNotFound:
    return RunNotFound(f"run {run_id!r} is not in the store")


def holds_batch(
    journal: Journal | None, epoch: int, seq: int, batch: tuple[str, ...]
) -> bool:
    return (
        journal is not None
        and journal.epoch == epoch
        and journal.entries[seq : seq + len(batch)] == batch
    )


async def _within_store_timeout(call: Awaitable[Stored]) -> Stored:
    async with asyncio.timeout(STORE_CALL_TIMEOUT_S):
        return await call


class StoreCalls:
    def __init__(self, store: Store, sleep: Sleep, tenant: str) -> None:
        self._store = store
        self._sleep = sleep
        self._tenant = tenant

    @property
    def tenant(self) -> str:
        return self._tenant

    async def create(
        self,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        action = run_action("create", run_id)

        async def create_unless_exists(retrying: bool) -> int:
            try:
                return await _within_store_timeout(
                    self._store.create(
                        self._tenant, run_id, entries, journal_version, closes, parent
                    )
                )
            except (RunConflict, TenantRunCap) as refusal:
                if not retrying:
                    raise
                raise unavailable(action, OUTCOME_UNKNOWN) from refusal

        return await self._retried(action, create_unless_exists)

    async def load(self, run_id: str) -> Journal | None:
        return await self._call(
            run_action("load", run_id), lambda: self._store.load(self._tenant, run_id)
        )

    async def load_existing(self, run_id: str) -> Journal:
        journal = await self.load(run_id)
        if journal is None:
            raise run_not_found(run_id)
        return journal

    async def list_runs(self, query: RunQuery) -> tuple[RunSummary, ...]:
        catalog = run_catalog(self._store)
        return await self._call(
            LIST_RUNS_ACTION, lambda: catalog.list_runs(self._tenant, query)
        )

    async def run_tree(self, run_id: str) -> tuple[str, ...]:
        catalog = run_catalog(self._store)
        tree = await self._call(
            run_action("tree read", run_id),
            lambda: catalog.run_tree(self._tenant, run_id),
        )
        if tree is None:
            raise run_not_found(run_id)
        return tree

    async def delete_tree(self, run_id: str) -> None:
        catalog = run_catalog(self._store)

        async def delete_unless_gone(retrying: bool) -> None:
            deleted = await _within_store_timeout(
                catalog.delete_tree(self._tenant, run_id)
            )
            if not deleted and not retrying:
                raise run_not_found(run_id)

        await self._retried(run_action("tree delete", run_id), delete_unless_gone)

    async def purge_batch(
        self, closed_before_ms: int, after: PurgeCursor | None, limit: int
    ) -> PurgeBatch:
        catalog = run_catalog(self._store)
        try:
            return await _within_store_timeout(
                catalog.purge_closed(self._tenant, closed_before_ms, after, limit)
            )
        except TimeoutError as timed_out:
            raise unavailable(PURGE_ACTION, "timed out") from timed_out

    async def claim(self, run_id: str, epoch: int, length: int) -> int:
        action = run_action("claim", run_id)

        async def claim_unless_taken(retrying: bool) -> int:
            try:
                return await _within_store_timeout(
                    self._store.claim(self._tenant, run_id, epoch, length)
                )
            except RunConflict as refusal:
                if not retrying:
                    raise
                raise unavailable(action, OUTCOME_UNKNOWN) from refusal

        return await self._retried(action, claim_unless_taken)

    async def append(
        self, run_id: str, epoch: int, seq: int, entries: Sequence[str], closes: bool
    ) -> None:
        batch = tuple(entries)

        async def append_unless_committed(retrying: bool) -> None:
            try:
                await _within_store_timeout(
                    self._store.append(self._tenant, run_id, epoch, seq, batch, closes)
                )
            except RunConflict:
                if not retrying:
                    raise
                journal = await _within_store_timeout(
                    self._store.load(self._tenant, run_id)
                )
                if not holds_batch(journal, epoch, seq, batch):
                    raise

        await self._retried(run_action("append", run_id), append_unless_committed)

    async def _call(self, action: str, call: Callable[[], Awaitable[Stored]]) -> Stored:
        return await self._retried(
            action, lambda retrying: _within_store_timeout(call())
        )

    async def _retried(
        self, action: str, attempt: Callable[[bool], Awaitable[Stored]]
    ) -> Stored:
        retrying = False
        for backoff_s in STORE_RETRY_BACKOFFS_S:
            try:
                return await attempt(retrying)
            except StoreMisconfigured:
                raise
            except (StoreUnavailable, TimeoutError):
                retrying = True
            await self._sleep(backoff_s)
        try:
            return await attempt(retrying)
        except TimeoutError as timed_out:
            raise unavailable(action, "timed out") from timed_out
