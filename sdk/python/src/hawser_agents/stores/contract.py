import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, Protocol, get_args, runtime_checkable

from hawser_agents.errors import (
    JournalError,
    RunConflict,
    StoreMisconfigured,
    StoreSchemaNewer,
    StoreSchemaOutdated,
    StoreUnavailable,
    TenantRunCap,
)

DEFAULT_TENANT = "default"
INITIAL_EPOCH = 1
FIRST_APPENDED_SEQ = 1
SCHEMA_VERSION = 2
UPGRADABLE_SCHEMA_VERSION = 1
EMPTY_STORE_VERSION = 0
NS_PER_MS = 1_000_000
MAX_TENANT_RUN_CAP = 2**31 - 1
MAX_PARENT_EFFECT = 2**63 - 1
PARENT_CONSTRAINT = "hawser_agents_runs_parent"
WHOLE_PARENT_LINK = "(parent_run_id IS NULL) = (parent_effect IS NULL)"
CREATE_SCHEMA_STEPS = (f"create schema version {SCHEMA_VERSION}",)
UPGRADE_SCHEMA_STEPS = (
    (
        f"upgrade schema version {UPGRADABLE_SCHEMA_VERSION} to {SCHEMA_VERSION}: "
        "add run times and run indexes"
    ),
)
RUNS_TABLE = "hawser_agents_runs"
OPEN_RUNS_INDEX = f"{RUNS_TABLE}_open"
CHILD_RUNS_INDEX = f"{RUNS_TABLE}_children"
CLOSED_ROOTS_INDEX = f"{RUNS_TABLE}_closed_roots"
ROOT_RUN = "parent_run_id IS NULL"
CHILD_RUN = "parent_run_id IS NOT NULL"
CLOSED_ROOT_RUN = f"{ROOT_RUN} AND closed_at IS NOT NULL"
DEFAULT_RUN_PAGE = 100
MAX_RUN_PAGE = 1000
DEFAULT_PURGE_BATCH = 50
MAX_PURGE_BATCH = 1000
EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)
ONE_MS = timedelta(milliseconds=1)

RunState = Literal["open", "closed", "all"]
RUN_STATES: frozenset[str] = frozenset(get_args(RunState))
RunShape = tuple[RunState, bool]


def create_runs_indexes(open_run: str) -> tuple[str, ...]:
    return (
        (
            f"CREATE INDEX {OPEN_RUNS_INDEX} ON {RUNS_TABLE} (tenant, run_id) "
            f"WHERE {open_run}"
        ),
        (
            f"CREATE INDEX {CHILD_RUNS_INDEX} ON {RUNS_TABLE} (tenant, parent_run_id) "
            f"WHERE {CHILD_RUN}"
        ),
        (
            f"CREATE INDEX {RUNS_TABLE}_roots ON {RUNS_TABLE} (tenant, run_id) "
            f"WHERE {ROOT_RUN}"
        ),
        (
            f"CREATE INDEX {CLOSED_ROOTS_INDEX} ON {RUNS_TABLE} "
            "(tenant, closed_at, run_id) "
            f"WHERE {CLOSED_ROOT_RUN}"
        ),
    )


def run_list_filters(open_run: str, closed_run: str) -> dict[RunShape, str]:
    state_terms: dict[RunState, str] = {
        "open": f" AND {open_run}",
        "closed": f" AND {closed_run}",
        "all": "",
    }
    return {
        (state, root_only): state_term + (f" AND {ROOT_RUN}" if root_only else "")
        for state, state_term in state_terms.items()
        for root_only in (True, False)
    }


def run_closure(tenant_param: str, join_child_rows: str) -> str:
    return f"""
    run_tree (tenant, root_run_id, run_id) AS (
        SELECT tenant, run_id, run_id FROM {RUNS_TABLE}
        WHERE tenant = {tenant_param} AND run_id IN (SELECT run_id FROM start_runs)
        UNION
        SELECT c.tenant, t.root_run_id, c.run_id FROM run_tree t
        {join_child_rows} ON c.tenant = t.tenant AND c.parent_run_id = t.run_id
            AND c.{CHILD_RUN}
    )"""


def closed_root_candidates(
    tenant_param: str, cutoff: str, after: str | None, limit_param: str
) -> str:
    after_term = "" if after is None else f" AND (closed_at, run_id) > {after}"
    return f"""
        SELECT run_id, closed_at FROM {RUNS_TABLE}
        WHERE tenant = {tenant_param} AND {CLOSED_ROOT_RUN}
            AND closed_at < {cutoff}{after_term}
        ORDER BY closed_at, run_id LIMIT {limit_param}"""


@dataclass(frozen=True)
class RunQuery:
    state: RunState
    root_only: bool
    after: str | None
    limit: int


@dataclass(frozen=True)
class RunSummary:
    run_id: str
    closed: bool
    parent_run_id: str | None
    created_at: datetime
    closed_at: datetime | None


@dataclass(frozen=True)
class RunPage:
    runs: tuple[RunSummary, ...]
    next_after: str | None


def utc_from_ms(ms: int) -> datetime:
    return EPOCH_UTC + timedelta(milliseconds=ms)


def run_summary(
    run_id: str,
    closed: bool,
    parent_run_id: str | None,
    created_at_ms: int,
    closed_at_ms: int | None,
) -> RunSummary:
    return RunSummary(
        run_id=run_id,
        closed=closed,
        parent_run_id=parent_run_id,
        created_at=utc_from_ms(created_at_ms),
        closed_at=None if closed_at_ms is None else utc_from_ms(closed_at_ms),
    )


def is_whole_number(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def run_query(
    state: RunState, root_only: bool, after: str | None, limit: int
) -> RunQuery:
    if state not in RUN_STATES:
        raise ValueError(f"state must be one of {sorted(RUN_STATES)}, got {state!r}")
    if not is_whole_number(limit) or not 1 <= limit <= MAX_RUN_PAGE:
        raise ValueError(
            f"limit must be a whole number from 1 to {MAX_RUN_PAGE}, got {limit!r}"
        )
    if after == "":
        raise ValueError("after must be None or a run id, got an empty string")
    return RunQuery(state, root_only, after, limit)


def run_page(rows: Sequence[RunSummary], limit: int) -> RunPage:
    if len(rows) <= limit:
        return RunPage(tuple(rows), None)
    kept = tuple(rows[:limit])
    return RunPage(kept, kept[-1].run_id)


@dataclass(frozen=True, order=True)
class PurgeCursor:
    closed_at_ms: int
    run_id: str


@dataclass(frozen=True)
class PurgeBatch:
    deleted: int
    next_after: PurgeCursor | None


def purge_cutoff_ms(closed_before: datetime) -> int:
    if closed_before.utcoffset() is None:
        raise ValueError(
            f"closed_before must be a timezone-aware datetime, got {closed_before!r}"
        )
    return -((EPOCH_UTC - closed_before) // ONE_MS)


def checked_purge_batch(batch_size: int) -> int:
    if not is_whole_number(batch_size) or not 1 <= batch_size <= MAX_PURGE_BATCH:
        raise ValueError(
            f"batch_size must be a whole number from 1 to {MAX_PURGE_BATCH}, "
            f"got {batch_size!r}"
        )
    return batch_size


def purge_params(
    tenant: str, closed_before_ms: int, after: PurgeCursor | None, limit: int
) -> tuple[object, ...]:
    first_batch = (tenant, closed_before_ms, limit)
    if after is None:
        return first_batch
    return (*first_batch, after.closed_at_ms, after.run_id)


def purge_batch(
    deleted: int, candidates: Sequence[PurgeCursor], limit: int
) -> PurgeBatch:
    next_after = candidates[-1] if len(candidates) == limit else None
    return PurgeBatch(deleted, next_after)


@runtime_checkable
class RunCatalog(Protocol):
    async def list_runs(
        self, tenant: str, query: RunQuery
    ) -> tuple[RunSummary, ...]: ...

    async def run_tree(self, tenant: str, run_id: str) -> tuple[str, ...] | None: ...

    async def delete_tree(self, tenant: str, run_id: str) -> bool: ...

    async def purge_closed(
        self,
        tenant: str,
        closed_before_ms: int,
        after: PurgeCursor | None,
        limit: int,
    ) -> PurgeBatch: ...


@dataclass(frozen=True)
class MigrationReport:
    found: int
    target: int
    steps: tuple[str, ...]
    applied: bool


@dataclass(frozen=True)
class Parent:
    run_id: str
    effect: int


@dataclass(frozen=True)
class Journal:
    entries: tuple[str, ...]
    epoch: int
    journal_version: int
    closed: bool
    parent: Parent | None


class Store(Protocol):
    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int: ...

    async def load(self, tenant: str, run_id: str) -> Journal | None: ...

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int: ...

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None: ...


def run_action(operation: str, run_id: str) -> str:
    return f"{operation} of run {run_id!r}"


def require_entries(operation: str, run_id: str, entries: Sequence[str]) -> None:
    if not entries:
        raise ValueError(f"{run_action(operation, run_id)} needs at least one entry")


def require_appended_seq(run_id: str, first_seq: int) -> None:
    if first_seq < FIRST_APPENDED_SEQ:
        raise ValueError(
            f"an append to run {run_id!r} starts at entry {FIRST_APPENDED_SEQ} "
            f"or later, got entry {first_seq}"
        )


def conflict(operation: str, run_id: str) -> RunConflict:
    return RunConflict(f"{run_action(operation, run_id)} lost to another writer")


def unavailable(action: str, cause: str) -> StoreUnavailable:
    return StoreUnavailable(f"{action} failed, store unavailable: {cause}")


def misconfigured(action: str, cause: str) -> StoreMisconfigured:
    return StoreMisconfigured(f"{action} failed, store misconfigured: {cause}")


def cap_reached(tenant: str) -> TenantRunCap:
    return TenantRunCap(f"tenant {tenant!r} is at its cap of open runs")


def checked_tenant_run_cap(tenant_run_cap: int | None) -> int | None:
    if tenant_run_cap is None:
        return None
    if not is_whole_number(tenant_run_cap) or not (
        1 <= tenant_run_cap <= MAX_TENANT_RUN_CAP
    ):
        raise ValueError(
            f"tenant_run_cap must be None or a whole number from 1 to "
            f"{MAX_TENANT_RUN_CAP}, got {tenant_run_cap!r}"
        )
    return tenant_run_cap


def require_schema_version(found: int, migrate_command: str) -> None:
    if found < SCHEMA_VERSION:
        raise StoreSchemaOutdated(found, SCHEMA_VERSION, migrate_command)
    if found > SCHEMA_VERSION:
        raise StoreSchemaNewer(found, SCHEMA_VERSION)


def require_whole_parent(run_id: str, parent: Parent | None) -> None:
    if parent is None:
        return
    effect = parent.effect
    if (
        not parent.run_id
        or not is_whole_number(effect)
        or not 0 <= effect <= MAX_PARENT_EFFECT
    ):
        raise ValueError(
            f"{run_action('create', run_id)} needs a parent with a run id and an "
            f"effect from 0 to {MAX_PARENT_EFFECT}, got {parent!r}"
        )


def parent_columns(parent: Parent | None) -> tuple[str | None, int | None]:
    if parent is None:
        return None, None
    return parent.run_id, parent.effect


def parent_from_columns(
    run_id: str, parent_run_id: object, parent_effect: int | None
) -> Parent | None:
    if parent_run_id is None and parent_effect is None:
        return None
    if parent_run_id is None or parent_effect is None:
        raise JournalError(f"run {run_id!r} has half a parent link")
    if not isinstance(parent_run_id, str):
        raise JournalError(f"run {run_id!r} has a parent run id that is not text")
    return Parent(parent_run_id, parent_effect)


def migration_steps(found: int | None) -> tuple[str, ...]:
    if found is None:
        return CREATE_SCHEMA_STEPS
    if found > SCHEMA_VERSION:
        raise StoreSchemaNewer(found, SCHEMA_VERSION)
    if found == UPGRADABLE_SCHEMA_VERSION:
        return UPGRADE_SCHEMA_STEPS
    if found < SCHEMA_VERSION:
        raise ValueError(
            f"store schema version {found} is not a version hawser-agents ever wrote"
        )
    return ()


def host_now_ms() -> int:
    return time.time_ns() // NS_PER_MS


def migration_report(
    found: int | None, steps: tuple[str, ...], dry_run: bool
) -> MigrationReport:
    return MigrationReport(
        found=EMPTY_STORE_VERSION if found is None else found,
        target=SCHEMA_VERSION,
        steps=steps,
        applied=bool(steps) and not dry_run,
    )


def entries_from_rows(
    run_id: str, next_seq: int, rows: Iterable[tuple[int, object]]
) -> tuple[str, ...]:
    entries: list[str] = []
    for expected_seq, (seq, entry) in enumerate(rows):
        if seq != expected_seq:
            raise JournalError(
                f"journal of run {run_id!r} has seq {seq} where seq {expected_seq} belongs"
            )
        if not isinstance(entry, str):
            raise JournalError(
                f"journal of run {run_id!r} has an entry at seq {seq} that is not text"
            )
        entries.append(entry)
    if len(entries) != next_seq:
        raise JournalError(
            f"journal of run {run_id!r} has {len(entries)} entries but next_seq {next_seq}"
        )
    return tuple(entries)
