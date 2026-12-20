from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass

from hawser_agents.stores.contract import (
    INITIAL_EPOCH,
    SCHEMA_VERSION,
    Journal,
    MigrationReport,
    Parent,
    cap_reached,
    checked_tenant_run_cap,
    conflict,
    host_now_ms,
    migration_report,
    require_entries,
    require_whole_parent,
)


@dataclass
class _Run:
    entries: list[str]
    epoch: int
    journal_version: int
    parent: Parent | None
    created_at_ms: int
    closed_at_ms: int | None

    @property
    def closed(self) -> bool:
        return self.closed_at_ms is not None


class InMemoryStore:
    def __init__(self, *, tenant_run_cap: int | None = None) -> None:
        self._tenant_run_cap = checked_tenant_run_cap(tenant_run_cap)
        self._runs: dict[tuple[str, str], _Run] = {}
        self._open_runs: Counter[str] = Counter()

    async def migrate(self, *, dry_run: bool = False) -> MigrationReport:
        return migration_report(SCHEMA_VERSION, (), dry_run)

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        require_entries("create", run_id, entries)
        require_whole_parent(run_id, parent)
        if (tenant, run_id) in self._runs:
            raise conflict("create", run_id)
        cap = self._tenant_run_cap
        if not closes:
            if cap is not None and self._open_runs[tenant] >= cap:
                raise cap_reached(tenant)
            self._open_runs[tenant] += 1
        created_at_ms = host_now_ms()
        self._runs[(tenant, run_id)] = _Run(
            list(entries),
            INITIAL_EPOCH,
            journal_version,
            parent,
            created_at_ms=created_at_ms,
            closed_at_ms=created_at_ms if closes else None,
        )
        return INITIAL_EPOCH

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        run = self._runs.get((tenant, run_id))
        if run is None:
            return None
        return Journal(
            tuple(run.entries), run.epoch, run.journal_version, run.closed, run.parent
        )

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        run = self._run_at("claim", tenant, run_id, epoch, length)
        run.epoch += 1
        return run.epoch

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        require_entries("append", run_id, entries)
        run = self._run_at("append", tenant, run_id, epoch, seq)
        if run.closed:
            raise conflict("append", run_id)
        run.entries.extend(entries)
        if closes:
            run.closed_at_ms = host_now_ms()
            self._open_runs[tenant] -= 1

    def _run_at(
        self, operation: str, tenant: str, run_id: str, epoch: int, next_seq: int
    ) -> _Run:
        run = self._runs.get((tenant, run_id))
        if run is None or run.epoch != epoch or len(run.entries) != next_seq:
            raise conflict(operation, run_id)
        return run
