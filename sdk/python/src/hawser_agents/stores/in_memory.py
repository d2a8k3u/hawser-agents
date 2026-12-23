from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass

from hawser_agents.errors import RunNotDeletable
from hawser_agents.stores.contract import (
    INITIAL_EPOCH,
    SCHEMA_VERSION,
    Journal,
    MigrationReport,
    Parent,
    PurgeBatch,
    PurgeCursor,
    RunQuery,
    RunSummary,
    cap_reached,
    checked_tenant_run_cap,
    conflict,
    host_now_ms,
    migration_report,
    purge_batch,
    require_appended_seq,
    require_entries,
    require_whole_parent,
    run_summary,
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


def _matches(run: _Run, query: RunQuery) -> bool:
    if query.root_only and run.parent is not None:
        return False
    if query.state == "open":
        return not run.closed
    if query.state == "closed":
        return run.closed
    return True


def _closed_before(run: _Run, cutoff_ms: int) -> bool:
    return run.closed_at_ms is not None and run.closed_at_ms < cutoff_ms


def _summary(run_id: str, run: _Run) -> RunSummary:
    parent_run_id = None if run.parent is None else run.parent.run_id
    return run_summary(
        run_id, run.closed, parent_run_id, run.created_at_ms, run.closed_at_ms
    )


class InMemoryStore:
    def __init__(self, *, tenant_run_cap: int | None = None) -> None:
        self._tenant_run_cap = checked_tenant_run_cap(tenant_run_cap)
        self._runs: dict[str, dict[str, _Run]] = defaultdict(dict)
        self._children: dict[tuple[str, str], list[str]] = defaultdict(list)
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
        tenant_runs = self._runs[tenant]
        if run_id in tenant_runs:
            raise conflict("create", run_id)
        cap = self._tenant_run_cap
        if not closes:
            if cap is not None and self._open_runs[tenant] >= cap:
                raise cap_reached(tenant)
            self._open_runs[tenant] += 1
        created_at_ms = host_now_ms()
        tenant_runs[run_id] = _Run(
            list(entries),
            INITIAL_EPOCH,
            journal_version,
            parent,
            created_at_ms=created_at_ms,
            closed_at_ms=created_at_ms if closes else None,
        )
        if parent is not None:
            self._children[(tenant, parent.run_id)].append(run_id)
        return INITIAL_EPOCH

    async def list_runs(self, tenant: str, query: RunQuery) -> tuple[RunSummary, ...]:
        tenant_runs = self._runs.get(tenant, {})
        after = query.after or ""
        matching = sorted(
            run_id
            for run_id, run in tenant_runs.items()
            if run_id > after and _matches(run, query)
        )
        return tuple(
            _summary(run_id, tenant_runs[run_id])
            for run_id in matching[: query.limit + 1]
        )

    async def run_tree(self, tenant: str, run_id: str) -> tuple[str, ...] | None:
        tenant_runs = self._runs.get(tenant, {})
        if run_id not in tenant_runs:
            return None
        descendants = sorted(
            self._tree_members(tenant, run_id) - {run_id},
            key=lambda member: (tenant_runs[member].created_at_ms, member),
        )
        return (run_id, *descendants)

    async def delete_tree(self, tenant: str, run_id: str) -> bool:
        tenant_runs = self._runs.get(tenant, {})
        run = tenant_runs.get(run_id)
        if run is None:
            return False
        if run.parent is not None and run.parent.run_id in tenant_runs:
            raise RunNotDeletable(run_id, "child_run")
        members = self._tree_members(tenant, run_id)
        open_members = sorted(
            (tenant_runs[member].created_at_ms, member)
            for member in members
            if not tenant_runs[member].closed
        )
        if open_members:
            _, first_open_run_id = open_members[0]
            raise RunNotDeletable(first_open_run_id, "open_run")
        self._forget_tree(tenant, run_id, members)
        return True

    async def purge_closed(
        self,
        tenant: str,
        closed_before_ms: int,
        after: PurgeCursor | None,
        limit: int,
    ) -> PurgeBatch:
        tenant_runs = self._runs.get(tenant, {})
        closed_roots = sorted(
            PurgeCursor(closed_at_ms, run_id)
            for run_id, run in tenant_runs.items()
            if run.parent is None
            and (closed_at_ms := run.closed_at_ms) is not None
            and closed_at_ms < closed_before_ms
        )
        candidates = [
            closed_root
            for closed_root in closed_roots
            if after is None or closed_root > after
        ][:limit]
        deleted = 0
        for candidate in candidates:
            members = self._tree_members(tenant, candidate.run_id)
            if all(
                _closed_before(tenant_runs[member], closed_before_ms)
                for member in members
            ):
                self._forget_tree(tenant, candidate.run_id, members)
                deleted += 1
        return purge_batch(deleted, candidates, limit)

    def _tree_members(self, tenant: str, run_id: str) -> set[str]:
        reached = {run_id}
        frontier = [run_id]
        while frontier:
            parent_run_id = frontier.pop()
            for child_id in self._children.get((tenant, parent_run_id), ()):
                if child_id not in reached:
                    reached.add(child_id)
                    frontier.append(child_id)
        return reached

    def _forget_tree(self, tenant: str, root_run_id: str, members: set[str]) -> None:
        tenant_runs = self._runs[tenant]
        root_parent = tenant_runs[root_run_id].parent
        if root_parent is not None:
            self._children[(tenant, root_parent.run_id)].remove(root_run_id)
        for member in members:
            del tenant_runs[member]
            self._children.pop((tenant, member), None)

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        run = self._runs.get(tenant, {}).get(run_id)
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
        require_appended_seq(run_id, seq)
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
        run = self._runs.get(tenant, {}).get(run_id)
        if run is None or run.epoch != epoch or len(run.entries) != next_seq:
            raise conflict(operation, run_id)
        return run
