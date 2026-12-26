import asyncio
import re
import shutil
import sqlite3
import time
import uuid
from collections.abc import Sequence
from contextlib import closing
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import cast

import asyncpg
import pytest
from store_harness import (
    JOURNAL_VERSION,
    NEXT_ENTRY,
    V1_SQLITE_STORE,
    DurableBackend,
    OpenStores,
    as_catalog,
    create_run,
    open_counted_catalog,
    open_postgres_pool,
    open_sqlite_stores,
)

from hawser_agents.errors import RunNotDeletable, TenantRunCap
from hawser_agents.stores import PostgresStore, SQLiteStore, Store
from hawser_agents.stores import postgres as postgres_store
from hawser_agents.stores import sqlite as sqlite_store
from hawser_agents.stores.contract import (
    DEFAULT_PURGE_BATCH,
    MAX_PURGE_BATCH,
    MAX_RUN_PAGE,
    PurgeBatch,
    PurgeCursor,
    RunCatalog,
    RunPage,
    RunQuery,
    RunState,
    RunSummary,
    checked_purge_batch,
    purge_cutoff_ms,
    run_page,
    run_query,
    run_summary,
)

TENANT = "tenant-a"
OTHER_TENANT = "tenant-b"
GHOST_PARENT = "ghost-parent"
PAGE_LIMIT = 100
PAGED_ROOT_COUNT = 250
CREATION_GAP_S = 0.002
US_PER_MS = 1_000
SHAPES: tuple[tuple[RunState, bool], ...] = (
    ("all", True),
    ("all", False),
    ("open", True),
    ("open", False),
    ("closed", True),
    ("closed", False),
)
POSTGRES_PKEY = "hawser_agents_runs_pkey"
SQLITE_PKEY = "sqlite_autoindex_hawser_agents_runs_1"
EXPECTED_PLAN_INDEX: dict[tuple[RunState, bool], str] = {
    ("all", True): "hawser_agents_runs_roots",
    ("all", False): "",
    ("open", True): "hawser_agents_runs_open",
    ("open", False): "hawser_agents_runs_open",
    ("closed", True): "hawser_agents_runs_roots",
    ("closed", False): "",
}
SAME_CREATED_AT = (
    "UPDATE hawser_agents_runs SET created_at = "
    "(SELECT created_at FROM hawser_agents_runs "
    f"WHERE tenant = '{TENANT}' AND run_id = 'child-a') "
    f"WHERE tenant = '{TENANT}' AND run_id = 'child-b'"
)
POSTGRES_PLAN_SETTINGS = (
    "SET LOCAL enable_seqscan = off",
    "SET LOCAL enable_sort = off",
)
LIST_PARAMS = (TENANT, "", PAGE_LIMIT + 1)
ANALYZE_RUNS = "ANALYZE hawser_agents_runs"
FINISHED_ROOT_COUNT = 20
UNBOUNDED_PLAN_STEPS = ("Seq Scan", "Sort", "SCAN ", "USE TEMP B-TREE")
FAR_CUTOFF_MS = purge_cutoff_ms(datetime(9999, 1, 1, tzinfo=UTC))
PURGE_PARAMS: dict[bool, tuple[object, ...]] = {
    False: (TENANT, FAR_CUTOFF_MS, PAGE_LIMIT),
    True: (TENANT, FAR_CUTOFF_MS, PAGE_LIMIT, 0, ""),
}
CLOSED_ROOTS_INDEX = "hawser_agents_runs_closed_roots"
MAX_PURGE_CALLS = 20
SAME_ROOT_CLOSED_AT = (
    "UPDATE hawser_agents_runs SET closed_at = "
    "(SELECT closed_at FROM hawser_agents_runs "
    f"WHERE tenant = '{TENANT}' AND run_id = 'skip-a') "
    f"WHERE tenant = '{TENANT}' AND parent_run_id IS NULL"
)
COUNT_JOURNAL_ROWS = (
    "SELECT (SELECT count(*) FROM hawser_agents_runs) "
    "+ (SELECT count(*) FROM hawser_agents_entries)"
)
SQLITE_CHECKPOINT_AFTER_COMMIT = [
    "PRAGMA busy_timeout = 1000",
    "PRAGMA wal_checkpoint(TRUNCATE)",
    "PRAGMA busy_timeout = 5000",
]
TRANSACTION_CONTROL = (
    "BEGIN",
    "COMMIT",
    "PRAGMA",
    postgres_store.FORCE_DURABLE_COMMIT,
)
DELETE_STATEMENT_BUDGET = 4
PURGE_STATEMENT_BUDGET = 3
MARKER = "erase-me-7f3a9c"
MARKED_ENTRY = '{"note":"' + MARKER * 400 + '"}'
BLOCKED_DELETE_BOUND_S = 3.0
V1_MARKED_ROOT = "v1-marked"
V1_KEPT_ROOT = "v1-kept"
V1_KEPT_ENTRY_COUNT = 4
V1_MARKED_ENTRY = '{"note":"' + MARKER + '"}'
V1_INSERT_RUN = (
    "INSERT INTO hawser_agents_runs (tenant, run_id, next_seq, epoch, "
    "journal_version, closed) VALUES (?, ?, ?, 1, ?, 1)"
)
V1_INSERT_ENTRY = "INSERT INTO hawser_agents_entries VALUES (?, ?, ?, ?)"
V1_DELETE_ENTRY = (
    "DELETE FROM hawser_agents_entries WHERE tenant = ? AND run_id = ? AND seq = ?"
)
RACED_TREES = 50
RACED_BATCH = 10
LOCK_WAIT_POLL_S = 0.005
LOCK_WAIT_DEADLINE_S = 3.0
SKIP_LOCKED_WAIT_S = 2.0
ERASER_DELETER_OBSERVER_POOL_SIZE = 3
COUNT_LOCK_WAITS = (
    "SELECT count(*) FROM pg_stat_activity "
    "WHERE datname = current_database() AND wait_event_type = 'Lock'"
)
ERASE_TENANT_ENTRIES = "DELETE FROM hawser_agents_entries WHERE tenant = $1"
ERASE_TENANT_RUNS = "DELETE FROM hawser_agents_runs WHERE tenant = $1"
HOLD_RUN = (
    "SELECT 1 FROM hawser_agents_runs WHERE tenant = $1 AND run_id = $2 FOR UPDATE"
)
PLAN_TENANTS = 300
SEED_CLOSED_RUN = (
    "INSERT INTO hawser_agents_runs (tenant, run_id, next_seq, epoch, "
    "journal_version, closed, parent_run_id, parent_effect, created_at, closed_at) "
    "VALUES (?, ?, 1, 1, 0, 1, ?, ?, 0, 0)"
)
SEEDED_RUNS = [
    (f"tenant-{tenant:03d}", run_id, parent_run_id, parent_effect)
    for tenant in range(PLAN_TENANTS)
    for run_id, parent_run_id, parent_effect in (
        ("root", None, None),
        ("child", "root", 0),
        ("grandchild", "child", 0),
    )
]
SEEDED_POSTGRES_TENANT = "seeded-7"
SEED_POSTGRES_CLOSED_TREES = """
INSERT INTO hawser_agents_runs
    (tenant, run_id, next_seq, epoch, journal_version, closed,
     parent_run_id, parent_effect, created_at, closed_at)
SELECT 'seeded-' || tenant,
    'root-' || tree || CASE WHEN member > 0 THEN '-' || member ELSE '' END,
    1, 1, 0, true,
    CASE WHEN member > 0 THEN 'root-' || tree END,
    CASE WHEN member > 0 THEN member END,
    date_trunc('milliseconds', now()), date_trunc('milliseconds', now())
FROM generate_series(1, 200) tenant, generate_series(1, 100) tree,
    generate_series(0, 9) member
"""
BOUNDED_SQLITE_SCANS = frozenset(
    {
        "SCAN CONSTANT ROW",
        "SCAN start_runs",
        "SCAN t",
        "SCAN run_tree",
        "SCAN candidates",
        "SCAN eligible",
    }
)
RUN_INDEXES_WITHOUT_ROWS = ("hawser_agents_runs_children", "hawser_agents_runs_open")
FORGET_INDEX_STATISTICS = "DELETE FROM sqlite_stat1 WHERE idx = ?"
RECORD_INDEX_WITHOUT_ROWS = (
    "INSERT INTO sqlite_stat1 (tbl, idx, stat) "
    "VALUES ('hawser_agents_runs', ?, '0 0 0')"
)
LOAD_STATISTICS = "ANALYZE sqlite_master"


def page_query(
    state: RunState = "all",
    root_only: bool = False,
    after: str | None = None,
    limit: int = PAGE_LIMIT,
) -> RunQuery:
    return run_query(state, root_only, after, limit)


def ids(summaries: Sequence[RunSummary]) -> list[str]:
    return [summary.run_id for summary in summaries]


def test_list_runs_filters_state_and_root_only(open_stores: OpenStores) -> None:
    expected: dict[tuple[RunState, bool], list[str]] = {
        ("all", True): ["root-closed", "root-open"],
        ("all", False): [
            "child-closed",
            "child-open",
            "orphan-closed",
            "root-closed",
            "root-open",
        ],
        ("open", True): ["root-open"],
        ("open", False): ["child-open", "root-open"],
        ("closed", True): ["root-closed"],
        ("closed", False): ["child-closed", "orphan-closed", "root-closed"],
    }

    async def scenario() -> None:
        async with open_stores() as (store, _):
            await create_run(store, TENANT, "root-open")
            await create_run(
                store, TENANT, "child-closed", parent_run_id="root-open", closes=True
            )
            await create_run(store, TENANT, "root-closed", closes=True)
            await create_run(store, TENANT, "child-open", parent_run_id="root-closed")
            await create_run(
                store, TENANT, "orphan-closed", parent_run_id=GHOST_PARENT, closes=True
            )
            catalog = as_catalog(store)
            listed = {
                shape: ids(await catalog.list_runs(TENANT, page_query(*shape)))
                for shape in SHAPES
            }
            assert listed == expected

    asyncio.run(scenario())


def test_list_runs_pages_by_run_id(open_stores: OpenStores) -> None:
    root_ids = [f"root-{position:03d}" for position in range(PAGED_ROOT_COUNT)]

    async def scenario() -> None:
        async with open_stores() as (store, _):
            for root_id in reversed(root_ids):
                await create_run(store, TENANT, root_id)
            catalog = as_catalog(store)
            pages: list[RunPage] = []
            after: str | None = None
            while True:
                rows = await catalog.list_runs(TENANT, page_query(after=after))
                page = run_page(rows, PAGE_LIMIT)
                pages.append(page)
                after = page.next_after
                if after is None:
                    break
            assert [len(page.runs) for page in pages] == [100, 100, 50]
            assert [ids(page.runs) for page in pages] == [
                root_ids[:100],
                root_ids[100:200],
                root_ids[200:],
            ]

    asyncio.run(scenario())


def test_list_runs_after_last_id_is_empty(open_stores: OpenStores) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await create_run(store, TENANT, "run-a")
            await create_run(store, TENANT, "run-b")
            listed = await as_catalog(store).list_runs(
                TENANT, page_query(after="run-b")
            )
            assert listed == ()

    asyncio.run(scenario())


def assert_whole_ms_utc(moment: datetime) -> None:
    assert moment.utcoffset() == timedelta(0), moment
    assert moment.microsecond % US_PER_MS == 0, moment


def test_run_summaries_carry_times_and_parent(open_stores: OpenStores) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await create_run(store, TENANT, "root-open")
            await create_run(store, TENANT, "root-closed", closes=True)
            await create_run(
                store, TENANT, "root-open-child", parent_run_id="root-open"
            )
            listed = await as_catalog(store).list_runs(TENANT, page_query())
            by_id = {summary.run_id: summary for summary in listed}
            assert set(by_id) == {"root-open", "root-closed", "root-open-child"}
            for summary in listed:
                assert_whole_ms_utc(summary.created_at)
            open_root = by_id["root-open"]
            assert (open_root.closed, open_root.closed_at) == (False, None)
            assert open_root.parent_run_id is None
            closed_root = by_id["root-closed"]
            assert closed_root.closed
            assert closed_root.closed_at is not None
            assert_whole_ms_utc(closed_root.closed_at)
            assert closed_root.closed_at >= closed_root.created_at
            assert by_id["root-open-child"].parent_run_id == "root-open"

    asyncio.run(scenario())


def test_list_runs_own_tenant_only(open_stores: OpenStores) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await create_run(store, TENANT, "shared-id")
            await create_run(store, OTHER_TENANT, "shared-id", closes=True)
            await create_run(store, OTHER_TENANT, "other-only")
            listed = await as_catalog(store).list_runs(TENANT, page_query())
            assert [(summary.run_id, summary.closed) for summary in listed] == [
                ("shared-id", False)
            ]

    asyncio.run(scenario())


def test_run_tree_root_first_then_creation_order(open_stores: OpenStores) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await create_run(store, TENANT, "tree-z")
            for child_id in ("child-c", "child-b", "child-a"):
                await asyncio.sleep(CREATION_GAP_S)
                await create_run(store, TENANT, child_id, parent_run_id="tree-z")
            await asyncio.sleep(CREATION_GAP_S)
            await create_run(store, TENANT, "grandchild", parent_run_id="child-a")
            tree = await as_catalog(store).run_tree(TENANT, "tree-z")
            assert tree == ("tree-z", "child-c", "child-b", "child-a", "grandchild")

    asyncio.run(scenario())


def test_run_tree_root_first_then_creation_order_ties_by_run_id(
    durable: DurableBackend,
) -> None:
    async def scenario() -> None:
        async with durable.open_stores() as (store, _):
            await create_run(store, TENANT, "tree-z")
            await create_run(store, TENANT, "child-b", parent_run_id="tree-z")
            await asyncio.sleep(CREATION_GAP_S)
            await create_run(store, TENANT, "child-a", parent_run_id="tree-z")
            await durable.query(SAME_CREATED_AT)
            tree = await as_catalog(store).run_tree(TENANT, "tree-z")
            assert tree == ("tree-z", "child-a", "child-b")

    asyncio.run(scenario())


def test_run_tree_unknown_is_none_and_orphan_starts_its_subtree(
    open_stores: OpenStores,
) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await create_run(store, TENANT, "orphan", parent_run_id=GHOST_PARENT)
            await create_run(store, TENANT, "orphan-child", parent_run_id="orphan")
            catalog = as_catalog(store)
            assert await catalog.run_tree(TENANT, "unknown") is None
            assert await catalog.run_tree(TENANT, GHOST_PARENT) is None
            assert await catalog.run_tree(TENANT, "orphan") == (
                "orphan",
                "orphan-child",
            )

    asyncio.run(scenario())


def test_run_tree_stays_in_its_tenant(open_stores: OpenStores) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            for tenant in (TENANT, OTHER_TENANT):
                await create_run(store, tenant, "root")
                await create_run(store, tenant, "child", parent_run_id="root")
            await create_run(store, OTHER_TENANT, "grandchild", parent_run_id="child")
            catalog = as_catalog(store)
            assert await catalog.run_tree(TENANT, "root") == ("root", "child")
            assert await catalog.run_tree(OTHER_TENANT, "root") == (
                "root",
                "child",
                "grandchild",
            )

    asyncio.run(scenario())


def test_list_runs_takes_one_statement(
    durable: DurableBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario() -> None:
        async with open_counted_catalog(durable.location, monkeypatch) as (
            store,
            catalog,
            statements,
        ):
            await create_run(store, TENANT, "run-a")
            await create_run(store, TENANT, "run-b")
            for shape in SHAPES:
                statements.clear()
                await catalog.list_runs(TENANT, page_query(*shape, limit=1))
                assert len(statements) == 1, statements

    asyncio.run(scenario())


def sqlite_plan(path: str, sql: str, params: Sequence[object]) -> str:
    with closing(sqlite3.connect(path)) as connection:
        rows = connection.execute(f"EXPLAIN QUERY PLAN {sql}", params)
        return "\n".join(str(row[-1]) for row in rows)


async def postgres_plan(
    dsn: str,
    sql: str,
    params: Sequence[object],
    settings: Sequence[str] = POSTGRES_PLAN_SETTINGS,
) -> str:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(ANALYZE_RUNS)
        async with connection.transaction():
            for setting in settings:
                await connection.execute(setting)
            rows = await connection.fetch(f"EXPLAIN {sql}", *params)
    finally:
        await connection.close()
    return "\n".join(row[0] for row in rows)


def test_list_plans_use_index(durable: DurableBackend) -> None:
    location = durable.location

    async def scenario() -> dict[tuple[RunState, bool], str]:
        async with durable.open_stores() as (store, _):
            await create_run(store, TENANT, "root-open")
            await create_run(store, TENANT, "child", parent_run_id="root-open")
            for position in range(FINISHED_ROOT_COUNT):
                await create_run(store, TENANT, f"root-{position:02d}", closes=True)
        if location.kind == "sqlite":
            return {
                shape: sqlite_plan(
                    location.address, sqlite_store.LIST_RUNS[shape], LIST_PARAMS
                )
                for shape in SHAPES
            }
        return {
            shape: await postgres_plan(
                location.address, postgres_store.LIST_RUNS[shape], LIST_PARAMS
            )
            for shape in SHAPES
        }

    plans = asyncio.run(scenario())
    pkey = SQLITE_PKEY if location.kind == "sqlite" else POSTGRES_PKEY
    for shape, plan in plans.items():
        index = EXPECTED_PLAN_INDEX[shape] or pkey
        assert re.search(rf"\b{index}\b", plan), (shape, plan)
        for unbounded in UNBOUNDED_PLAN_STEPS:
            assert unbounded not in plan, (shape, plan)


def test_sqlite_run_tree_plan_reads_rows_by_key(sqlite_path: Path) -> None:
    async def scenario() -> None:
        async with open_sqlite_stores(sqlite_path) as (store, _):
            await create_run(store, TENANT, "root")

    asyncio.run(scenario())
    with closing(sqlite3.connect(sqlite_path)) as connection:
        plan = [
            str(row[-1])
            for row in connection.execute(
                f"EXPLAIN QUERY PLAN {sqlite_store.SELECT_RUN_TREE}", (TENANT, "root")
            )
        ]
    runs_reads = [step for step in plan if "hawser_agents_runs" in step]
    assert runs_reads, plan
    assert all(step.startswith("SEARCH ") for step in runs_reads), plan
    assert not any("AUTOMATIC" in step for step in plan), plan


@pytest.mark.parametrize(
    ("state", "after", "limit", "argument"),
    [
        ("x", None, PAGE_LIMIT, "state"),
        ("all", None, 0, "limit"),
        ("all", None, MAX_RUN_PAGE + 1, "limit"),
        ("all", None, True, "limit"),
        ("all", None, 1.5, "limit"),
        ("all", "", PAGE_LIMIT, "after"),
    ],
)
def test_run_query_rejects_bad_arguments(
    state: str, after: str | None, limit: object, argument: str
) -> None:
    with pytest.raises(ValueError, match=argument):
        run_query(cast(RunState, state), False, after, cast(int, limit))


def summary(run_id: str) -> RunSummary:
    return run_summary(run_id, False, None, 0, None)


def test_run_page_trims_probe_row() -> None:
    rows = [summary(run_id) for run_id in ("a", "b", "c")]
    assert run_page(rows, 2) == RunPage((rows[0], rows[1]), "b")
    assert run_page(rows[:2], 2) == RunPage((rows[0], rows[1]), None)


def test_run_summary_is_exact() -> None:
    exact = run_summary("run", True, "parent", 1_734_700_000_123, 1_734_700_000_124)
    assert exact.created_at == datetime(2024, 12, 20, 13, 6, 40, 123000, tzinfo=UTC)
    assert exact.closed_at == datetime(2024, 12, 20, 13, 6, 40, 124000, tzinfo=UTC)
    assert (exact.closed, exact.parent_run_id) == (True, "parent")


async def create_closed_tree(
    store: Store, tenant: str, root_id: str
) -> tuple[str, str, str]:
    child_id, grandchild_id = f"{root_id}-child", f"{root_id}-grandchild"
    await create_run(store, tenant, root_id, closes=True)
    await create_run(store, tenant, child_id, parent_run_id=root_id, closes=True)
    await create_run(store, tenant, grandchild_id, parent_run_id=child_id, closes=True)
    return root_id, child_id, grandchild_id


async def stored(store: Store, tenant: str, run_ids: Sequence[str]) -> list[str]:
    journals = {run_id: await store.load(tenant, run_id) for run_id in run_ids}
    for journal in journals.values():
        assert journal is None or journal.entries == (NEXT_ENTRY,)
    return [run_id for run_id, journal in journals.items() if journal is not None]


async def take_fresh_journals(
    store: Store, tenant: str, run_ids: Sequence[str]
) -> None:
    for run_id in run_ids:
        await create_run(store, tenant, run_id, closes=True)


async def purge_to_the_end(
    catalog: RunCatalog, batch_size: int
) -> tuple[int, list[PurgeCursor]]:
    deleted = 0
    cursors: list[PurgeCursor] = []
    after: PurgeCursor | None = None
    for _ in range(MAX_PURGE_CALLS):
        batch = await catalog.purge_closed(TENANT, FAR_CUTOFF_MS, after, batch_size)
        deleted += batch.deleted
        after = batch.next_after
        if after is None:
            return deleted, cursors
        cursors.append(after)
    raise AssertionError(f"purge did not end within {MAX_PURGE_CALLS} calls")


def test_delete_tree_removes_runs_and_entries_of_the_tree(
    open_stores: OpenStores,
) -> None:
    other_tree = ["other", "other-child"]

    async def scenario() -> None:
        async with open_stores(tenant_run_cap=1) as (store, _):
            tree = await create_closed_tree(store, TENANT, "tree")
            await create_run(store, TENANT, "other")
            await create_run(
                store, TENANT, "other-child", parent_run_id="other", closes=True
            )
            assert await as_catalog(store).delete_tree(TENANT, "tree") is True
            assert await stored(store, TENANT, tree) == []
            assert await stored(store, TENANT, other_tree) == other_tree
            await take_fresh_journals(store, TENANT, tree)
            with pytest.raises(TenantRunCap):
                await create_run(store, TENANT, "second-open-run")

    asyncio.run(scenario())


def test_delete_tree_unknown_or_other_tenant_is_false(open_stores: OpenStores) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            tree = await create_closed_tree(store, OTHER_TENANT, "tree")
            catalog = as_catalog(store)
            assert await catalog.delete_tree(TENANT, "unknown") is False
            assert await catalog.delete_tree(TENANT, "tree") is False
            assert await stored(store, OTHER_TENANT, tree) == list(tree)

    asyncio.run(scenario())


def test_delete_child_id_refused(open_stores: OpenStores) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            tree = await create_closed_tree(store, TENANT, "tree")
            with pytest.raises(RunNotDeletable) as refused:
                await as_catalog(store).delete_tree(TENANT, "tree-child")
            assert (refused.value.reason, refused.value.run_id) == (
                "child_run",
                "tree-child",
            )
            assert str(refused.value) == (
                "run 'tree-child' is a child run: delete the tree from its root run"
            )
            assert await stored(store, TENANT, tree) == list(tree)

    asyncio.run(scenario())


def test_delete_tree_with_open_member_refused_until_closed(
    open_stores: OpenStores,
) -> None:
    tree = ["tree", "tree-child", "tree-grandchild"]

    async def scenario() -> None:
        async with open_stores(tenant_run_cap=1) as (store, _):
            await create_run(store, TENANT, "tree", closes=True)
            await create_run(
                store, TENANT, "tree-child", parent_run_id="tree", closes=True
            )
            await create_run(
                store, TENANT, "tree-grandchild", parent_run_id="tree-child"
            )
            catalog = as_catalog(store)
            with pytest.raises(RunNotDeletable) as refused:
                await catalog.delete_tree(TENANT, "tree")
            assert (refused.value.reason, refused.value.run_id) == (
                "open_run",
                "tree-grandchild",
            )
            assert str(refused.value) == (
                "run 'tree-grandchild' is open: "
                "close it with close_run, then delete the tree"
            )
            assert await stored(store, TENANT, tree) == tree
            with pytest.raises(TenantRunCap):
                await create_run(store, TENANT, "while-slot-is-held")
            await store.append(
                TENANT, "tree-grandchild", 1, 1, (NEXT_ENTRY,), closes=True
            )
            assert await catalog.delete_tree(TENANT, "tree") is True
            assert await store.load(TENANT, "tree-grandchild") is None
            await create_run(store, TENANT, "takes-the-released-slot")
            with pytest.raises(TenantRunCap):
                await create_run(store, TENANT, "no-second-released-slot")

    asyncio.run(scenario())


def test_delete_orphan_tree(open_stores: OpenStores) -> None:
    everything = ["orphan", "orphan-child", "bystander"]

    async def scenario() -> None:
        async with open_stores() as (store, _):
            await create_run(
                store, TENANT, "orphan", parent_run_id=GHOST_PARENT, closes=True
            )
            await create_run(
                store, TENANT, "orphan-child", parent_run_id="orphan", closes=True
            )
            await create_run(store, TENANT, "bystander", closes=True)
            assert await as_catalog(store).delete_tree(TENANT, "orphan") is True
            assert await stored(store, TENANT, everything) == ["bystander"]

    asyncio.run(scenario())


def test_same_ids_in_two_tenants_stay_apart(open_stores: OpenStores) -> None:
    tree = ["root", "child"]

    async def create_tree(store: Store, tenant: str) -> None:
        await create_run(store, tenant, "root", closes=True)
        await create_run(store, tenant, "child", parent_run_id="root", closes=True)

    async def scenario() -> None:
        async with open_stores() as (store, _):
            await create_tree(store, TENANT)
            await create_tree(store, OTHER_TENANT)
            catalog = as_catalog(store)
            assert await catalog.delete_tree(TENANT, "root") is True
            assert await stored(store, TENANT, tree) == []
            assert await stored(store, OTHER_TENANT, tree) == tree
            await create_tree(store, TENANT)
            purged = await catalog.purge_closed(TENANT, FAR_CUTOFF_MS, None, PAGE_LIMIT)
            assert purged == PurgeBatch(1, None)
            assert await stored(store, TENANT, tree) == []
            assert await stored(store, OTHER_TENANT, tree) == tree

    asyncio.run(scenario())


def test_purge_deletes_only_trees_closed_before_cutoff(open_stores: OpenStores) -> None:
    old_tree = ["old", "old-child"]
    kept = ["busy", "busy-child", "orphan", "orphan-child"]
    late_tree = ["late", "late-child"]

    async def scenario() -> None:
        async with open_stores() as (store, _):
            await create_run(store, TENANT, "old", closes=True)
            await create_run(
                store, TENANT, "old-child", parent_run_id="old", closes=True
            )
            await create_run(store, TENANT, "busy", closes=True)
            await create_run(store, TENANT, "busy-child", parent_run_id="busy")
            await create_run(
                store, TENANT, "orphan", parent_run_id=GHOST_PARENT, closes=True
            )
            await create_run(
                store, TENANT, "orphan-child", parent_run_id="orphan", closes=True
            )
            await create_run(store, TENANT, "late", closes=True)
            await asyncio.sleep(CREATION_GAP_S)
            await create_run(
                store, TENANT, "late-child", parent_run_id="late", closes=True
            )
            catalog = as_catalog(store)
            listed = await catalog.list_runs(TENANT, page_query())
            closed_at = {summary.run_id: summary.closed_at for summary in listed}
            late_child_closed_at = closed_at["late-child"]
            assert late_child_closed_at is not None
            cutoff_ms = purge_cutoff_ms(late_child_closed_at)

            at_cutoff = await catalog.purge_closed(TENANT, cutoff_ms, None, PAGE_LIMIT)
            assert at_cutoff == PurgeBatch(1, None)
            assert await stored(store, TENANT, old_tree) == []
            assert await stored(store, TENANT, kept + late_tree) == kept + late_tree

            past_cutoff = await catalog.purge_closed(
                TENANT, cutoff_ms + 1, None, PAGE_LIMIT
            )
            assert past_cutoff == PurgeBatch(1, None)
            assert await stored(store, TENANT, kept + late_tree) == kept

    asyncio.run(scenario())


def test_purge_cursor_ends_with_same_ms_skipped_roots(durable: DurableBackend) -> None:
    async def scenario() -> None:
        async with durable.open_stores() as (store, _):
            for skipped_root in ("skip-a", "skip-b"):
                await create_run(store, TENANT, skipped_root, closes=True)
                await create_run(
                    store, TENANT, f"{skipped_root}-child", parent_run_id=skipped_root
                )
            await create_run(store, TENANT, "ripe", closes=True)
            await durable.query(SAME_ROOT_CLOSED_AT)
            deleted, cursors = await purge_to_the_end(as_catalog(store), batch_size=1)
            assert deleted == 1
            assert [cursor.run_id for cursor in cursors] == ["ripe", "skip-a", "skip-b"]
            assert len({cursor.closed_at_ms for cursor in cursors}) == 1
            assert await stored(store, TENANT, ["ripe", "skip-a", "skip-b"]) == [
                "skip-a",
                "skip-b",
            ]

    asyncio.run(scenario())


def journal_statements(statements: Sequence[str]) -> list[str]:
    return [
        statement
        for statement in statements
        if not statement.lstrip().startswith(TRANSACTION_CONTROL)
    ]


def after_commit(statements: Sequence[str]) -> list[str]:
    return list(statements[statements.index("COMMIT") + 1 :])


def test_purge_and_delete_statement_budget(
    durable: DurableBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario() -> tuple[list[str], list[str]]:
        async with open_counted_catalog(durable.location, monkeypatch) as (
            store,
            catalog,
            statements,
        ):
            await create_closed_tree(store, TENANT, "tree-a")
            await create_closed_tree(store, TENANT, "tree-b")
            statements.clear()
            assert await catalog.delete_tree(TENANT, "tree-a") is True
            delete_statements = list(statements)
            statements.clear()
            purged = await catalog.purge_closed(TENANT, FAR_CUTOFF_MS, None, PAGE_LIMIT)
            assert purged == PurgeBatch(1, None)
            return delete_statements, list(statements)

    delete_statements, purge_statements = asyncio.run(scenario())
    assert 0 < len(journal_statements(delete_statements)) <= DELETE_STATEMENT_BUDGET
    assert 0 < len(journal_statements(purge_statements)) <= PURGE_STATEMENT_BUDGET
    if durable.location.kind == "sqlite":
        assert after_commit(delete_statements) == SQLITE_CHECKPOINT_AFTER_COMMIT
        assert after_commit(purge_statements) == SQLITE_CHECKPOINT_AFTER_COMMIT


def test_purge_candidates_use_closed_roots_index(durable: DurableBackend) -> None:
    location = durable.location

    async def scenario() -> list[str]:
        async with durable.open_stores() as (store, _):
            for position in range(FINISHED_ROOT_COUNT):
                await create_run(store, TENANT, f"root-{position:02d}", closes=True)
        if location.kind == "sqlite":
            return [
                sqlite_plan(
                    location.address,
                    sqlite_store.PURGE_CANDIDATES[after_cursor],
                    params,
                )
                for after_cursor, params in PURGE_PARAMS.items()
            ]
        return [
            await postgres_plan(
                location.address, postgres_store.PURGE_CANDIDATES[after_cursor], params
            )
            for after_cursor, params in PURGE_PARAMS.items()
        ]

    plans = asyncio.run(scenario())
    assert len(plans) == len(PURGE_PARAMS)
    for plan in plans:
        assert re.search(rf"\b{CLOSED_ROOTS_INDEX}\b", plan), plan
        for unbounded in UNBOUNDED_PLAN_STEPS:
            assert unbounded not in plan, plan


def assert_sqlite_plans_scan_no_table(
    connection: sqlite3.Connection,
    statements: Sequence[tuple[str, tuple[object, ...]]],
) -> None:
    for statement, params in statements:
        plan = [
            str(row[-1])
            for row in connection.execute(f"EXPLAIN QUERY PLAN {statement}", params)
        ]
        scans = {step for step in plan if step.startswith("SCAN ")}
        assert scans <= BOUNDED_SQLITE_SCANS, (statement, plan)
        assert not any("AUTOMATIC" in step for step in plan), (statement, plan)


def record_run_indexes_without_rows(connection: sqlite3.Connection) -> None:
    with connection:
        for index in RUN_INDEXES_WITHOUT_ROWS:
            connection.execute(FORGET_INDEX_STATISTICS, (index,))
            connection.execute(RECORD_INDEX_WITHOUT_ROWS, (index,))
    connection.execute(LOAD_STATISTICS)


def test_sqlite_tree_statements_read_rows_by_key_under_table_statistics(
    sqlite_path: Path,
) -> None:
    one_run = (TENANT, "root")
    statements: list[tuple[str, tuple[object, ...]]] = [
        (sqlite_store.SELECT_RUN_TREE, one_run),
        (sqlite_store.SELECT_PARENT_ROW, one_run),
        (sqlite_store.SELECT_FIRST_OPEN_MEMBER, one_run),
        (sqlite_store.DELETE_TREE_ENTRIES, one_run),
        (sqlite_store.DELETE_TREE_RUNS, one_run),
    ]
    for after_cursor, params in PURGE_PARAMS.items():
        statements += [
            (sqlite_store.SELECT_PURGE_CANDIDATES[after_cursor], params),
            (sqlite_store.DELETE_PURGED_ENTRIES[after_cursor], params),
            (sqlite_store.DELETE_PURGED_RUNS[after_cursor], params),
        ]

    async def scenario() -> None:
        async with open_sqlite_stores(sqlite_path) as (store, _):
            await create_run(store, TENANT, "root", closes=True)

    asyncio.run(scenario())
    with closing(sqlite3.connect(sqlite_path)) as connection:
        connection.execute("ANALYZE")
        assert_sqlite_plans_scan_no_table(connection, statements)
        record_run_indexes_without_rows(connection)
        assert_sqlite_plans_scan_no_table(connection, statements)
        with connection:
            connection.executemany(SEED_CLOSED_RUN, SEEDED_RUNS)
        connection.execute("ANALYZE")
        assert_sqlite_plans_scan_no_table(connection, statements)


def test_postgres_purge_reads_tree_members_by_key_under_table_statistics(
    isolated_postgres_dsn: str,
) -> None:
    async def scenario() -> list[str]:
        async with open_postgres_pool(isolated_postgres_dsn) as pool:
            await PostgresStore(pool).create_schema()
            await pool.execute(SEED_POSTGRES_CLOSED_TREES)
        return [
            await postgres_plan(
                isolated_postgres_dsn,
                postgres_store.SELECT_PURGE_CANDIDATES[after_cursor],
                (SEEDED_POSTGRES_TENANT, *params[1:]),
                settings=(),
            )
            for after_cursor, params in PURGE_PARAMS.items()
        ]

    plans = asyncio.run(scenario())
    assert len(plans) == len(PURGE_PARAMS)
    for plan in plans:
        assert "Seq Scan" not in plan, plan


async def create_marked_root(store: Store, run_id: str) -> None:
    await store.create(
        TENANT, run_id, (MARKED_ENTRY,), JOURNAL_VERSION, closes=True, parent=None
    )


def wal_file(path: Path) -> Path:
    return path.with_name(f"{path.name}-wal")


def marker_is_on_disk(path: Path) -> bool:
    return MARKER.encode() in path.read_bytes() + wal_file(path).read_bytes()


def test_sqlite_delete_leaves_no_marker_on_disk(sqlite_path: Path) -> None:
    async def scenario() -> None:
        store = SQLiteStore(sqlite_path)
        try:
            await create_marked_root(store, "marked")
            assert marker_is_on_disk(sqlite_path)
            assert await store.delete_tree(TENANT, "marked") is True
            assert not marker_is_on_disk(sqlite_path)
            assert wal_file(sqlite_path).stat().st_size == 0
        finally:
            await store.close()

    asyncio.run(scenario())


def test_sqlite_purge_leaves_no_marker_on_disk(sqlite_path: Path) -> None:
    async def scenario() -> None:
        store = SQLiteStore(sqlite_path)
        try:
            await create_marked_root(store, "marked")
            assert marker_is_on_disk(sqlite_path)
            purged = await store.purge_closed(TENANT, FAR_CUTOFF_MS, None, PAGE_LIMIT)
            assert purged == PurgeBatch(1, None)
            assert not marker_is_on_disk(sqlite_path)
            assert wal_file(sqlite_path).stat().st_size == 0
        finally:
            await store.close()

    asyncio.run(scenario())


def write_v1_store_with_freed_marker_copy(path: Path) -> None:
    shutil.copyfile(V1_SQLITE_STORE, path)
    with closing(sqlite3.connect(path, isolation_level=None)) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA secure_delete = OFF")
        connection.execute(V1_INSERT_RUN, (TENANT, V1_MARKED_ROOT, 1, JOURNAL_VERSION))
        connection.execute(
            V1_INSERT_RUN, (TENANT, V1_KEPT_ROOT, V1_KEPT_ENTRY_COUNT, JOURNAL_VERSION)
        )
        for seq in range(V1_KEPT_ENTRY_COUNT):
            connection.execute(V1_INSERT_ENTRY, (TENANT, V1_KEPT_ROOT, seq, NEXT_ENTRY))
        for seq in range(2):
            connection.execute(
                V1_INSERT_ENTRY, (TENANT, V1_MARKED_ROOT, seq, V1_MARKED_ENTRY)
            )
        connection.execute(V1_DELETE_ENTRY, (TENANT, V1_MARKED_ROOT, 1))


def test_sqlite_delete_after_upgrade_leaves_no_marker_written_before_it(
    sqlite_path: Path,
) -> None:
    write_v1_store_with_freed_marker_copy(sqlite_path)

    async def scenario() -> None:
        store = SQLiteStore(sqlite_path)
        try:
            await store.migrate()
            assert await store.delete_tree(TENANT, V1_MARKED_ROOT) is True
            assert not marker_is_on_disk(sqlite_path)
            assert wal_file(sqlite_path).stat().st_size == 0
        finally:
            await store.close()

    asyncio.run(scenario())


def test_sqlite_upgrade_empties_the_wal_beside_an_open_connection(
    sqlite_path: Path,
) -> None:
    shutil.copyfile(V1_SQLITE_STORE, sqlite_path)

    async def scenario() -> None:
        store = SQLiteStore(sqlite_path)
        try:
            with closing(sqlite3.connect(sqlite_path)) as reader:
                reader.execute("PRAGMA journal_mode=WAL").fetchall()
                reader.execute("SELECT count(*) FROM hawser_agents_runs").fetchall()
                await store.migrate()
                assert wal_file(sqlite_path).stat().st_size == 0
        finally:
            await store.close()

    asyncio.run(scenario())


def test_sqlite_blocked_checkpoint_keeps_success(sqlite_path: Path) -> None:
    async def scenario() -> None:
        store = SQLiteStore(sqlite_path)
        try:
            await create_marked_root(store, "marked")
            await create_run(store, TENANT, "plain", closes=True)
            with closing(sqlite3.connect(sqlite_path)) as reader:
                reader.execute("BEGIN")
                reader.execute("SELECT count(*) FROM hawser_agents_runs").fetchone()
                began_s = time.monotonic()
                assert await store.delete_tree(TENANT, "marked") is True
                assert time.monotonic() - began_s < BLOCKED_DELETE_BOUND_S
                assert marker_is_on_disk(sqlite_path)
            assert await store.delete_tree(TENANT, "plain") is True
            assert not marker_is_on_disk(sqlite_path)
            assert wal_file(sqlite_path).stat().st_size == 0
        finally:
            await store.close()

    asyncio.run(scenario())


def test_postgres_concurrent_purges_delete_each_tree_once(
    isolated_postgres_dsn: str,
) -> None:
    async def scenario() -> None:
        async with (
            open_postgres_pool(isolated_postgres_dsn) as first_pool,
            open_postgres_pool(isolated_postgres_dsn) as second_pool,
        ):
            first, second = PostgresStore(first_pool), PostgresStore(second_pool)
            await first.create_schema()
            for position in range(RACED_TREES):
                root_id = f"root-{position:02d}"
                await create_run(first, TENANT, root_id, closes=True)
                await create_run(
                    first,
                    TENANT,
                    f"{root_id}-child",
                    parent_run_id=root_id,
                    closes=True,
                )
            (
                (first_purged, _),
                (second_purged, _),
                deleted_directly,
            ) = await asyncio.gather(
                purge_to_the_end(first, RACED_BATCH),
                purge_to_the_end(second, RACED_BATCH),
                second.delete_tree(TENANT, "root-25"),
            )
            assert first_purged + second_purged + int(deleted_directly) == RACED_TREES
            [(journal_rows,)] = await second_pool.fetch(COUNT_JOURNAL_ROWS)
            assert journal_rows == 0

    asyncio.run(scenario())


async def until_a_session_waits_on_a_lock(pool: asyncpg.Pool) -> None:
    deadline_s = time.monotonic() + LOCK_WAIT_DEADLINE_S
    while await pool.fetchval(COUNT_LOCK_WAITS) == 0:
        assert time.monotonic() < deadline_s, "no session waited on a row lock"
        await asyncio.sleep(LOCK_WAIT_POLL_S)


def test_postgres_delete_of_a_tree_another_transaction_erases_is_false(
    isolated_postgres_dsn: str,
) -> None:
    tenant = uuid.uuid4().hex

    async def scenario() -> bool:
        async with open_postgres_pool(
            isolated_postgres_dsn, ERASER_DELETER_OBSERVER_POOL_SIZE
        ) as pool:
            store = PostgresStore(pool)
            await store.create_schema()
            root_id, _, _ = await create_closed_tree(store, tenant, "contested-root")
            async with pool.acquire() as eraser, eraser.transaction():
                await eraser.execute(ERASE_TENANT_ENTRIES, tenant)
                await eraser.execute(ERASE_TENANT_RUNS, tenant)
                deleting = asyncio.create_task(store.delete_tree(tenant, root_id))
                await until_a_session_waits_on_a_lock(pool)
            return await deleting

    assert asyncio.run(scenario()) is False


def test_postgres_purge_skips_a_root_another_transaction_holds(
    isolated_postgres_dsn: str,
) -> None:
    tenant = uuid.uuid4().hex

    async def scenario() -> tuple[PurgeBatch, list[str]]:
        async with open_postgres_pool(isolated_postgres_dsn) as pool:
            store = PostgresStore(pool)
            await store.create_schema()
            await create_closed_tree(store, tenant, "held-root")
            await create_closed_tree(store, tenant, "free-root")
            async with pool.acquire() as holder, holder.transaction():
                await holder.execute(HOLD_RUN, tenant, "held-root")
                purged = await asyncio.wait_for(
                    store.purge_closed(tenant, FAR_CUTOFF_MS, None, PAGE_LIMIT),
                    SKIP_LOCKED_WAIT_S,
                )
            listed = await as_catalog(store).list_runs(
                tenant, page_query(root_only=True)
            )
            return purged, ids(listed)

    assert asyncio.run(scenario()) == (PurgeBatch(1, None), ["held-root"])


@pytest.mark.parametrize("batch", [0, MAX_PURGE_BATCH + 1, True, 1.5])
def test_purge_arguments_reject_a_batch_outside_the_range(batch: object) -> None:
    with pytest.raises(ValueError, match="batch"):
        checked_purge_batch(cast(int, batch))


def test_purge_arguments() -> None:
    assert DEFAULT_PURGE_BATCH == 50
    assert [checked_purge_batch(batch) for batch in (1, MAX_PURGE_BATCH)] == [1, 1000]
    with pytest.raises(ValueError, match="closed_before"):
        purge_cutoff_ms(datetime(2026, 12, 20, 12, 0, 0))
    whole_ms = datetime(2024, 12, 20, 13, 6, 40, 123000, tzinfo=UTC)
    assert purge_cutoff_ms(whole_ms) == 1_734_700_000_123
    assert purge_cutoff_ms(whole_ms + timedelta(microseconds=1)) == 1_734_700_000_124
    one_hour_east = whole_ms.astimezone(timezone(timedelta(hours=1)))
    assert purge_cutoff_ms(one_hour_east) == 1_734_700_000_123
