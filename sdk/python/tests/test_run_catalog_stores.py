import asyncio
import re
import sqlite3
from collections.abc import Sequence
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import asyncpg
import pytest
from store_harness import (
    DurableBackend,
    OpenStores,
    as_catalog,
    create_run,
    open_counted_catalog,
    open_sqlite_stores,
)

from hawser_agents.stores import postgres as postgres_store
from hawser_agents.stores import sqlite as sqlite_store
from hawser_agents.stores.contract import (
    MAX_RUN_PAGE,
    RunPage,
    RunQuery,
    RunState,
    RunSummary,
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
SQLITE_LIST_PARAMS = (TENANT, "", PAGE_LIMIT + 1)
ANALYZE_RUNS = "ANALYZE hawser_agents_runs"
FINISHED_ROOT_COUNT = 20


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


def sqlite_plan(path: str, sql: str) -> str:
    with closing(sqlite3.connect(path)) as connection:
        rows = connection.execute(f"EXPLAIN QUERY PLAN {sql}", SQLITE_LIST_PARAMS)
        return "\n".join(str(row[-1]) for row in rows)


async def postgres_plan(dsn: str, sql: str) -> str:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(ANALYZE_RUNS)
        async with connection.transaction():
            for setting in POSTGRES_PLAN_SETTINGS:
                await connection.execute(setting)
            rows = await connection.fetch(f"EXPLAIN {sql}", TENANT, "", PAGE_LIMIT + 1)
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
                shape: sqlite_plan(location.address, sqlite_store.LIST_RUNS[shape])
                for shape in SHAPES
            }
        return {
            shape: await postgres_plan(
                location.address, postgres_store.LIST_RUNS[shape]
            )
            for shape in SHAPES
        }

    plans = asyncio.run(scenario())
    pkey = SQLITE_PKEY if location.kind == "sqlite" else POSTGRES_PKEY
    for shape, plan in plans.items():
        index = EXPECTED_PLAN_INDEX[shape] or pkey
        assert re.search(rf"\b{index}\b", plan), (shape, plan)
        for unbounded in ("Seq Scan", "Sort", "SCAN ", "USE TEMP B-TREE"):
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
