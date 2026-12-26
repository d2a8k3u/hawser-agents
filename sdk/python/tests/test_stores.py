import asyncio
import gc
import re
import sqlite3
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager, closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

import asyncpg
import pytest
from crash_child import open_schema_store
from store_harness import (
    CURRENT_SCHEMA_VERSION,
    ENTRIES,
    JOURNAL_TABLES,
    JOURNAL_VERSION,
    MARK_SCHEMA_NEWER,
    NEWER_SCHEMA_VERSION,
    NEXT_ENTRY,
    NEXT_JOURNAL_VERSION,
    SCHEMA_DESCRIPTION,
    SCHEMA_VERSION,
    STORE_OPERATIONS,
    UNWRITTEN_SCHEMA_VERSION,
    DurableBackend,
    OpenStores,
    RecordingPool,
    StoreOperation,
    assert_recent,
    host_now_ms,
    in_fresh_postgres_schema,
    open_journal,
    open_postgres_pool,
    open_sqlite_stores,
    query_postgres,
    query_sqlite,
    stored_ms,
    trace_sqlite_statements,
)
from tracing_harness import instant

from hawser_agents.errors import (
    JournalError,
    RunConflict,
    StoreMisconfigured,
    StoreSchemaNewer,
    StoreSchemaOutdated,
    StoreUnavailable,
)
from hawser_agents.run.store_calls import StoreCalls
from hawser_agents.stores import (
    InMemoryStore,
    Journal,
    Parent,
    PostgresStore,
    SQLiteStore,
    Store,
)
from hawser_agents.stores import postgres as postgres_store
from hawser_agents.stores import sqlite as sqlite_store
from hawser_agents.stores.contract import (
    DEFAULT_TENANT,
    EMPTY_STORE_VERSION,
    purge_cutoff_ms,
)
from postgres_database import run_on_server

RACE_ROUNDS = 50
SCHEMA_RACE_ROUNDS = 10
CONCURRENT_SCHEMA_CALLERS_ACROSS_PROCESSES = 2
PROCESS_TIMEOUT_S = 60
READY_SIGNAL = "ready"
CREATE_SCHEMA_ON_SIGNAL = f"""
import asyncio
import sys

from hawser_agents import SQLiteStore


async def main(path):
    store = SQLiteStore(path)
    try:
        print("{READY_SIGNAL}", flush=True)
        sys.stdin.readline()
        await store.create_schema()
    finally:
        await store.close()


asyncio.run(main(sys.argv[1]))
"""
CONCURRENT_SCHEMA_CALLERS = 8
APPEND_TIMEOUT_S = 5.0
UNREACHABLE_DSN = "postgresql://postgres@127.0.0.1:1/postgres"
LEAK_MARKER = "do-not-leak"
ENTRY_WITH_LEAK_MARKER = f'{{"secret":"{LEAK_MARKER}"}}'
CHILD_OF_EFFECT_7 = Parent("parent-run", 7)
LARGEST_BIGINT = 2**63 - 1
CHILD_OF_LAST_EFFECT = Parent("parent-run", LARGEST_BIGINT)
PARTIAL_PARENTS = (
    Parent("", 7),
    Parent("parent-run", -1),
    Parent("parent-run", LARGEST_BIGINT + 1),
    Parent("parent-run", True),
)
SET_PARENT_EFFECT_ONLY = (
    "UPDATE hawser_agents_runs SET parent_effect = 1 WHERE run_id = $1"
)
SET_SQLITE_PARENT_EFFECT_ONLY = (
    "UPDATE hawser_agents_runs SET parent_effect = 1 WHERE run_id = '{run_id}'"
)
SELECT_SQLITE_RUN_TIMES = (
    "SELECT closed, created_at, closed_at FROM hawser_agents_runs "
    "WHERE tenant = ? AND run_id = ?"
)
SELECT_POSTGRES_RUN_TIMES = (
    "SELECT closed, created_at, closed_at FROM hawser_agents_runs "
    "WHERE tenant = $1 AND run_id = $2"
)
TIMESTAMPTZ = "timestamp with time zone"
NON_DURABLE_COMMIT = "off"
DURABLE_COMMIT = "on"
LOCAL_FLUSH_COMMIT = "local"
TEST_ROLE_PREFIX = "hawser_agents_py_role_"
FAR_FUTURE_CUTOFF_MS = purge_cutoff_ms(datetime(9999, 1, 1, tzinfo=UTC))
PURGE_PAGE = 100
OBSERVE_SETTING_AT_COMMIT = """
CREATE TABLE durability_seen (setting text NOT NULL);
GRANT INSERT ON durability_seen TO PUBLIC;
CREATE FUNCTION record_setting_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO durability_seen VALUES (current_setting('synchronous_commit'));
    RETURN NULL;
END
$$;
CREATE CONSTRAINT TRIGGER setting_at_commit
AFTER INSERT OR UPDATE OR DELETE ON hawser_agents_runs
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
EXECUTE FUNCTION record_setting_at_commit()
"""
FORGET_SETTINGS_SEEN_AT_COMMIT = "TRUNCATE durability_seen"
SETTINGS_SEEN_AT_COMMIT = "SELECT setting FROM durability_seen"
TOUCH_RUN_OUTSIDE_STORE = (
    "UPDATE hawser_agents_runs SET epoch = epoch WHERE run_id = $1"
)

PoolSource = Callable[[str], AbstractAsyncContextManager[asyncpg.Pool]]
V2_RUNS_SCHEMA = {
    "sqlite": [
        [
            ("tenant", "TEXT", 1, None, 1),
            ("run_id", "TEXT", 1, None, 2),
            ("next_seq", "INTEGER", 1, None, 0),
            ("epoch", "INTEGER", 1, None, 0),
            ("journal_version", "INTEGER", 1, None, 0),
            ("closed", "INTEGER", 1, "0", 0),
            ("parent_run_id", "TEXT", 0, None, 0),
            ("parent_effect", "INTEGER", 0, None, 0),
            ("created_at", "INTEGER", 1, "0", 0),
            ("closed_at", "INTEGER", 0, None, 0),
        ],
        [
            (
                "hawser_agents_runs_children",
                (
                    "CREATE INDEX hawser_agents_runs_children ON hawser_agents_runs "
                    "(tenant, parent_run_id) WHERE parent_run_id IS NOT NULL"
                ),
            ),
            (
                "hawser_agents_runs_closed_roots",
                (
                    "CREATE INDEX hawser_agents_runs_closed_roots ON hawser_agents_runs "
                    "(tenant, closed_at, run_id) "
                    "WHERE parent_run_id IS NULL AND closed_at IS NOT NULL"
                ),
            ),
            (
                "hawser_agents_runs_open",
                (
                    "CREATE INDEX hawser_agents_runs_open ON hawser_agents_runs "
                    "(tenant, run_id) WHERE closed = 0"
                ),
            ),
            (
                "hawser_agents_runs_roots",
                (
                    "CREATE INDEX hawser_agents_runs_roots ON hawser_agents_runs "
                    "(tenant, run_id) WHERE parent_run_id IS NULL"
                ),
            ),
        ],
    ],
    "postgres": [
        [
            ("tenant", "text", "NO", None),
            ("run_id", "text", "NO", None),
            ("next_seq", "bigint", "NO", None),
            ("epoch", "bigint", "NO", None),
            ("journal_version", "smallint", "NO", None),
            ("closed", "boolean", "NO", "false"),
            ("parent_run_id", "text", "YES", None),
            ("parent_effect", "bigint", "YES", None),
            ("created_at", TIMESTAMPTZ, "NO", None),
            ("closed_at", TIMESTAMPTZ, "YES", None),
        ],
        [
            (
                "hawser_agents_runs_children",
                (
                    "CREATE INDEX hawser_agents_runs_children ON hawser_agents_runs "
                    "USING btree (tenant, parent_run_id) "
                    "WHERE (parent_run_id IS NOT NULL)"
                ),
            ),
            (
                "hawser_agents_runs_closed_roots",
                (
                    "CREATE INDEX hawser_agents_runs_closed_roots ON hawser_agents_runs "
                    "USING btree (tenant, closed_at, run_id) "
                    "WHERE ((parent_run_id IS NULL) AND (closed_at IS NOT NULL))"
                ),
            ),
            (
                "hawser_agents_runs_open",
                (
                    "CREATE INDEX hawser_agents_runs_open ON hawser_agents_runs "
                    "USING btree (tenant, run_id) WHERE (NOT closed)"
                ),
            ),
            (
                "hawser_agents_runs_pkey",
                (
                    "CREATE UNIQUE INDEX hawser_agents_runs_pkey ON hawser_agents_runs "
                    "USING btree (tenant, run_id)"
                ),
            ),
            (
                "hawser_agents_runs_roots",
                (
                    "CREATE INDEX hawser_agents_runs_roots ON hawser_agents_runs "
                    "USING btree (tenant, run_id) WHERE (parent_run_id IS NULL)"
                ),
            ),
        ],
        [
            (
                "hawser_agents_runs_closed_at",
                "CHECK ((closed = (closed_at IS NOT NULL)))",
            ),
            (
                "hawser_agents_runs_parent",
                "CHECK (((parent_run_id IS NULL) = (parent_effect IS NULL)))",
            ),
        ],
    ],
}
IGNORE_CHECK_CONSTRAINTS = "PRAGMA ignore_check_constraints = ON"
PARENT_CONSTRAINT_FAILED = "CHECK constraint failed: hawser_agents_runs_parent"


@dataclass(frozen=True)
class RunTimes:
    closed: bool
    created_at_ms: int | None
    closed_at_ms: int | None


def write_sqlite_unchecked(path: Path, sql: str) -> None:
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute(IGNORE_CHECK_CONSTRAINTS)
        connection.execute(sql)


def test_create_load_round_trip_exact_bytes(
    open_stores: OpenStores, run_id: str
) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            assert (
                await store.create(
                    DEFAULT_TENANT,
                    run_id,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
                == 1
            )
            assert await store.load(DEFAULT_TENANT, run_id) == open_journal(ENTRIES, 1)

    asyncio.run(scenario())


def test_journal_version_closed_and_parent_round_trip(
    open_stores: OpenStores, run_id: str
) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                NEXT_JOURNAL_VERSION,
                closes=False,
                parent=CHILD_OF_EFFECT_7,
            )
            assert await store.load(DEFAULT_TENANT, run_id) == Journal(
                ENTRIES, 1, NEXT_JOURNAL_VERSION, closed=False, parent=CHILD_OF_EFFECT_7
            )
            await store.append(DEFAULT_TENANT, run_id, 1, 3, (NEXT_ENTRY,), closes=True)
            assert await store.load(DEFAULT_TENANT, run_id) == Journal(
                (*ENTRIES, NEXT_ENTRY),
                1,
                NEXT_JOURNAL_VERSION,
                closed=True,
                parent=CHILD_OF_EFFECT_7,
            )

    asyncio.run(scenario())


async def stored_run_times(store: Store, run_id: str) -> RunTimes:
    if isinstance(store, InMemoryStore):
        run = store._runs[DEFAULT_TENANT][run_id]
        closed, created_at, closed_at = run.closed, run.created_at_ms, run.closed_at_ms
    elif isinstance(store, SQLiteStore):
        with closing(sqlite3.connect(store._path)) as connection:
            closed, created_at, closed_at = connection.execute(
                SELECT_SQLITE_RUN_TIMES, (DEFAULT_TENANT, run_id)
            ).fetchone()
    else:
        assert isinstance(store, PostgresStore)
        closed, created_at, closed_at = await store._pool.fetchrow(
            SELECT_POSTGRES_RUN_TIMES, DEFAULT_TENANT, run_id
        )
    times = RunTimes(bool(closed), stored_ms(created_at), stored_ms(closed_at))
    assert times.closed == (times.closed_at_ms is not None), times
    return times


def test_writes_stamp_times_and_closed_matches_closed_at(
    open_stores: OpenStores, run_id: str
) -> None:
    closing_run_id = f"{run_id}-closing"

    async def scenario() -> None:
        async with open_stores() as (store, _):
            since_ms = host_now_ms()
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            opened = await stored_run_times(store, run_id)
            assert (opened.closed, opened.closed_at_ms) == (False, None)
            assert_recent(opened.created_at_ms, since_ms)

            await store.create(
                DEFAULT_TENANT,
                closing_run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=True,
                parent=None,
            )
            created_closed = await stored_run_times(store, closing_run_id)
            assert created_closed.closed
            assert created_closed.closed_at_ms == created_closed.created_at_ms
            assert_recent(created_closed.created_at_ms, since_ms)

            await store.append(
                DEFAULT_TENANT, run_id, 1, 3, (NEXT_ENTRY,), closes=False
            )
            assert await stored_run_times(store, run_id) == opened
            await store.claim(DEFAULT_TENANT, run_id, 1, 4)
            assert await stored_run_times(store, run_id) == opened

            await store.append(DEFAULT_TENANT, run_id, 2, 4, (NEXT_ENTRY,), closes=True)
            closed = await stored_run_times(store, run_id)
            assert (closed.closed, closed.created_at_ms) == (True, opened.created_at_ms)
            assert_recent(closed.closed_at_ms, since_ms)
            assert opened.created_at_ms is not None
            assert closed.closed_at_ms is not None
            assert closed.closed_at_ms >= opened.created_at_ms

    asyncio.run(scenario())


def test_create_existing_run_conflicts(open_stores: OpenStores, run_id: str) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            with pytest.raises(RunConflict, match=f"create.*{run_id}"):
                await store.create(
                    DEFAULT_TENANT,
                    run_id,
                    (NEXT_ENTRY,),
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            assert await store.load(DEFAULT_TENANT, run_id) == open_journal(ENTRIES, 1)

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("epoch", "seq"),
    [(1, 2), (1, 4), (0, 3), (2, 3)],
    ids=["seq-behind", "seq-ahead", "epoch-stale", "epoch-ahead"],
)
def test_append_rejects_wrong_seq_or_epoch(
    open_stores: OpenStores, run_id: str, epoch: int, seq: int
) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            with pytest.raises(RunConflict, match=f"append.*{run_id}") as rejection:
                await store.append(
                    DEFAULT_TENANT,
                    run_id,
                    epoch,
                    seq,
                    (ENTRY_WITH_LEAK_MARKER,),
                    closes=False,
                )
            assert LEAK_MARKER not in str(rejection.value)
            assert await store.load(DEFAULT_TENANT, run_id) == open_journal(ENTRIES, 1)

    asyncio.run(scenario())


def test_claim_fences_previous_epoch(open_stores: OpenStores, run_id: str) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            for wrong_length in (2, 4):
                with pytest.raises(RunConflict, match=f"claim.*{run_id}"):
                    await store.claim(DEFAULT_TENANT, run_id, 1, wrong_length)
            assert await store.claim(DEFAULT_TENANT, run_id, 1, 3) == 2
            with pytest.raises(RunConflict):
                await store.claim(DEFAULT_TENANT, run_id, 1, 3)
            with pytest.raises(RunConflict):
                await store.append(
                    DEFAULT_TENANT, run_id, 1, 3, (NEXT_ENTRY,), closes=False
                )
            await store.append(
                DEFAULT_TENANT, run_id, 2, 3, (NEXT_ENTRY,), closes=False
            )
            assert await store.load(DEFAULT_TENANT, run_id) == open_journal(
                (*ENTRIES, NEXT_ENTRY), 2
            )

    asyncio.run(scenario())


def test_concurrent_appends_one_winner(open_stores: OpenStores, run_id: str) -> None:
    async def scenario() -> None:
        async with open_stores() as (first, second):
            await first.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES[:1],
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            winning_entries: list[str] = []
            for seq in range(1, RACE_ROUNDS + 1):
                contenders = tuple(
                    f'{{"by":"{writer}","seq":{seq}}}' for writer in ("first", "second")
                )
                outcomes = await asyncio.gather(
                    first.append(
                        DEFAULT_TENANT, run_id, 1, seq, contenders[:1], closes=False
                    ),
                    second.append(
                        DEFAULT_TENANT, run_id, 1, seq, contenders[1:], closes=False
                    ),
                    return_exceptions=True,
                )
                conflicts = [o for o in outcomes if isinstance(o, RunConflict)]
                assert len(conflicts) == 1
                assert outcomes.count(None) == 1
                winning_entries.append(contenders[outcomes.index(None)])
            expected_entries = (ENTRIES[0], *winning_entries)
            assert await first.load(DEFAULT_TENANT, run_id) == open_journal(
                expected_entries, 1
            )

    asyncio.run(scenario())


def test_concurrent_claims_one_winner(open_stores: OpenStores, run_id: str) -> None:
    async def scenario() -> None:
        async with open_stores() as (first, second):
            await first.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            for epoch in range(1, RACE_ROUNDS + 1):
                outcomes = await asyncio.gather(
                    first.claim(DEFAULT_TENANT, run_id, epoch, 3),
                    second.claim(DEFAULT_TENANT, run_id, epoch, 3),
                    return_exceptions=True,
                )
                conflicts = [o for o in outcomes if isinstance(o, RunConflict)]
                assert len(conflicts) == 1
                assert outcomes.count(epoch + 1) == 1
            assert await first.load(DEFAULT_TENANT, run_id) == open_journal(
                ENTRIES, RACE_ROUNDS + 1
            )

    asyncio.run(scenario())


def test_load_missing_is_none(open_stores: OpenStores, run_id: str) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            assert await store.load(DEFAULT_TENANT, run_id) is None

    asyncio.run(scenario())


def test_writes_to_missing_run_conflict(open_stores: OpenStores, run_id: str) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            with pytest.raises(RunConflict):
                await store.claim(DEFAULT_TENANT, run_id, 1, 0)
            with pytest.raises(RunConflict):
                await store.append(
                    DEFAULT_TENANT, run_id, 1, 1, (NEXT_ENTRY,), closes=False
                )
            assert await store.load(DEFAULT_TENANT, run_id) is None

    asyncio.run(scenario())


def test_append_at_seq_0_is_a_defect(open_stores: OpenStores, run_id: str) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            with pytest.raises(ValueError) as raised:
                await store.append(
                    DEFAULT_TENANT, run_id, 1, 0, (NEXT_ENTRY,), closes=False
                )
            assert str(raised.value) == (
                f"an append to run {run_id!r} starts at entry 1 or later, got entry 0"
            )
            assert await store.load(DEFAULT_TENANT, run_id) == open_journal(ENTRIES, 1)

    asyncio.run(scenario())


def test_empty_batch_is_rejected(open_stores: OpenStores, run_id: str) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            with pytest.raises(ValueError, match=f"create.*{run_id}"):
                await store.create(
                    DEFAULT_TENANT,
                    run_id,
                    (),
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            with pytest.raises(ValueError, match=f"append.*{run_id}"):
                await store.append(DEFAULT_TENANT, run_id, 1, 3, (), closes=False)
            assert await store.load(DEFAULT_TENANT, run_id) == open_journal(ENTRIES, 1)

    asyncio.run(scenario())


def test_parent_link_must_name_a_run_and_a_bigint_effect(
    open_stores: OpenStores, run_id: str
) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            for parent in PARTIAL_PARENTS:
                with pytest.raises(ValueError, match=f"create.*{run_id}.*parent"):
                    await store.create(
                        DEFAULT_TENANT, run_id, ENTRIES, JOURNAL_VERSION, False, parent
                    )
            assert await store.load(DEFAULT_TENANT, run_id) is None
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                False,
                CHILD_OF_LAST_EFFECT,
            )
            journal = await store.load(DEFAULT_TENANT, run_id)
            assert journal is not None
            assert journal.parent == CHILD_OF_LAST_EFFECT

    asyncio.run(scenario())


def test_postgres_half_parent_link_violates_check(
    isolated_postgres_dsn: str, run_id: str
) -> None:
    async def scenario() -> None:
        async with open_postgres_pool(isolated_postgres_dsn) as pool:
            store = PostgresStore(pool)
            await store.create_schema()
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            with pytest.raises(asyncpg.CheckViolationError, match="hawser_agents_runs"):
                await pool.execute(SET_PARENT_EFFECT_ONLY, run_id)

    asyncio.run(scenario())


def test_sqlite_half_parent_link_violates_check(sqlite_path: Path, run_id: str) -> None:
    async def scenario() -> None:
        async with open_sqlite_stores(sqlite_path) as (store, _):
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            with pytest.raises(sqlite3.IntegrityError, match=PARENT_CONSTRAINT_FAILED):
                await query_sqlite(
                    sqlite_path, SET_SQLITE_PARENT_EFFECT_ONLY.format(run_id=run_id)
                )

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "corruption",
    [
        "DELETE FROM hawser_agents_entries WHERE run_id = '{run_id}' AND seq = 1",
        "DELETE FROM hawser_agents_entries WHERE run_id = '{run_id}' AND seq = 2",
        "UPDATE hawser_agents_entries SET seq = 5 WHERE run_id = '{run_id}' AND seq = 1",
    ],
    ids=["gap", "truncated-tail", "gap-with-full-count"],
)
def test_load_detects_gap(
    durable: DurableBackend, run_id: str, corruption: str
) -> None:
    async def scenario() -> None:
        async with durable.open_stores() as (store, _):
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            await durable.query(corruption.format(run_id=run_id))
            with pytest.raises(JournalError, match=run_id):
                await store.load(DEFAULT_TENANT, run_id)

    asyncio.run(scenario())


def test_sqlite_load_rejects_half_parent_link(sqlite_path: Path, run_id: str) -> None:
    async def scenario() -> None:
        async with open_sqlite_stores(sqlite_path) as (store, _):
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            write_sqlite_unchecked(
                sqlite_path, SET_SQLITE_PARENT_EFFECT_ONLY.format(run_id=run_id)
            )
            with pytest.raises(JournalError, match=f"{run_id}.*parent"):
                await store.load(DEFAULT_TENANT, run_id)

    asyncio.run(scenario())


def test_create_schema_idempotent(durable: DurableBackend, run_id: str) -> None:
    kind = durable.location.kind

    async def scenario() -> None:
        descriptions = []
        for _ in range(2):
            async with open_schema_store(durable.location) as store:
                await store.create_schema()
                descriptions.append(await durable.query(SCHEMA_DESCRIPTION[kind]))
                assert await durable.query(SCHEMA_VERSION[kind]) == [
                    (CURRENT_SCHEMA_VERSION,)
                ]
        assert descriptions[0] == descriptions[1]
        async with open_schema_store(durable.location) as store:
            assert (
                await store.create(
                    DEFAULT_TENANT,
                    run_id,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
                == 1
            )

    asyncio.run(scenario())


def test_fresh_store_has_v2_columns_indexes_and_check(durable: DurableBackend) -> None:
    async def scenario() -> None:
        async with open_schema_store(durable.location) as store:
            await store.create_schema()
        assert await durable.runs_schema() == V2_RUNS_SCHEMA[durable.location.kind]

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "operation", STORE_OPERATIONS.values(), ids=STORE_OPERATIONS.keys()
)
def test_newer_store_refused(
    durable: DurableBackend, run_id: str, operation: StoreOperation
) -> None:
    async def scenario() -> None:
        async with durable.open_stores() as (store, _):
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
        await durable.query(MARK_SCHEMA_NEWER[durable.location.kind])
        rows_before = await durable.rows_in_key_order(JOURNAL_TABLES)
        async with open_schema_store(durable.location) as store:
            with pytest.raises(StoreSchemaNewer) as refusal:
                await operation(store)
        assert (refusal.value.found, refusal.value.expected) == (
            NEWER_SCHEMA_VERSION,
            CURRENT_SCHEMA_VERSION,
        )
        assert await durable.rows_in_key_order(JOURNAL_TABLES) == rows_before

    asyncio.run(scenario())


RUN_OPERATIONS = {
    name: operation
    for name, operation in STORE_OPERATIONS.items()
    if name != "create_schema"
}


@pytest.mark.parametrize(
    "operation", RUN_OPERATIONS.values(), ids=RUN_OPERATIONS.keys()
)
def test_postgres_empty_database_is_an_outdated_store(
    isolated_postgres_dsn: str, operation: StoreOperation
) -> None:
    async def scenario() -> None:
        async with open_postgres_pool(isolated_postgres_dsn) as pool:
            with pytest.raises(StoreSchemaOutdated) as refusal:
                await operation(PostgresStore(pool))
        assert (refusal.value.found, refusal.value.expected) == (
            EMPTY_STORE_VERSION,
            CURRENT_SCHEMA_VERSION,
        )

    asyncio.run(scenario())


def test_sqlite_outdated_store_names_its_migrate_command_with_the_path_quoted(
    tmp_path: Path, run_id: str
) -> None:
    outdated = tmp_path / "with space" / "outdated.sqlite3"
    outdated.parent.mkdir()
    asyncio.run(
        query_sqlite(outdated, f"PRAGMA user_version = {UNWRITTEN_SCHEMA_VERSION}")
    )

    async def scenario() -> None:
        store = SQLiteStore(outdated)
        try:
            with pytest.raises(StoreSchemaOutdated) as refusal:
                await store.load(DEFAULT_TENANT, run_id)
        finally:
            await store.close()
        assert refusal.value.command == f"hawser-agents-migrate --sqlite '{outdated}'"

    asyncio.run(scenario())


def test_sqlite_durability_pragmas(sqlite_path: Path) -> None:
    with closing(sqlite_store.connect_durable(str(sqlite_path))) as connection:
        pragmas = {
            name: connection.execute(f"PRAGMA {name}").fetchone()[0]
            for name in ("journal_mode", "synchronous", "busy_timeout")
        }

    assert pragmas == {"journal_mode": "wal", "synchronous": 2, "busy_timeout": 5000}


def test_sqlite_locked_is_store_unavailable(sqlite_path: Path) -> None:
    run_ids = (uuid.uuid4().hex, uuid.uuid4().hex)

    async def scenario() -> None:
        async with open_sqlite_stores(sqlite_path) as (store, _):
            for run_id in run_ids:
                await store.create(
                    DEFAULT_TENANT,
                    run_id,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            lock_holder = sqlite3.connect(sqlite_path, isolation_level=None)
            with closing(lock_holder):
                lock_holder.execute("BEGIN IMMEDIATE")
                outcomes = await asyncio.gather(
                    *(
                        store.append(
                            DEFAULT_TENANT, run_id, 1, 3, (NEXT_ENTRY,), closes=False
                        )
                        for run_id in run_ids
                    ),
                    return_exceptions=True,
                )
                lock_holder.execute("ROLLBACK")
            for run_id, outcome in zip(run_ids, outcomes, strict=True):
                assert isinstance(outcome, StoreUnavailable)
                assert re.search(f"append.*{run_id}", str(outcome))
                assert await store.load(DEFAULT_TENANT, run_id) == open_journal(
                    ENTRIES, 1
                )

    asyncio.run(scenario())


def entry_of_utf8_bytes(size_bytes: int) -> str:
    two_byte_char_count, odd_byte = divmod(size_bytes, 2)
    return "é" * two_byte_char_count + "x" * odd_byte


def count_append_commits(
    sqlite_path: Path, monkeypatch: pytest.MonkeyPatch, appended: list[str]
) -> int:
    statements = trace_sqlite_statements(monkeypatch)
    run_ids = [uuid.uuid4().hex for _ in appended]

    async def scenario() -> int:
        store = SQLiteStore(sqlite_path)
        try:
            for run_id in run_ids:
                await store.create(
                    DEFAULT_TENANT,
                    run_id,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            statements.clear()
            await asyncio.wait_for(
                asyncio.gather(
                    *(
                        store.append(
                            DEFAULT_TENANT,
                            run_id,
                            1,
                            len(ENTRIES),
                            (entry,),
                            closes=True,
                        )
                        for run_id, entry in zip(run_ids, appended, strict=True)
                    )
                ),
                APPEND_TIMEOUT_S,
            )
            append_commits = statements.count("COMMIT")
            for run_id, entry in zip(run_ids, appended, strict=True):
                assert await store.load(DEFAULT_TENANT, run_id) == Journal(
                    (*ENTRIES, entry), 1, JOURNAL_VERSION, closed=True, parent=None
                )
            return append_commits
        finally:
            await store.close()

    return asyncio.run(scenario())


def test_sqlite_concurrent_appends_share_commits_up_to_count_cap(
    sqlite_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    appended = [NEXT_ENTRY] * (2 * sqlite_store.MAX_APPENDS_PER_COMMIT + 1)

    assert count_append_commits(sqlite_path, monkeypatch, appended) == 3


def test_sqlite_concurrent_appends_share_commits_up_to_byte_cap(
    sqlite_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cap = sqlite_store.MAX_ENTRY_BYTES_PER_COMMIT
    half_cap = entry_of_utf8_bytes(cap // 2)
    appended = [entry_of_utf8_bytes(cap + 2), half_cap, half_cap, half_cap]

    assert count_append_commits(sqlite_path, monkeypatch, appended) == 3


def test_sqlite_failed_commit_acknowledges_no_append(
    sqlite_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    denied_transaction_operations: set[str] = set()
    connect_durable = sqlite_store.connect_durable

    def authorize(action: int, operation: str | None, *_: str | None) -> int:
        if (
            action == sqlite3.SQLITE_TRANSACTION
            and operation in denied_transaction_operations
        ):
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def connect_with_authorizer(path: str) -> sqlite3.Connection:
        connection = connect_durable(path)
        connection.set_authorizer(authorize)
        return connection

    monkeypatch.setattr(sqlite_store, "connect_durable", connect_with_authorizer)
    run_ids = (uuid.uuid4().hex, uuid.uuid4().hex)

    async def scenario() -> None:
        async with open_sqlite_stores(sqlite_path) as (seeding, appending):
            for run_id in run_ids:
                await seeding.create(
                    DEFAULT_TENANT,
                    run_id,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            denied_transaction_operations.add("COMMIT")
            outcomes = await asyncio.gather(
                *(
                    appending.append(
                        DEFAULT_TENANT,
                        run_id,
                        1,
                        len(ENTRIES),
                        (NEXT_ENTRY,),
                        closes=False,
                    )
                    for run_id in run_ids
                ),
                return_exceptions=True,
            )
            denied_transaction_operations.clear()
            for run_id, outcome in zip(run_ids, outcomes, strict=True):
                assert isinstance(outcome, sqlite3.DatabaseError)
                assert "not authorized" in str(outcome)
                assert await appending.load(DEFAULT_TENANT, run_id) == open_journal(
                    ENTRIES, 1
                )

    asyncio.run(scenario())


def test_sqlite_append_failure_stays_with_its_run(sqlite_path: Path) -> None:
    corrupt, stale, accepted = (uuid.uuid4().hex for _ in range(3))
    orphan_row = (
        "INSERT INTO hawser_agents_entries VALUES "
        f"('{DEFAULT_TENANT}', '{corrupt}', {len(ENTRIES)}, 'orphan')"
    )
    next_seq_of_corrupt = (
        f"SELECT next_seq FROM hawser_agents_runs WHERE run_id = '{corrupt}'"
    )

    async def scenario() -> None:
        async with open_sqlite_stores(sqlite_path) as (store, _):
            for run_id in (corrupt, stale, accepted):
                await store.create(
                    DEFAULT_TENANT,
                    run_id,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            await query_sqlite(sqlite_path, orphan_row)
            outcomes = await asyncio.gather(
                store.append(
                    DEFAULT_TENANT,
                    corrupt,
                    1,
                    len(ENTRIES),
                    (NEXT_ENTRY,),
                    closes=False,
                ),
                store.append(
                    DEFAULT_TENANT,
                    stale,
                    1,
                    len(ENTRIES) - 1,
                    (NEXT_ENTRY,),
                    closes=False,
                ),
                store.append(
                    DEFAULT_TENANT,
                    accepted,
                    1,
                    len(ENTRIES),
                    (NEXT_ENTRY,),
                    closes=False,
                ),
                return_exceptions=True,
            )
            assert isinstance(outcomes[0], sqlite3.IntegrityError)
            assert isinstance(outcomes[1], RunConflict)
            assert outcomes[2] is None
            assert await query_sqlite(sqlite_path, next_seq_of_corrupt) == [
                (len(ENTRIES),)
            ]
            assert await store.load(DEFAULT_TENANT, stale) == open_journal(ENTRIES, 1)
            assert await store.load(DEFAULT_TENANT, accepted) == open_journal(
                (*ENTRIES, NEXT_ENTRY), 1
            )

    asyncio.run(scenario())


def test_sqlite_close_commits_in_flight_append_and_releases_file(
    sqlite_path: Path, run_id: str
) -> None:
    async def scenario() -> None:
        store = SQLiteStore(sqlite_path)
        await store.create(
            DEFAULT_TENANT, run_id, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
        )
        appending = asyncio.create_task(
            store.append(
                DEFAULT_TENANT, run_id, 1, len(ENTRIES), (NEXT_ENTRY,), closes=False
            )
        )
        await asyncio.sleep(0)
        await store.close()
        await appending

    asyncio.run(scenario())

    assert not sqlite_path.with_name(f"{sqlite_path.name}-wal").exists()
    rows = asyncio.run(
        query_sqlite(sqlite_path, "SELECT count(*) FROM hawser_agents_entries")
    )
    assert rows == [(len(ENTRIES) + 1,)]


def test_sqlite_append_after_close_fails_fast_without_unretrieved_task_error(
    sqlite_path: Path, run_id: str, caplog: pytest.LogCaptureFixture
) -> None:
    async def scenario() -> None:
        store = SQLiteStore(sqlite_path)
        await store.create(
            DEFAULT_TENANT, run_id, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
        )
        await store.close()
        with pytest.raises(RuntimeError, match="shutdown"):
            await asyncio.wait_for(
                store.append(
                    DEFAULT_TENANT, run_id, 1, len(ENTRIES), (NEXT_ENTRY,), closes=False
                ),
                APPEND_TIMEOUT_S,
            )

    asyncio.run(scenario())
    gc.collect()

    asyncio_errors = [
        record.getMessage() for record in caplog.records if record.name == "asyncio"
    ]
    assert asyncio_errors == []


def test_sqlite_cancelled_append_does_not_stall_later_appends(
    sqlite_path: Path,
) -> None:
    abandoning, waiting = uuid.uuid4().hex, uuid.uuid4().hex

    async def scenario() -> None:
        async with open_sqlite_stores(sqlite_path) as (store, _):
            for run_id in (abandoning, waiting):
                await store.create(
                    DEFAULT_TENANT,
                    run_id,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            abandoned = asyncio.create_task(
                store.append(
                    DEFAULT_TENANT,
                    abandoning,
                    1,
                    len(ENTRIES),
                    (NEXT_ENTRY,),
                    closes=False,
                )
            )
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            abandoned.cancel()
            await asyncio.wait_for(
                store.append(
                    DEFAULT_TENANT,
                    waiting,
                    1,
                    len(ENTRIES),
                    (NEXT_ENTRY,),
                    closes=False,
                ),
                APPEND_TIMEOUT_S,
            )
            assert await store.load(DEFAULT_TENANT, waiting) == open_journal(
                (*ENTRIES, NEXT_ENTRY), 1
            )

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("errorcode", "transient"),
    [
        (sqlite3.SQLITE_BUSY, True),
        (sqlite3.SQLITE_BUSY_SNAPSHOT, True),
        (sqlite3.SQLITE_IOERR_FSYNC, True),
        (sqlite3.SQLITE_ERROR, False),
    ],
    ids=["busy", "busy-extended", "io", "sql-logic"],
)
def test_sqlite_transient_failures(errorcode: int, transient: bool) -> None:
    error = sqlite3.OperationalError("synthetic")
    error.sqlite_errorcode = errorcode

    assert sqlite_store.is_transient(error) is transient


def role_dsn(dsn: str, role: str) -> str:
    address = urlsplit(dsn)
    server = address.netloc.rpartition("@")[2]
    return address._replace(netloc=f"{role}@{server}").geturl()


@asynccontextmanager
async def pool_of_non_durable_role(dsn: str) -> AsyncIterator[asyncpg.Pool]:
    role = f"{TEST_ROLE_PREFIX}{uuid.uuid4().hex}"
    await run_on_server(dsn, f'CREATE ROLE "{role}" LOGIN')
    try:
        await run_on_server(
            dsn,
            f'GRANT ALL ON SCHEMA public TO "{role}"; '
            f'ALTER ROLE "{role}" SET synchronous_commit = {NON_DURABLE_COMMIT}',
        )
        async with open_postgres_pool(role_dsn(dsn, role)) as pool:
            yield pool
    finally:
        await run_on_server(dsn, f'DROP OWNED BY "{role}"; DROP ROLE "{role}"')


@asynccontextmanager
async def pool_of_non_durable_database(dsn: str) -> AsyncIterator[asyncpg.Pool]:
    database = urlsplit(dsn).path.removeprefix("/")
    await run_on_server(
        dsn,
        f'ALTER DATABASE "{database}" SET synchronous_commit = {NON_DURABLE_COMMIT}',
    )
    async with open_postgres_pool(dsn) as pool:
        yield pool


def pool_with_non_durable_startup(
    dsn: str,
) -> AbstractAsyncContextManager[asyncpg.Pool]:
    return open_postgres_pool(dsn, synchronous_commit=NON_DURABLE_COMMIT)


async def make_session_non_durable(connection: asyncpg.Connection) -> None:
    await connection.execute(f"SET synchronous_commit = {NON_DURABLE_COMMIT}")


@asynccontextmanager
async def pool_of_one_non_durable_session(dsn: str) -> AsyncIterator[asyncpg.Pool]:
    pool = await asyncpg.create_pool(
        dsn, min_size=1, max_size=1, setup=make_session_non_durable
    )
    try:
        yield pool
    finally:
        await pool.close()


NON_DURABLE_SOURCES: Mapping[str, PoolSource] = {
    "role": pool_of_non_durable_role,
    "database": pool_of_non_durable_database,
    "startup": pool_with_non_durable_startup,
    "session": pool_of_one_non_durable_session,
}


async def settings_seen_at_commit(superuser_dsn: str) -> set[object]:
    rows = await query_postgres(superuser_dsn, SETTINGS_SEEN_AT_COMMIT)
    return {setting for (setting,) in rows}


async def settings_seen_committing(
    superuser_dsn: str, write: Callable[[], Awaitable[object]]
) -> set[object]:
    await run_on_server(superuser_dsn, FORGET_SETTINGS_SEEN_AT_COMMIT)
    await write()
    return await settings_seen_at_commit(superuser_dsn)


@pytest.mark.parametrize(
    "source", NON_DURABLE_SOURCES.values(), ids=NON_DURABLE_SOURCES.keys()
)
def test_postgres_forces_durable_commit(
    bare_database_dsn: str, source: PoolSource
) -> None:
    run_a, run_b = "run-a", "run-b"

    async def scenario() -> dict[str, set[object]]:
        async with source(bare_database_dsn) as pool:
            store = PostgresStore(pool)
            await store.create_schema()
            await run_on_server(bare_database_dsn, OBSERVE_SETTING_AT_COMMIT)
            writes: dict[str, Callable[[], Awaitable[object]]] = {
                "create": lambda: store.create(
                    DEFAULT_TENANT,
                    run_a,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                ),
                "control": lambda: pool.execute(TOUCH_RUN_OUTSIDE_STORE, run_a),
                "claim": lambda: store.claim(DEFAULT_TENANT, run_a, 1, len(ENTRIES)),
                "append": lambda: store.append(
                    DEFAULT_TENANT, run_a, 2, len(ENTRIES), (NEXT_ENTRY,), closes=False
                ),
                "closing append": lambda: store.append(
                    DEFAULT_TENANT,
                    run_a,
                    2,
                    len(ENTRIES) + 1,
                    (NEXT_ENTRY,),
                    closes=True,
                ),
                "delete_tree": lambda: store.delete_tree(DEFAULT_TENANT, run_a),
                "closed create": lambda: store.create(
                    DEFAULT_TENANT,
                    run_b,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=True,
                    parent=None,
                ),
                "purge_closed": lambda: store.purge_closed(
                    DEFAULT_TENANT, FAR_FUTURE_CUTOFF_MS, None, PURGE_PAGE
                ),
            }
            return {
                step: await settings_seen_committing(bare_database_dsn, write)
                for step, write in writes.items()
            }

    assert asyncio.run(scenario()) == {
        "create": {DURABLE_COMMIT},
        "control": {NON_DURABLE_COMMIT},
        "claim": {DURABLE_COMMIT},
        "append": {DURABLE_COMMIT},
        "closing append": {DURABLE_COMMIT},
        "delete_tree": {DURABLE_COMMIT},
        "closed create": {DURABLE_COMMIT},
        "purge_closed": {DURABLE_COMMIT},
    }


def test_postgres_keeps_synchronous_commit_local(
    bare_database_dsn: str, run_id: str
) -> None:
    async def scenario() -> set[object]:
        async with open_postgres_pool(
            bare_database_dsn, synchronous_commit=LOCAL_FLUSH_COMMIT
        ) as pool:
            store = PostgresStore(pool)
            await store.create_schema()
            await run_on_server(bare_database_dsn, OBSERVE_SETTING_AT_COMMIT)
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            await store.append(
                DEFAULT_TENANT, run_id, 1, len(ENTRIES), (NEXT_ENTRY,), closes=False
            )
        return await settings_seen_at_commit(bare_database_dsn)

    assert asyncio.run(scenario()) == {LOCAL_FLUSH_COMMIT}


def test_postgres_misconfiguration_is_reported_once_instead_of_retried(
    bare_database_dsn: str, run_id: str
) -> None:
    async def scenario() -> None:
        async with open_postgres_pool(
            bare_database_dsn, default_transaction_isolation="serializable"
        ) as pool:
            recording = RecordingPool(pool)
            calls = StoreCalls(PostgresStore(recording), instant, DEFAULT_TENANT)
            with pytest.raises(
                StoreMisconfigured, match="default_transaction_isolation"
            ):
                await calls.load(run_id)
        assert recording.calls.count(postgres_store.SHOW_SESSION_DEFAULTS) == 1

    asyncio.run(scenario())


def test_create_schema_from_two_processes_at_once_writes_one_schema(
    tmp_path: Path,
) -> None:
    for round_number in range(SCHEMA_RACE_ROUNDS):
        database = tmp_path / f"race-{round_number}.sqlite3"
        children = [
            subprocess.Popen(
                [sys.executable, "-c", CREATE_SCHEMA_ON_SIGNAL, str(database)],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for _ in range(CONCURRENT_SCHEMA_CALLERS_ACROSS_PROCESSES)
        ]
        for child in children:
            assert child.stdout is not None
            assert child.stdout.readline().strip() == READY_SIGNAL
        for child in children:
            assert child.stdin is not None
            child.stdin.write("go\n")
            child.stdin.flush()
        for child in children:
            _, errors = child.communicate(timeout=PROCESS_TIMEOUT_S)
            assert child.returncode == 0, errors
        assert asyncio.run(query_sqlite(database, SCHEMA_VERSION["sqlite"])) == [
            (CURRENT_SCHEMA_VERSION,)
        ]


def test_postgres_entry_column_is_text(isolated_postgres_dsn: str) -> None:
    select_entry_column_type = (
        "SELECT data_type FROM information_schema.columns "
        "WHERE table_schema = current_schema() "
        "AND table_name = 'hawser_agents_entries' AND column_name = 'entry'"
    )

    async def scenario() -> None:
        async with open_postgres_pool(isolated_postgres_dsn) as pool:
            await PostgresStore(pool).create_schema()
            column_types = await pool.fetch(select_entry_column_type)
        assert [tuple(column_type) for column_type in column_types] == [("text",)]

    asyncio.run(scenario())


def test_create_schema_concurrent_one_marker_row(postgres_dsn: str) -> None:
    async def race_on_fresh_schema() -> None:
        dsn = await in_fresh_postgres_schema(postgres_dsn)
        async with open_postgres_pool(dsn, size=CONCURRENT_SCHEMA_CALLERS) as pool:
            callers = (
                PostgresStore(pool).create_schema()
                for _ in range(CONCURRENT_SCHEMA_CALLERS)
            )
            await asyncio.gather(*callers)
            markers = await pool.fetch(SCHEMA_VERSION["postgres"])
            assert [tuple(marker) for marker in markers] == [(CURRENT_SCHEMA_VERSION,)]
            created = PostgresStore(pool).create(
                DEFAULT_TENANT,
                uuid.uuid4().hex,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            assert await created == 1

    async def scenario() -> None:
        for _ in range(SCHEMA_RACE_ROUNDS):
            await race_on_fresh_schema()

    asyncio.run(scenario())


def test_postgres_hot_writes_add_no_statement(
    bare_database_dsn: str, run_id: str
) -> None:
    async def scenario() -> None:
        async with open_postgres_pool(bare_database_dsn) as pool:
            recording = RecordingPool(pool)
            store = PostgresStore(recording)
            await store.create_schema()

            async def statements_of(
                write: Callable[[], Awaitable[object]],
            ) -> list[str]:
                start = len(recording.calls)
                await write()
                return recording.calls[start:]

            assert await statements_of(
                lambda: store.create(
                    DEFAULT_TENANT,
                    run_id,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=CHILD_OF_EFFECT_7,
                )
            ) == [postgres_store.CREATE_RUN]
            assert await statements_of(
                lambda: store.claim(DEFAULT_TENANT, run_id, 1, len(ENTRIES))
            ) == [postgres_store.CLAIM_RUN]
            assert await statements_of(
                lambda: store.append(
                    DEFAULT_TENANT, run_id, 2, len(ENTRIES), (NEXT_ENTRY,), closes=True
                )
            ) == [postgres_store.APPEND_ENTRIES]
            deleting = await statements_of(
                lambda: store.delete_tree(DEFAULT_TENANT, run_id)
            )
            purging = await statements_of(
                lambda: store.purge_closed(
                    DEFAULT_TENANT, FAR_FUTURE_CUTOFF_MS, None, PURGE_PAGE
                )
            )
            assert deleting[0] == postgres_store.FORCE_DURABLE_COMMIT
            assert purging[0] == postgres_store.FORCE_DURABLE_COMMIT
            assert recording.calls.count(postgres_store.SHOW_SESSION_DEFAULTS) == 1

    asyncio.run(scenario())


def test_postgres_unreachable_server_is_store_unavailable(run_id: str) -> None:
    async def scenario() -> None:
        pool = await asyncpg.create_pool(UNREACHABLE_DSN, min_size=0, max_size=1)
        try:
            with pytest.raises(StoreUnavailable, match=f"load.*{run_id}"):
                await PostgresStore(pool).load(DEFAULT_TENANT, run_id)
        finally:
            await pool.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("error", "transient"),
    [
        (ConnectionResetError(), True),
        (TimeoutError(), True),
        (asyncpg.ConnectionDoesNotExistError("closed mid-operation"), True),
        (asyncpg.AdminShutdownError("server shutting down"), True),
        (asyncpg.UniqueViolationError("duplicate key"), False),
        (asyncpg.InterfaceError("driver misuse"), False),
    ],
    ids=["reset", "timeout", "class-08", "57P01", "constraint", "no-sqlstate"],
)
def test_postgres_transient_failures(error: Exception, transient: bool) -> None:
    assert postgres_store.is_transient(error) is transient
