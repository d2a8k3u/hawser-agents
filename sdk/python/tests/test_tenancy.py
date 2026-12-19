import asyncio
import json
import sqlite3
import subprocess
import sys
import uuid
from collections.abc import Callable, Coroutine, Mapping, Sequence
from pathlib import Path
from typing import Any, cast

import asyncpg
import pytest
from agent_harness import APPROVAL_CALL_ID, APPROVAL_TASK, ONE_TOOL_TASK
from cap_race_child import ACCEPTED, READY, REJECTED, Race
from crash_child import (
    MODEL,
    USER_INPUT,
    build_agent,
    deterministic_providers,
    executed_keys,
    recorded_tools,
)
from fake_provider import FakeProvider
from store_harness import (
    ENTRIES,
    JOURNAL_TABLES,
    JOURNAL_VERSION,
    NEXT_ENTRY,
    STORE_OPERATIONS,
    DurableBackend,
    OpenStores,
    StoreOperation,
    open_journal,
    open_postgres_pool,
    open_postgres_stores,
)
from tracing_harness import captured_logs, recording_tracer

from hawser_agents import Agent, InvalidTenant, RunNotFound, RunResult
from hawser_agents.errors import RunConflict, StoreUnavailable, TenantRunCap
from hawser_agents.stores import (
    InMemoryStore,
    Journal,
    Parent,
    PostgresStore,
    SQLiteStore,
    Store,
)
from hawser_agents.stores import postgres as postgres_store

TENANT_A = "tenant-a"
TENANT_B = "tenant-b"
RACE_CAP = 10
RACE_CREATES_PER_PROCESS = 10
RACE_PROCESSES = 2
RACE_TIMEOUT_S = 60
LARGEST_CAP = 2**31 - 1
LOCK_WAIT_S = 5
LOCK_POLL_INTERVAL_S = 0.01
HOLD_RUN_ROW = """
UPDATE hawser_agents_runs SET epoch = epoch WHERE tenant = $1 AND run_id = $2
"""
HOLD_TENANT_ROW = "SELECT 1 FROM hawser_agents_tenants WHERE tenant = $1 FOR UPDATE"
TAKE_RUN_ROW_NOW = """
SELECT 1 FROM hawser_agents_runs WHERE tenant = $1 AND run_id = $2 FOR UPDATE NOWAIT
"""
LOCK_WAITERS = """
SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database() AND wait_event_type = 'Lock'
"""
SAME_ID_CREATORS = 8
INITIAL_EPOCH = 1
NON_READ_COMMITTED_ISOLATIONS = ["repeatable read", "serializable"]
COUNT_OPEN_RUNS = "SELECT open_runs FROM hawser_agents_tenants WHERE tenant = $1"
COUNT_ALL_ROWS = """
SELECT (SELECT count(*) FROM hawser_agents_runs)
     + (SELECT count(*) FROM hawser_agents_entries)
     + (SELECT count(*) FROM hawser_agents_tenants)
"""
RUNS_TABLE_EXISTS = "SELECT to_regclass('hawser_agents_runs') IS NOT NULL"
RACE_CHILD = Path(__file__).with_name("cap_race_child.py")
UNUSED_POOL = cast(postgres_store.Pool, None)
UNVALIDATED_STORES: Mapping[str, Callable[[Any], object]] = {
    "memory": lambda cap: InMemoryStore(tenant_run_cap=cap),
    "sqlite": lambda cap: SQLiteStore("unopened.sqlite3", tenant_run_cap=cap),
    "postgres": lambda cap: PostgresStore(UNUSED_POOL, tenant_run_cap=cap),
}


ABSENT_RUN = "absent-run"
INVALID_TENANTS = {"empty": "", "too_long": "t" * 129, "slash": "a/b"}
TenantCall = Callable[[Agent, str, str], Coroutine[Any, Any, RunResult]]
TENANT_CALLS: Mapping[str, TenantCall] = {
    "run": lambda agent, run_id, tenant: agent.run(
        USER_INPUT, run_id=run_id, tenant=tenant
    ),
    "resume": lambda agent, run_id, tenant: agent.resume(run_id, tenant=tenant),
    "approve": lambda agent, run_id, tenant: agent.approve(
        run_id, APPROVAL_CALL_ID, tenant=tenant
    ),
    "deny": lambda agent, run_id, tenant: agent.deny(
        run_id, APPROVAL_CALL_ID, tenant=tenant
    ),
    "get": lambda agent, run_id, tenant: agent.get(run_id, tenant=tenant),
    "close_run": lambda agent, run_id, tenant: agent.close_run(run_id, tenant=tenant),
}
RUN_LOOKUPS = {name: call for name, call in TENANT_CALLS.items() if name != "run"}


def new_run_ids(count: int) -> list[str]:
    return [uuid.uuid4().hex for _ in range(count)]


class CallRecordingStore:
    def __init__(self) -> None:
        self._store = InMemoryStore()
        self.calls: list[str] = []

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        self.calls.append("create")
        return await self._store.create(
            tenant, run_id, entries, journal_version, closes, parent
        )

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        self.calls.append("load")
        return await self._store.load(tenant, run_id)

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        self.calls.append("claim")
        return await self._store.claim(tenant, run_id, epoch, length)

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        self.calls.append("append")
        await self._store.append(tenant, run_id, epoch, seq, entries, closes)


def approval_agent(store: Store, provider_url: str, executions: Path) -> Agent:
    return build_agent(store, provider_url, recorded_tools(executions))


@pytest.mark.parametrize("tenant", INVALID_TENANTS.values(), ids=INVALID_TENANTS.keys())
@pytest.mark.parametrize("call", TENANT_CALLS.values(), ids=TENANT_CALLS.keys())
def test_invalid_tenant_zero_effects(
    call: TenantCall, tenant: str, run_id: str, tmp_path: Path
) -> None:
    store = CallRecordingStore()

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        agent = approval_agent(store, fake.url, tmp_path)
        with pytest.raises(InvalidTenant, match="^tenant: must be 1 to 128 characters"):
            asyncio.run(call(agent, run_id, tenant))
        requests = len(fake.requests)

    assert (store.calls, requests) == ([], 0)


@pytest.mark.parametrize("call", RUN_LOOKUPS.values(), ids=RUN_LOOKUPS.keys())
def test_cross_tenant_equals_not_found(
    open_stores: OpenStores, call: TenantCall, run_id: str, tmp_path: Path
) -> None:
    async def scenario(provider_url: str) -> tuple[RunNotFound, RunNotFound]:
        async with open_stores() as (store, _):
            agent = approval_agent(store, provider_url, tmp_path)
            await agent.run(USER_INPUT, run_id=run_id, tenant=TENANT_A)
            suspended = await store.load(TENANT_A, run_id)
            with pytest.raises(RunNotFound) as foreign:
                await call(agent, run_id, TENANT_B)
            with pytest.raises(RunNotFound) as absent:
                await call(agent, ABSENT_RUN, TENANT_A)
            assert await store.load(TENANT_A, run_id) == suspended
            assert await store.load(TENANT_B, run_id) is None
            return foreign.value, absent.value

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        foreign, absent = asyncio.run(scenario(fake.url))

    assert type(foreign) is type(absent) is RunNotFound
    assert str(foreign).replace(run_id, ABSENT_RUN) == str(absent)


def test_same_run_id_in_two_tenants_gets_distinct_tool_keys(
    run_id: str, tmp_path: Path
) -> None:
    executions = tmp_path / "executions"

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        agent = build_agent(InMemoryStore(), fake.url, recorded_tools(executions))
        for tenant in (TENANT_A, TENANT_B):
            asyncio.run(agent.run(USER_INPUT, run_id=run_id, tenant=tenant))

    assert executed_keys(executions) == [
        f"{TENANT_A}/{run_id}/3",
        f"{TENANT_B}/{run_id}/3",
    ]


def test_version_1_run_journal_has_tenant_and_v1(run_id: str, tmp_path: Path) -> None:
    store = InMemoryStore()

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        agent = approval_agent(store, fake.url, tmp_path)
        result = asyncio.run(agent.run(USER_INPUT, run_id=run_id, tenant=TENANT_A))

    journal = asyncio.run(store.load(TENANT_A, run_id))
    assert journal is not None
    entries = [json.loads(entry) for entry in journal.entries]
    assert [entry.get("v") for entry in entries] == [1] * len(entries)
    assert (entries[0]["type"], entries[0]["tenant"]) == ("run_started", TENANT_A)
    assert (journal.journal_version, result.journal_version) == (1, 1)


def test_tenant_run_cap_typed_before_write(run_id: str, tmp_path: Path) -> None:
    store = InMemoryStore(tenant_run_cap=1)
    waiting = f"{run_id}-waiting"

    async def scenario(provider_url: str) -> RunResult:
        agent = approval_agent(store, provider_url, tmp_path)
        await agent.run(USER_INPUT, run_id=run_id, tenant=TENANT_A)
        with pytest.raises(TenantRunCap):
            await agent.run(USER_INPUT, run_id=waiting, tenant=TENANT_A)
        assert await store.load(TENANT_A, waiting) is None
        other_tenant = await agent.run(USER_INPUT, run_id=waiting, tenant=TENANT_B)
        assert other_tenant.status == "suspended"
        await agent.approve(run_id, APPROVAL_CALL_ID, tenant=TENANT_A)
        return await agent.run(USER_INPUT, run_id=waiting, tenant=TENANT_A)

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        after_slot_freed = asyncio.run(scenario(fake.url))

    assert after_slot_freed.status == "suspended"


def test_every_span_and_log_has_tenant(run_id: str, tmp_path: Path) -> None:
    tracer, exporter = recording_tracer()
    closed_run = f"{run_id}-closed"

    async def scenario(agent: Agent) -> None:
        await agent.run(USER_INPUT, run_id=run_id, tenant=TENANT_A)
        await agent.approve(run_id, APPROVAL_CALL_ID, tenant=TENANT_A)
        await agent.run(USER_INPUT, run_id=closed_run, tenant=TENANT_A)
        await agent.close_run(closed_run, tenant=TENANT_A)
        with pytest.raises(RunNotFound):
            await agent.get(ABSENT_RUN, tenant=TENANT_A)

    with (
        captured_logs() as records,
        FakeProvider((), reply_to=APPROVAL_TASK) as fake,
    ):
        agent = Agent(
            "assistant",
            MODEL,
            tools=recorded_tools(tmp_path),
            providers=deterministic_providers(fake.url, asyncio.sleep),
            tracer=tracer,
        )
        asyncio.run(scenario(agent))

    spans = exporter.get_finished_spans()
    assert {span.name.split()[0] for span in spans} == {
        "invoke_agent",
        "chat",
        "execute_tool",
    }
    assert [
        dict(span.attributes or {}).get("hawser_agents.tenant") for span in spans
    ] == [TENANT_A] * len(spans)
    assert records
    assert [record.__dict__.get("tenant") for record in records] == [TENANT_A] * len(
        records
    )


def test_store_contract_tenant_scoped(open_stores: OpenStores, run_id: str) -> None:
    async def scenario() -> None:
        async with open_stores() as (store, _):
            await store.create(
                TENANT_A, run_id, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            assert await store.load(TENANT_B, run_id) is None
            with pytest.raises(RunConflict, match=f"claim.*{run_id}"):
                await store.claim(TENANT_B, run_id, 1, len(ENTRIES))
            with pytest.raises(RunConflict, match=f"append.*{run_id}"):
                await store.append(
                    TENANT_B, run_id, 1, len(ENTRIES), (NEXT_ENTRY,), closes=True
                )
            await store.create(
                TENANT_B,
                run_id,
                ENTRIES[:1],
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            assert await store.load(TENANT_A, run_id) == open_journal(ENTRIES, 1)
            assert await store.load(TENANT_B, run_id) == open_journal(ENTRIES[:1], 1)

    asyncio.run(scenario())


def test_child_run_takes_a_tenant_slot_and_stays_in_its_tenant(
    open_stores: OpenStores,
) -> None:
    parent_run, child_run = new_run_ids(2)
    link = Parent(parent_run, 0)

    async def scenario() -> None:
        async with open_stores(tenant_run_cap=1) as (store, _):
            await store.create(
                TENANT_A,
                parent_run,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            with pytest.raises(TenantRunCap):
                await store.create(
                    TENANT_A, child_run, ENTRIES, JOURNAL_VERSION, False, link
                )
            await store.append(
                TENANT_A, parent_run, 1, len(ENTRIES), (NEXT_ENTRY,), closes=True
            )
            await store.create(
                TENANT_A, child_run, ENTRIES, JOURNAL_VERSION, False, link
            )
            assert await store.load(TENANT_B, child_run) is None

    asyncio.run(scenario())


def test_key_columns_hold_tenant(durable: DurableBackend, run_id: str) -> None:
    select_tenants = (
        "SELECT tenant FROM hawser_agents_runs "
        "UNION ALL SELECT tenant FROM hawser_agents_entries "
        "UNION ALL SELECT tenant FROM hawser_agents_tenants"
    )

    async def scenario() -> None:
        async with durable.open_stores() as (store, _):
            await store.create(
                TENANT_A, run_id, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            tenants = await durable.query(select_tenants)
            assert tenants == [(TENANT_A,)] * (1 + len(ENTRIES) + 1)

    asyncio.run(scenario())


def test_cap_rejects_n_plus_one_before_any_write(open_stores: OpenStores) -> None:
    first, second, over_cap = new_run_ids(3)

    async def scenario() -> None:
        async with open_stores(tenant_run_cap=2) as (store, _):
            await store.create(
                TENANT_A, first, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            with pytest.raises(RunConflict):
                await store.create(
                    TENANT_A, first, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
                )
            await store.create(
                TENANT_A, second, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            with pytest.raises(TenantRunCap, match=TENANT_A):
                await store.create(
                    TENANT_A,
                    over_cap,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            assert await store.load(TENANT_A, over_cap) is None
            assert (
                await store.create(
                    TENANT_B,
                    over_cap,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
                == 1
            )

    asyncio.run(scenario())


def test_existing_run_conflicts_even_at_cap(
    open_stores: OpenStores, run_id: str
) -> None:
    async def scenario() -> None:
        async with open_stores(tenant_run_cap=1) as (store, _):
            await store.create(
                TENANT_A, run_id, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            with pytest.raises(RunConflict, match=f"create.*{run_id}"):
                await store.create(
                    TENANT_A,
                    run_id,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )

    asyncio.run(scenario())


def test_postgres_duplicate_create_conflicts_while_an_append_holds_the_run(
    isolated_postgres_dsn: str, run_id: str
) -> None:
    async def scenario() -> None:
        async with open_postgres_stores(isolated_postgres_dsn) as (store, _):
            await store.create(
                TENANT_A, run_id, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            appending = await asyncpg.connect(isolated_postgres_dsn)
            try:
                async with appending.transaction():
                    await appending.execute(HOLD_RUN_ROW, TENANT_A, run_id)
                    with pytest.raises(RunConflict, match=f"create.*{run_id}"):
                        await asyncio.wait_for(
                            store.create(
                                TENANT_A,
                                run_id,
                                ENTRIES,
                                JOURNAL_VERSION,
                                closes=False,
                                parent=None,
                            ),
                            LOCK_WAIT_S,
                        )
            finally:
                await appending.close()

    asyncio.run(scenario())


def test_postgres_closing_append_locks_the_tenant_before_the_run(
    isolated_postgres_dsn: str, run_id: str
) -> None:
    async def scenario() -> None:
        async with open_postgres_stores(isolated_postgres_dsn) as (store, _):
            await store.create(
                TENANT_A, run_id, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            creating = await asyncpg.connect(isolated_postgres_dsn)
            observing = await asyncpg.connect(isolated_postgres_dsn)
            try:
                async with creating.transaction():
                    await creating.execute(HOLD_TENANT_ROW, TENANT_A)
                    closing = asyncio.create_task(
                        store.append(
                            TENANT_A,
                            run_id,
                            1,
                            len(ENTRIES),
                            (NEXT_ENTRY,),
                            closes=True,
                        )
                    )
                    try:
                        async with asyncio.timeout(LOCK_WAIT_S):
                            while not await observing.fetchval(LOCK_WAITERS):
                                await asyncio.sleep(LOCK_POLL_INTERVAL_S)
                        async with observing.transaction():
                            await observing.execute(TAKE_RUN_ROW_NOW, TENANT_A, run_id)
                    except BaseException:
                        closing.cancel()
                        raise
                await closing
            finally:
                await creating.close()
                await observing.close()
            closed = await store.load(TENANT_A, run_id)
            assert closed is not None and closed.closed

    asyncio.run(scenario())


def test_postgres_same_id_creates_one_wins_and_takes_one_slot(
    isolated_postgres_dsn: str, run_id: str
) -> None:
    async def scenario() -> None:
        async with open_postgres_pool(
            isolated_postgres_dsn, size=SAME_ID_CREATORS
        ) as pool:
            store = PostgresStore(pool)
            await store.create_schema()
            outcomes = await asyncio.gather(
                *(
                    store.create(
                        TENANT_A,
                        run_id,
                        ENTRIES,
                        JOURNAL_VERSION,
                        closes=False,
                        parent=None,
                    )
                    for _ in range(SAME_ID_CREATORS)
                ),
                return_exceptions=True,
            )
            conflicts = [o for o in outcomes if isinstance(o, RunConflict)]
            assert outcomes.count(INITIAL_EPOCH) == 1
            assert len(conflicts) == SAME_ID_CREATORS - 1
            assert await pool.fetchval(COUNT_OPEN_RUNS, TENANT_A) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("isolation", NON_READ_COMMITTED_ISOLATIONS)
@pytest.mark.parametrize(
    "operation",
    [op for name, op in STORE_OPERATIONS.items() if name != "create_schema"],
    ids=[name for name in STORE_OPERATIONS if name != "create_schema"],
)
def test_postgres_non_read_committed_default_is_store_unavailable_without_writes(
    isolated_postgres_dsn: str, isolation: str, operation: StoreOperation
) -> None:
    async def scenario() -> None:
        async with open_postgres_stores(isolated_postgres_dsn) as (_, _):
            pass
        async with open_postgres_pool(
            isolated_postgres_dsn, default_transaction_isolation=isolation
        ) as pool:
            with pytest.raises(StoreUnavailable, match="default_transaction_isolation"):
                await operation(PostgresStore(pool))
            assert await pool.fetchval(COUNT_ALL_ROWS) == 0

    asyncio.run(scenario())


@pytest.mark.parametrize("isolation", NON_READ_COMMITTED_ISOLATIONS)
def test_postgres_create_schema_refuses_non_read_committed_default(
    isolated_postgres_dsn: str, isolation: str
) -> None:
    async def scenario() -> None:
        async with open_postgres_pool(
            isolated_postgres_dsn, default_transaction_isolation=isolation
        ) as pool:
            with pytest.raises(StoreUnavailable, match="default_transaction_isolation"):
                await PostgresStore(pool).create_schema()
            assert await pool.fetchval(RUNS_TABLE_EXISTS) is False

    asyncio.run(scenario())


def test_rejected_creates_leave_rows_unchanged(durable: DurableBackend) -> None:
    first, second, over_cap = new_run_ids(3)

    async def scenario() -> None:
        async with durable.open_stores(tenant_run_cap=2) as (store, _):
            await store.create(
                TENANT_A, first, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            rows_with_one_run = await durable.rows_in_key_order(JOURNAL_TABLES)
            with pytest.raises(RunConflict):
                await store.create(
                    TENANT_A,
                    first,
                    (NEXT_ENTRY,),
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            assert await durable.rows_in_key_order(JOURNAL_TABLES) == rows_with_one_run
            await store.create(
                TENANT_A, second, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            rows_at_cap = await durable.rows_in_key_order(JOURNAL_TABLES)
            with pytest.raises(TenantRunCap):
                await store.create(
                    TENANT_A,
                    over_cap,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            assert await durable.rows_in_key_order(JOURNAL_TABLES) == rows_at_cap

    asyncio.run(scenario())


def test_finishing_run_frees_slot(open_stores: OpenStores) -> None:
    finishing, waiting, over_cap = new_run_ids(3)
    length = len(ENTRIES)

    async def scenario() -> None:
        async with open_stores(tenant_run_cap=1) as (store, _):
            await store.create(
                TENANT_A, finishing, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            await store.append(
                TENANT_A, finishing, 1, length, (NEXT_ENTRY,), closes=False
            )
            with pytest.raises(TenantRunCap):
                await store.create(
                    TENANT_A,
                    waiting,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            await store.append(
                TENANT_A, finishing, 1, length + 1, (NEXT_ENTRY,), closes=True
            )
            await store.create(
                TENANT_A, waiting, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            with pytest.raises(RunConflict, match=f"append.*{finishing}"):
                await store.append(
                    TENANT_A, finishing, 1, length + 2, (NEXT_ENTRY,), closes=True
                )
            with pytest.raises(TenantRunCap):
                await store.create(
                    TENANT_A,
                    over_cap,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )

    asyncio.run(scenario())


def test_run_created_closed_takes_no_slot_and_ignores_the_cap(
    open_stores: OpenStores,
) -> None:
    closed_below_cap, open_run, closed_run, next_run = new_run_ids(4)
    length = len(ENTRIES)

    async def scenario() -> None:
        async with open_stores(tenant_run_cap=1) as (store, _):
            await store.create(
                TENANT_A,
                closed_below_cap,
                ENTRIES,
                JOURNAL_VERSION,
                closes=True,
                parent=None,
            )
            await store.create(
                TENANT_A, open_run, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            await store.create(
                TENANT_A, closed_run, ENTRIES, JOURNAL_VERSION, closes=True, parent=None
            )
            loaded = await store.load(TENANT_A, closed_run)
            assert loaded is not None and loaded.closed
            with pytest.raises(RunConflict, match=f"create.*{open_run}"):
                await store.create(
                    TENANT_A,
                    open_run,
                    (NEXT_ENTRY,),
                    JOURNAL_VERSION,
                    closes=True,
                    parent=None,
                )
            assert await store.load(TENANT_A, open_run) == open_journal(ENTRIES, 1)
            with pytest.raises(TenantRunCap):
                await store.create(
                    TENANT_A,
                    next_run,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
            await store.append(
                TENANT_A, open_run, 1, length, (NEXT_ENTRY,), closes=True
            )
            await store.create(
                TENANT_A, next_run, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )

    asyncio.run(scenario())


def test_largest_cap_is_accepted(open_stores: OpenStores, run_id: str) -> None:
    async def scenario() -> None:
        async with open_stores(tenant_run_cap=LARGEST_CAP) as (store, _):
            assert (
                await store.create(
                    TENANT_A,
                    run_id,
                    ENTRIES,
                    JOURNAL_VERSION,
                    closes=False,
                    parent=None,
                )
                == 1
            )

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "cap",
    [0, -1, True, 1.5, LARGEST_CAP + 1],
    ids=["zero", "negative", "bool", "fraction", "beyond-counter-column"],
)
def test_cap_construction_bounds(cap: Any) -> None:
    with pytest.raises(ValueError, match="tenant_run_cap"):
        InMemoryStore(tenant_run_cap=cap)


@pytest.mark.parametrize(
    "construct", UNVALIDATED_STORES.values(), ids=UNVALIDATED_STORES.keys()
)
def test_every_store_validates_its_cap(construct: Callable[[Any], object]) -> None:
    with pytest.raises(ValueError, match="tenant_run_cap"):
        construct(0)


def test_open_runs_check_constraint(durable: DurableBackend, run_id: str) -> None:
    negative_open_runs = (
        f"UPDATE hawser_agents_tenants SET open_runs = -1 WHERE tenant = '{TENANT_A}'"
    )

    async def scenario() -> None:
        async with durable.open_stores() as (store, _):
            await store.create(
                TENANT_A, run_id, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
            )
            with pytest.raises((sqlite3.IntegrityError, asyncpg.CheckViolationError)):
                await durable.query(negative_open_runs)

    asyncio.run(scenario())


def test_cap_race_two_processes_exactly_n(durable: DurableBackend) -> None:
    async def create_schema() -> None:
        async with durable.open_stores() as (store, _):
            assert await store.load(TENANT_A, "no-run-yet") is None

    asyncio.run(create_schema())
    races = [
        Race(
            durable.location,
            TENANT_A,
            RACE_CAP,
            tuple(new_run_ids(RACE_CREATES_PER_PROCESS)),
        )
        for _ in range(RACE_PROCESSES)
    ]
    children = [
        subprocess.Popen(
            [sys.executable, str(RACE_CHILD), race.to_json()],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        for race in races
    ]
    try:
        for child in children:
            assert child.stdout is not None
            assert child.stdout.readline().strip() == READY
        for child in children:
            assert child.stdin is not None
            child.stdin.write("\n")
            child.stdin.flush()
        reports = [child.communicate(timeout=RACE_TIMEOUT_S)[0] for child in children]
    finally:
        for child in children:
            child.kill()
            child.wait(timeout=RACE_TIMEOUT_S)
    outcomes = [outcome for report in reports for outcome in json.loads(report)]
    open_runs = asyncio.run(
        durable.query(
            "SELECT open_runs, (SELECT count(*) FROM hawser_agents_runs) "
            "FROM hawser_agents_tenants"
        )
    )

    rejected_creates = RACE_PROCESSES * RACE_CREATES_PER_PROCESS - RACE_CAP
    assert sorted(outcomes) == [ACCEPTED] * RACE_CAP + [REJECTED] * rejected_creates
    assert open_runs == [(RACE_CAP, RACE_CAP)]
