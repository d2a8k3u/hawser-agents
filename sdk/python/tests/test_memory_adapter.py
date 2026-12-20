import asyncio
import math
import random
import re
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import asyncpg
import pytest
from memory_port import ExactMemoryPort, cosine_similarity
from store_harness import query_postgres

from hawser_agents import (
    Memory,
    MemoryDimensionMismatch,
    MemoryExtensionMissing,
    MemoryHit,
    MemoryIdExists,
    MemoryPort,
    MemoryRow,
    MigrationReport,
    PostgresMemory,
    StoreSchemaOutdated,
)
from hawser_agents import memory as memory_module
from hawser_agents.memory import (
    CREATE_EXTENSION_COMMAND,
    EXACT_SCAN_MAX_ITEMS,
    MAX_DELETE_TARGETS,
    MEMORY_SCHEMA_VERSION,
    SELECT_EXTENSION_VERSION,
    UPDATE_EXTENSION_COMMAND,
    require_supported_extension,
)

OpenPort = Callable[[int], AbstractAsyncContextManager[MemoryPort]]

TENANT_A = "tenant-a"
TENANT_B = "tenant-b"
NAMESPACE = "notes"
SMALL_DIMS = 3
OTHER_DIMS = 4
INDEXED_DIMS = 8
EAST = (1.0, 0.0, 0.0)
NEAR_EAST = (0.9, 0.1, 0.0)
NORTH = (0.0, 1.0, 0.0)
RUN_ONE = "run-one"
RUN_TWO = "run-two"
DEFAULT_SHAPED_ID = "m0123456789abcdef0123456789abcdef:0"
EVERYTHING = 50
BATCH_ROWS = 100
LARGE_NAMESPACE_ROWS = EXACT_SCAN_MAX_ITEMS + 1000
RARE_ROWS = 3
NEIGHBOUR_ROWS = 100
WRITES_PER_WRITER = 50
CONTENDED_ROUNDS = 40
CONTENDING_TASKS = 4
POOL_NEVER_USED: Any = object()
MEMORY_TABLE = re.compile(r"\bhawser_agents_memory(_namespaces)?\b")
TENANT_PREDICATE = "tenant = $1"
NAMESPACE_PREDICATE = "namespace = $2"
HNSW_ORDER = "ORDER BY embedding::vector(8) <=>"
SET_LOCAL = "SET LOCAL "
PINNED_INDEX_ORDER = "SET LOCAL enable_sort = off"
PINNED_CUSTOM_PLAN = "SET LOCAL plan_cache_mode = force_custom_plan"
UNFILTERED_HNSW_SETTINGS = [
    "SET LOCAL hnsw.iterative_scan = strict_order",
    "SET LOCAL hnsw.ef_search = 400",
    "SET LOCAL hnsw.max_scan_tuples = 100000",
    "SET LOCAL hnsw.scan_mem_multiplier = 4",
    PINNED_INDEX_ORDER,
    PINNED_CUSTOM_PLAN,
]
FILTERED_HNSW_SETTINGS = [
    "SET LOCAL hnsw.iterative_scan = strict_order",
    "SET LOCAL hnsw.ef_search = 100",
    "SET LOCAL hnsw.max_scan_tuples = 100000",
    "SET LOCAL hnsw.scan_mem_multiplier = 4",
    PINNED_CUSTOM_PLAN,
]
FORCE_GENERIC_PLAN = "SET LOCAL plan_cache_mode = force_generic_plan"
PER_ROW_QUERY_VECTOR = f"<=> ($3)::vector({INDEXED_DIMS})"
WANTED_HITS = 5
FALLBACK_SCAN_ROWS = 3
HNSW_SCAN_THAT_ENDS_BEFORE_WANTED_HITS = (
    "SET LOCAL hnsw.iterative_scan = off",
    f"SET LOCAL hnsw.ef_search = {WANTED_HITS - 1}",
    PINNED_INDEX_ORDER,
    PINNED_CUSTOM_PLAN,
)
COUNT_ITEMS_AND_ROWS = """
SELECT
    (SELECT items FROM hawser_agents_memory_namespaces
     WHERE tenant = $1 AND namespace = $2),
    (SELECT count(*) FROM hawser_agents_memory WHERE tenant = $1 AND namespace = $2)
"""
REFRESH_PLANNER_STATISTICS = "ANALYZE hawser_agents_memory"
MEMORY_TABLE_EXISTS = "SELECT to_regclass('hawser_agents_memory') IS NOT NULL"
HNSW_INDEXES = (
    "SELECT indexname FROM pg_indexes "
    "WHERE indexname LIKE 'hawser_agents_memory_hnsw_%' ORDER BY indexname"
)


@dataclass(frozen=True)
class Statement:
    sql: str
    arguments: tuple[Any, ...]


@dataclass
class StatementLog:
    statements: list[Statement] = field(default_factory=list)
    transactions: int = 0

    def record(self, sql: str, arguments: tuple[Any, ...]) -> None:
        self.statements.append(Statement(sql, arguments))

    def clear(self) -> None:
        self.statements.clear()
        self.transactions = 0

    def on_memory_tables(self) -> list[Statement]:
        return [
            statement
            for statement in self.statements
            if MEMORY_TABLE.search(statement.sql)
        ]


class RecordingConnection:
    def __init__(self, connection: asyncpg.Connection, log: StatementLog) -> None:
        self._connection = connection
        self._log = log

    def transaction(
        self, *, isolation: str, readonly: bool
    ) -> AbstractAsyncContextManager[Any]:
        self._log.transactions += 1
        return self._connection.transaction(isolation=isolation, readonly=readonly)

    async def execute(self, query: str, *args: Any) -> str:
        self._log.record(query, args)
        return await self._connection.execute(query, *args)

    async def fetchrow(self, query: str, *args: Any) -> Any:
        self._log.record(query, args)
        return await self._connection.fetchrow(query, *args)

    async def fetch(self, query: str, *args: Any) -> Sequence[Any]:
        self._log.record(query, args)
        return await self._connection.fetch(query, *args)

    async def fetchval(self, query: str, *args: Any) -> Any:
        self._log.record(query, args)
        return await self._connection.fetchval(query, *args)


class RecordingPool:
    def __init__(self, pool: asyncpg.Pool, log: StatementLog) -> None:
        self._pool = pool
        self._log = log

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[RecordingConnection]:
        async with self._pool.acquire() as connection:
            yield RecordingConnection(connection, self._log)

    async def execute(self, query: str, *args: Any) -> str:
        self._log.record(query, args)
        return await self._pool.execute(query, *args)

    async def fetchrow(self, query: str, *args: Any) -> Any:
        self._log.record(query, args)
        return await self._pool.fetchrow(query, *args)

    async def fetchval(self, query: str, *args: Any) -> Any:
        self._log.record(query, args)
        return await self._pool.fetchval(query, *args)

    async def fetch(self, query: str, *args: Any) -> Sequence[Any]:
        self._log.record(query, args)
        return await self._pool.fetch(query, *args)


@asynccontextmanager
async def recorded_memory(
    dsn: str,
    dimensions: int,
    *,
    connections: int = 2,
    migrated: bool = True,
    **memory_options: Any,
) -> AsyncIterator[tuple[PostgresMemory, StatementLog]]:
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=connections)
    try:
        if migrated:
            await PostgresMemory(pool, dimensions=dimensions).migrate()
        log = StatementLog()
        yield (
            PostgresMemory(
                RecordingPool(pool, log), dimensions=dimensions, **memory_options
            ),
            log,
        )
    finally:
        await pool.close()


async def items_and_rows(dsn: str, tenant: str, namespace: str) -> tuple[Any, Any]:
    connection = await asyncpg.connect(dsn)
    try:
        counts = await connection.fetchrow(COUNT_ITEMS_AND_ROWS, tenant, namespace)
    finally:
        await connection.close()
    return counts[0], counts[1]


def row(item_id: str, vector: Sequence[float], **metadata: object) -> MemoryRow:
    return MemoryRow(item_id, f"text of {item_id}", metadata, vector)


def ids_of(hits: Sequence[MemoryHit]) -> list[str]:
    return [hit.id for hit in hits]


async def texts_in(port: MemoryPort, tenant: str, namespace: str) -> dict[str, str]:
    hits = await port.search(tenant, namespace, EAST, EVERYTHING, None)
    return {hit.id: hit.text for hit in hits}


def random_vectors(count: int, seed: int) -> list[list[float]]:
    source = random.Random(seed)
    return [[source.gauss(0.0, 1.0) for _ in range(INDEXED_DIMS)] for _ in range(count)]


def assert_tenant_scoped(log: StatementLog, tenant: str, namespace: str) -> None:
    scoped = log.on_memory_tables()
    assert scoped
    for statement in scoped:
        assert TENANT_PREDICATE in statement.sql, statement.sql
        assert NAMESPACE_PREDICATE in statement.sql, statement.sql
        assert statement.arguments[:2] == (tenant, namespace), statement.sql


@pytest.fixture(params=["exact", pytest.param("postgres", marks=pytest.mark.postgres)])
def open_port(request: pytest.FixtureRequest) -> OpenPort:
    if request.param == "exact":
        port = ExactMemoryPort()

        @asynccontextmanager
        async def open_exact(dimensions: int) -> AsyncIterator[MemoryPort]:
            yield port

        return open_exact
    dsn: str = request.getfixturevalue("vector_database_dsn")

    @asynccontextmanager
    async def open_postgres(dimensions: int) -> AsyncIterator[MemoryPort]:
        async with recorded_memory(dsn, dimensions) as (memory, _):
            yield memory

    return open_postgres


def test_port_ranks_by_cosine_filters_and_deletes(open_port: OpenPort) -> None:
    async def scenario() -> None:
        async with open_port(SMALL_DIMS) as port:
            written = await port.write(
                TENANT_A,
                NAMESPACE,
                [
                    row("east", EAST, kind="fact"),
                    row("near-east", NEAR_EAST, kind="note"),
                    row("north", NORTH, kind="fact"),
                ],
                run_id=None,
            )
            assert written == ["east", "near-east", "north"]

            nearest = await port.search(TENANT_A, NAMESPACE, EAST, 2, None)
            assert ids_of(nearest) == ["east", "near-east"]
            best = nearest[0]
            assert (best.text, best.metadata) == ("text of east", {"kind": "fact"})
            assert best.score == pytest.approx(1.0)
            assert nearest[1].score == pytest.approx(
                cosine_similarity(NEAR_EAST, EAST), abs=1e-6
            )

            facts = await port.search(
                TENANT_A, NAMESPACE, EAST, EVERYTHING, {"kind": "fact"}
            )
            assert ids_of(facts) == ["east", "north"]

            deleted = await port.delete(
                TENANT_A, NAMESPACE, ids=["east", "never-written"], run_ids=None
            )
            assert deleted == 1
            assert sorted(await texts_in(port, TENANT_A, NAMESPACE)) == [
                "near-east",
                "north",
            ]
            assert await port.search(TENANT_A, "never-written", EAST, 2, None) == []

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("wanted", "matches"),
    [
        ({"count": 1.0}, True),
        ({"count": "1"}, False),
        ({"flag": True}, True),
        ({"flag": 1}, False),
        ({"count": 1, "flag": True}, True),
        ({"absent": 1}, False),
    ],
)
def test_filter_matches_json_scalars_by_type(
    open_port: OpenPort, wanted: dict[str, str | int | float | bool], matches: bool
) -> None:
    async def scenario() -> None:
        async with open_port(SMALL_DIMS) as port:
            await port.write(
                TENANT_A,
                NAMESPACE,
                [row("typed", EAST, count=1, flag=True)],
                run_id=None,
            )
            hits = await port.search(TENANT_A, NAMESPACE, EAST, EVERYTHING, wanted)
            assert ids_of(hits) == (["typed"] if matches else [])

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("ids", "run_ids"),
    [
        (None, None),
        (["east"], [RUN_ONE]),
        ([], None),
        (None, []),
        (["x"] * (MAX_DELETE_TARGETS + 1), None),
        ("east", None),
    ],
    ids=["neither", "both", "no-ids", "no-run-ids", "too-many", "bare-string"],
)
def test_delete_takes_one_bounded_target_list(
    open_port: OpenPort, ids: Sequence[str] | None, run_ids: Sequence[str] | None
) -> None:
    async def scenario() -> None:
        async with open_port(SMALL_DIMS) as port:
            await port.write(TENANT_A, NAMESPACE, [row("east", EAST)], run_id=RUN_ONE)
            with pytest.raises(ValueError):
                await port.delete(TENANT_A, NAMESPACE, ids=ids, run_ids=run_ids)
            assert sorted(await texts_in(port, TENANT_A, NAMESPACE)) == ["east"]

    asyncio.run(scenario())


def test_delete_takes_up_to_the_maximum_target_list(open_port: OpenPort) -> None:
    async def scenario() -> None:
        async with open_port(SMALL_DIMS) as port:
            await port.write(TENANT_A, NAMESPACE, [row("east", EAST)], run_id=None)
            most_ids = [
                "east",
                *(f"absent-{index}" for index in range(1, MAX_DELETE_TARGETS)),
            ]
            assert (
                await port.delete(TENANT_A, NAMESPACE, ids=most_ids, run_ids=None) == 1
            )

    asyncio.run(scenario())


def test_tenants_never_read_or_delete_each_others_items(open_port: OpenPort) -> None:
    async def scenario() -> None:
        async with open_port(SMALL_DIMS) as port:
            for tenant, item_id in ((TENANT_A, "of-a"), (TENANT_B, "of-b")):
                await port.write(
                    tenant,
                    NAMESPACE,
                    [MemoryRow(item_id, "identical text", {}, EAST)],
                    run_id=None,
                )

            seen_by_a = await port.search(TENANT_A, NAMESPACE, EAST, EVERYTHING, None)
            assert ids_of(seen_by_a) == ["of-a"]
            assert (
                await port.delete(TENANT_B, NAMESPACE, ids=["of-a"], run_ids=None) == 0
            )
            assert sorted(await texts_in(port, TENANT_A, NAMESPACE)) == ["of-a"]

    asyncio.run(scenario())


def test_namespace_keeps_the_dimensions_of_its_first_write(open_port: OpenPort) -> None:
    async def scenario() -> None:
        async with open_port(SMALL_DIMS) as port:
            await port.write(TENANT_A, NAMESPACE, [row("east", EAST)], run_id=None)
        async with open_port(OTHER_DIMS) as port:
            with pytest.raises(MemoryDimensionMismatch) as mismatch:
                await port.write(
                    TENANT_A,
                    NAMESPACE,
                    [row("four", (1.0, 0.0, 0.0, 0.0))],
                    run_id=None,
                )
            refused = mismatch.value
            assert (refused.namespace, refused.found, refused.expected) == (
                NAMESPACE,
                OTHER_DIMS,
                SMALL_DIMS,
            )
            with pytest.raises(MemoryDimensionMismatch):
                await port.search(TENANT_A, NAMESPACE, (1.0, 0.0, 0.0, 0.0), 2, None)
        async with open_port(SMALL_DIMS) as port:
            assert sorted(await texts_in(port, TENANT_A, NAMESPACE)) == ["east"]

    asyncio.run(scenario())


def test_model_write_cannot_take_an_id_of_another_run(open_port: OpenPort) -> None:
    async def scenario() -> None:
        async with open_port(SMALL_DIMS) as port:
            original = MemoryRow("shared", "written by run one", {}, EAST)
            await port.write(TENANT_A, NAMESPACE, [original], run_id=RUN_ONE)

            with pytest.raises(MemoryIdExists) as taken:
                await port.write(
                    TENANT_A,
                    NAMESPACE,
                    [
                        MemoryRow("shared", "planted by run two", {}, NORTH),
                        MemoryRow("fresh", "new in the refused write", {}, NORTH),
                    ],
                    run_id=RUN_TWO,
                )
            assert taken.value.ids == ("shared",)
            assert await texts_in(port, TENANT_A, NAMESPACE) == {
                "shared": "written by run one"
            }

            resumed = MemoryRow("shared", "rewritten by run one", {}, EAST)
            await port.write(TENANT_A, NAMESPACE, [resumed], run_id=RUN_ONE)
            assert await texts_in(port, TENANT_A, NAMESPACE) == {
                "shared": "rewritten by run one"
            }

            by_app = MemoryRow("shared", "replaced by the app", {}, EAST)
            await port.write(TENANT_A, NAMESPACE, [by_app], run_id=None)
            assert await texts_in(port, TENANT_A, NAMESPACE) == {
                "shared": "replaced by the app"
            }
            with pytest.raises(MemoryIdExists):
                await port.write(TENANT_A, NAMESPACE, [resumed], run_id=RUN_ONE)

    asyncio.run(scenario())


def test_delete_by_run_ids_removes_only_those_runs_items(open_port: OpenPort) -> None:
    async def scenario() -> None:
        async with open_port(SMALL_DIMS) as port:
            await port.write(
                TENANT_A,
                NAMESPACE,
                [row("one-a", EAST), row("one-b", NORTH)],
                run_id=RUN_ONE,
            )
            await port.write(
                TENANT_A,
                NAMESPACE,
                [row("two-a", EAST), row(DEFAULT_SHAPED_ID, NORTH)],
                run_id=RUN_TWO,
            )
            await port.write(TENANT_A, NAMESPACE, [row("by-app", EAST)], run_id=None)

            assert (
                await port.delete(TENANT_A, NAMESPACE, ids=None, run_ids=[RUN_ONE]) == 2
            )
            assert sorted(await texts_in(port, TENANT_A, NAMESPACE)) == sorted(
                ["two-a", DEFAULT_SHAPED_ID, "by-app"]
            )
            assert (
                await port.delete(
                    TENANT_A, NAMESPACE, ids=[DEFAULT_SHAPED_ID], run_ids=None
                )
                == 1
            )

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "vector",
    [(0.0, 0.0, 0.0), (math.nan, 0.0, 1.0), (math.inf, 0.0, 1.0)],
    ids=["zero", "nan", "infinite"],
)
def test_vector_without_a_direction_is_refused(
    open_port: OpenPort, vector: tuple[float, float, float]
) -> None:
    async def scenario() -> None:
        async with open_port(SMALL_DIMS) as port:
            await port.write(TENANT_A, NAMESPACE, [row("east", EAST)], run_id=None)
            with pytest.raises(ValueError):
                await port.write(TENANT_A, NAMESPACE, [row("bad", vector)], run_id=None)
            with pytest.raises(ValueError):
                await port.search(TENANT_A, NAMESPACE, vector, 2, None)
            assert sorted(await texts_in(port, TENANT_A, NAMESPACE)) == ["east"]

    asyncio.run(scenario())


def test_write_refuses_one_id_twice(open_port: OpenPort) -> None:
    async def scenario() -> None:
        async with open_port(SMALL_DIMS) as port:
            with pytest.raises(ValueError):
                await port.write(
                    TENANT_A,
                    NAMESPACE,
                    [row("twice", EAST), row("twice", NORTH)],
                    run_id=None,
                )
            assert await port.search(TENANT_A, NAMESPACE, EAST, 2, None) == []

    asyncio.run(scenario())


def test_every_memory_statement_is_scoped_to_tenant_and_namespace(
    vector_database_dsn: str,
) -> None:
    async def scenario() -> None:
        async with recorded_memory(vector_database_dsn, SMALL_DIMS) as (memory, log):
            await memory.write(TENANT_A, NAMESPACE, [row("east", EAST)], run_id=None)
            await memory.write(
                TENANT_A, NAMESPACE, [row("north", NORTH)], run_id=RUN_ONE
            )
            await memory.search(TENANT_A, NAMESPACE, EAST, 2, None)
            await memory.search(TENANT_A, NAMESPACE, EAST, 2, {"kind": "fact"})
            await memory.delete(TENANT_A, NAMESPACE, ids=["east"], run_ids=None)
            await memory.delete(TENANT_A, NAMESPACE, ids=None, run_ids=[RUN_ONE])

            assert len(log.on_memory_tables()) == 8
            assert_tenant_scoped(log, TENANT_A, NAMESPACE)

    asyncio.run(scenario())


def test_write_is_two_statements_in_one_transaction_and_delete_is_one(
    vector_database_dsn: str,
) -> None:
    async def scenario() -> None:
        async with recorded_memory(vector_database_dsn, SMALL_DIMS) as (memory, log):
            await memory.write(TENANT_A, NAMESPACE, [row("warm-up", EAST)], run_id=None)
            log.clear()

            await memory.write(
                TENANT_A,
                NAMESPACE,
                [row(f"item-{index}", EAST) for index in range(BATCH_ROWS)],
                run_id=None,
            )
            assert (len(log.statements), log.transactions) == (2, 1)
            log.clear()

            await memory.delete(TENANT_A, NAMESPACE, ids=["warm-up"], run_ids=None)
            assert (len(log.statements), log.transactions) == (1, 0)

    asyncio.run(scenario())


def test_dimension_mismatch_adds_no_rows_and_keeps_items(
    vector_database_dsn: str,
) -> None:
    async def scenario() -> None:
        async with recorded_memory(vector_database_dsn, SMALL_DIMS) as (memory, log):
            await memory.write(TENANT_A, NAMESPACE, [row("east", EAST)], run_id=None)
            log.clear()
            with pytest.raises(MemoryDimensionMismatch):
                await memory.write(
                    TENANT_A,
                    NAMESPACE,
                    [row("long", (1.0, 0.0, 0.0, 0.0))],
                    run_id=None,
                )
            assert log.statements == []
        async with recorded_memory(vector_database_dsn, OTHER_DIMS) as (memory, _):
            with pytest.raises(MemoryDimensionMismatch):
                await memory.write(
                    TENANT_A,
                    NAMESPACE,
                    [row("four", (1.0, 0.0, 0.0, 0.0))],
                    run_id=None,
                )
        assert await items_and_rows(vector_database_dsn, TENANT_A, NAMESPACE) == (1, 1)

    asyncio.run(scenario())


def test_items_counter_follows_inserts_upserts_and_deletes(
    vector_database_dsn: str,
) -> None:
    async def counts() -> tuple[Any, Any]:
        return await items_and_rows(vector_database_dsn, TENANT_A, NAMESPACE)

    async def scenario() -> None:
        async with recorded_memory(vector_database_dsn, SMALL_DIMS) as (memory, _):
            await memory.write(
                TENANT_A, NAMESPACE, [row("a", EAST), row("b", NORTH)], run_id=None
            )
            assert await counts() == (2, 2)

            await memory.write(TENANT_A, NAMESPACE, [row("a", NORTH)], run_id=None)
            assert await counts() == (2, 2)

            await memory.write(TENANT_A, NAMESPACE, [row("c", EAST)], run_id=RUN_ONE)
            await memory.write(TENANT_A, NAMESPACE, [row("c", NORTH)], run_id=RUN_ONE)
            assert await counts() == (3, 3)

            await memory.write(
                TENANT_A, NAMESPACE, [row("a", EAST), row("d", EAST)], run_id=None
            )
            assert await counts() == (4, 4)

            with pytest.raises(MemoryIdExists):
                await memory.write(
                    TENANT_A,
                    NAMESPACE,
                    [row("c", EAST), row("e", EAST)],
                    run_id=RUN_TWO,
                )
            assert await counts() == (4, 4)

            await memory.delete(TENANT_A, NAMESPACE, ids=None, run_ids=[RUN_ONE])
            assert await counts() == (3, 3)
            await memory.delete(TENANT_A, NAMESPACE, ids=["a", "absent"], run_ids=None)
            assert await counts() == (2, 2)

    asyncio.run(scenario())


def test_concurrent_writers_keep_items_exact(vector_database_dsn: str) -> None:
    async def scenario() -> None:
        async with recorded_memory(vector_database_dsn, SMALL_DIMS) as (memory, _):

            async def writer(name: str) -> None:
                for index in range(WRITES_PER_WRITER):
                    await memory.write(
                        TENANT_A, NAMESPACE, [row(f"{name}-{index}", EAST)], run_id=None
                    )

            await asyncio.gather(writer("first"), writer("second"))
        written = 2 * WRITES_PER_WRITER
        assert await items_and_rows(vector_database_dsn, TENANT_A, NAMESPACE) == (
            written,
            written,
        )

    asyncio.run(scenario())


def test_writers_and_deleters_of_the_same_ids_do_not_deadlock(
    vector_database_dsn: str,
) -> None:
    contended = [row(f"contended-{index}", EAST) for index in range(5)]
    contended_ids = [item.id for item in contended]

    async def scenario() -> None:
        async with recorded_memory(
            vector_database_dsn, SMALL_DIMS, connections=2 * CONTENDING_TASKS
        ) as (memory, _):

            async def writer() -> None:
                for _ in range(CONTENDED_ROUNDS):
                    await memory.write(TENANT_A, NAMESPACE, contended, run_id=None)

            async def deleter() -> None:
                for _ in range(CONTENDED_ROUNDS):
                    await memory.delete(
                        TENANT_A, NAMESPACE, ids=contended_ids, run_ids=None
                    )

            await memory.write(TENANT_A, NAMESPACE, contended, run_id=None)
            await asyncio.gather(
                *(writer() for _ in range(CONTENDING_TASKS)),
                *(deleter() for _ in range(CONTENDING_TASKS)),
            )
        items, rows = await items_and_rows(vector_database_dsn, TENANT_A, NAMESPACE)
        assert items == rows

    asyncio.run(scenario())


def test_missing_extension_refuses_after_the_readiness_query(
    bare_database_dsn: str,
) -> None:
    async def scenario() -> None:
        async with recorded_memory(bare_database_dsn, SMALL_DIMS, migrated=False) as (
            memory,
            log,
        ):
            with pytest.raises(MemoryExtensionMissing) as missing:
                await memory.write(
                    TENANT_A, NAMESPACE, [row("east", EAST)], run_id=None
                )
            assert missing.value.command == CREATE_EXTENSION_COMMAND
            assert CREATE_EXTENSION_COMMAND in str(missing.value)
            assert [statement.sql for statement in log.statements] == [
                SELECT_EXTENSION_VERSION
            ]
            with pytest.raises(MemoryExtensionMissing):
                await memory.search(TENANT_A, NAMESPACE, EAST, 2, None)
            with pytest.raises(MemoryExtensionMissing):
                await memory.delete(TENANT_A, NAMESPACE, ids=["east"], run_ids=None)
            with pytest.raises(MemoryExtensionMissing):
                await memory.migrate()
        assert await query_postgres(bare_database_dsn, MEMORY_TABLE_EXISTS) == [
            (False,)
        ]

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("installed", "command"),
    [
        (None, CREATE_EXTENSION_COMMAND),
        ("0.7.4", UPDATE_EXTENSION_COMMAND),
        ("0.8", None),
        ("0.8.0", None),
        ("1.0.0", None),
        ("unreadable", UPDATE_EXTENSION_COMMAND),
    ],
)
def test_extension_needs_version_0_8_0(
    installed: str | None, command: str | None
) -> None:
    if command is None:
        require_supported_extension(installed)
        return
    with pytest.raises(MemoryExtensionMissing) as missing:
        require_supported_extension(installed)
    assert missing.value.command == command


def test_extension_error_names_the_minimum_version_the_sdk_requires(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(memory_module, "MIN_EXTENSION_VERSION", (9, 8, 7))

    with pytest.raises(MemoryExtensionMissing, match=r"version 9\.8\.7 or newer"):
        require_supported_extension("9.8.6")


def test_unmigrated_schema_or_dimensions_name_the_migrate_command(
    vector_database_dsn: str,
) -> None:
    async def scenario() -> None:
        async with recorded_memory(vector_database_dsn, SMALL_DIMS, migrated=False) as (
            memory,
            _,
        ):
            with pytest.raises(StoreSchemaOutdated) as unmigrated:
                await memory.search(TENANT_A, NAMESPACE, EAST, 2, None)
            assert (unmigrated.value.found, unmigrated.value.expected) == (
                0,
                MEMORY_SCHEMA_VERSION,
            )
            assert unmigrated.value.command.endswith(
                f"--memory-dimensions {SMALL_DIMS}"
            )
            await memory.migrate()
            assert await memory.search(TENANT_A, NAMESPACE, EAST, 2, None) == []
        async with recorded_memory(
            vector_database_dsn, INDEXED_DIMS, migrated=False
        ) as (memory, _):
            with pytest.raises(StoreSchemaOutdated) as unindexed:
                await memory.write(
                    TENANT_A,
                    NAMESPACE,
                    [row("wide", random_vectors(1, seed=1)[0])],
                    run_id=None,
                )
            assert unindexed.value.command.endswith(
                f"--memory-dimensions {INDEXED_DIMS}"
            )

    asyncio.run(scenario())


def test_small_namespace_is_searched_by_one_exact_statement(
    vector_database_dsn: str,
) -> None:
    vectors = random_vectors(10, seed=3)

    async def scenario() -> None:
        async with recorded_memory(vector_database_dsn, INDEXED_DIMS) as (memory, log):
            await memory.write(
                TENANT_A,
                NAMESPACE,
                [row(f"item-{index}", vector) for index, vector in enumerate(vectors)],
                run_id=None,
            )
            log.clear()

            hits = await memory.search(TENANT_A, NAMESPACE, vectors[4], 3, None)

            assert hits[0].id == "item-4"
            assert (len(hits), hits.fallback) == (3, False)
            assert (len(log.statements), log.transactions) == (1, 0)
            assert HNSW_ORDER not in log.statements[0].sql

    asyncio.run(scenario())


def sql_literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, int):
        return str(value)
    text = str(value).replace("'", "''")
    return f"'{text}'"


async def generic_plan(dsn: str, statement: Statement) -> str:
    connection = await asyncpg.connect(dsn)
    try:
        async with connection.transaction():
            await connection.execute(FORCE_GENERIC_PLAN)
            await connection.execute(f"PREPARE searched AS {statement.sql}")
            arguments = ", ".join(sql_literal(value) for value in statement.arguments)
            rows = await connection.fetch(
                f"EXPLAIN (VERBOSE) EXECUTE searched({arguments})"
            )
            await connection.execute("DEALLOCATE searched")
    finally:
        await connection.close()
    return "\n".join(row[0] for row in rows)


def test_exact_search_reads_the_query_vector_once_in_a_generic_plan(
    vector_database_dsn: str,
) -> None:
    vectors = random_vectors(10, seed=11)

    async def scenario() -> None:
        async with recorded_memory(vector_database_dsn, INDEXED_DIMS) as (memory, log):
            await memory.write(
                TENANT_A,
                NAMESPACE,
                [row(f"item-{index}", vector) for index, vector in enumerate(vectors)],
                run_id=None,
            )
            log.clear()
            await memory.search(TENANT_A, NAMESPACE, vectors[0], 3, None)
            await memory.search(TENANT_A, NAMESPACE, vectors[0], 3, {"kind": "rare"})

            for statement in log.statements:
                plan = await generic_plan(vector_database_dsn, statement)
                assert PER_ROW_QUERY_VECTOR not in plan, plan

    asyncio.run(scenario())


async def write_large_namespace(
    memory: PostgresMemory, tenant: str, vectors: Sequence[Sequence[float]]
) -> None:
    for start in range(0, len(vectors), BATCH_ROWS):
        batch = [
            row(
                f"item-{start + offset}",
                vector,
                kind="rare" if start + offset < RARE_ROWS else "common",
            )
            for offset, vector in enumerate(vectors[start : start + BATCH_ROWS])
        ]
        await memory.write(tenant, NAMESPACE, batch, run_id=None)


def test_large_namespace_is_searched_through_hnsw_and_falls_back_when_short(
    vector_database_dsn: str,
) -> None:
    vectors = random_vectors(LARGE_NAMESPACE_ROWS, seed=5)

    async def scenario() -> None:
        async with recorded_memory(vector_database_dsn, INDEXED_DIMS) as (memory, log):
            await write_large_namespace(memory, TENANT_A, vectors)
            await query_postgres(vector_database_dsn, REFRESH_PLANNER_STATISTICS)
            log.clear()

            nearest = await memory.search(TENANT_A, NAMESPACE, vectors[4321], 5, None)

            assert nearest[0].id == "item-4321"
            assert (len(nearest), nearest.fallback) == (5, False)
            scores = [hit.score for hit in nearest]
            assert scores == sorted(scores, reverse=True)
            searched = [statement.sql for statement in log.statements]
            assert HNSW_ORDER not in searched[0]
            assert searched[1:-1] == UNFILTERED_HNSW_SETTINGS
            assert HNSW_ORDER in searched[-1]
            assert log.transactions == 1
            assert_tenant_scoped(log, TENANT_A, NAMESPACE)
            log.clear()

            rare = await memory.search(
                TENANT_A, NAMESPACE, vectors[4321], 5, {"kind": "rare"}
            )

            assert sorted(ids_of(rare)) == ["item-0", "item-1", "item-2"]
            assert rare.fallback
            searched = [statement.sql for statement in log.statements]
            assert [
                sql for sql in searched if sql.startswith(SET_LOCAL)
            ] == FILTERED_HNSW_SETTINGS
            assert len(searched) == 8
            assert_tenant_scoped(log, TENANT_A, NAMESPACE)

    asyncio.run(scenario())


def test_hnsw_scan_that_ends_short_falls_back_to_the_exact_nearest(
    vector_database_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    vectors = random_vectors(LARGE_NAMESPACE_ROWS, seed=7)
    query = [1.0] + [0.0] * (INDEXED_DIMS - 1)
    nearer_rows_of_another_tenant = [
        row(f"neighbour-{index}", [1.0] + [0.0001 * (index + 1)] * (INDEXED_DIMS - 1))
        for index in range(NEIGHBOUR_ROWS)
    ]
    ranked = sorted(
        range(len(vectors)),
        key=lambda index: -cosine_similarity(vectors[index], query),
    )
    monkeypatch.setattr(
        memory_module,
        "UNFILTERED_HNSW_SCAN_SETTINGS",
        HNSW_SCAN_THAT_ENDS_BEFORE_WANTED_HITS,
    )

    async def scenario() -> None:
        async with recorded_memory(vector_database_dsn, INDEXED_DIMS) as (memory, _):
            await write_large_namespace(memory, TENANT_A, vectors)
            await memory.write(
                TENANT_B, NAMESPACE, nearer_rows_of_another_tenant, run_id=None
            )
            await query_postgres(vector_database_dsn, REFRESH_PLANNER_STATISTICS)

            hits = await memory.search(TENANT_A, NAMESPACE, query, WANTED_HITS, None)

            assert ids_of(hits) == [f"item-{index}" for index in ranked[:WANTED_HITS]]
            assert hits.fallback

    asyncio.run(scenario())


def test_fallback_scan_reads_at_most_the_configured_rows(
    vector_database_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    vectors = random_vectors(LARGE_NAMESPACE_ROWS, seed=7)
    monkeypatch.setattr(
        memory_module,
        "UNFILTERED_HNSW_SCAN_SETTINGS",
        HNSW_SCAN_THAT_ENDS_BEFORE_WANTED_HITS,
    )

    async def scenario() -> None:
        async with recorded_memory(
            vector_database_dsn,
            INDEXED_DIMS,
            fallback_scan_max_rows=FALLBACK_SCAN_ROWS,
        ) as (memory, _):
            await write_large_namespace(memory, TENANT_A, vectors)
            await query_postgres(vector_database_dsn, REFRESH_PLANNER_STATISTICS)

            hits = await memory.search(
                TENANT_A, NAMESPACE, vectors[0], WANTED_HITS, None
            )

            assert hits.fallback
            assert len(hits) == FALLBACK_SCAN_ROWS

    asyncio.run(scenario())


def test_memory_migrate_reports_steps_and_applies_them_once(
    vector_database_dsn: str,
) -> None:
    async def scenario() -> None:
        async with recorded_memory(
            vector_database_dsn, INDEXED_DIMS, migrated=False
        ) as (memory, _):
            planned = await memory.migrate(dry_run=True)
            assert (planned.found, planned.target, planned.applied) == (
                0,
                MEMORY_SCHEMA_VERSION,
                False,
            )
            assert len(planned.steps) == 2
            assert await query_postgres(vector_database_dsn, MEMORY_TABLE_EXISTS) == [
                (False,)
            ]

            applied = await asyncio.gather(memory.migrate(), memory.migrate())

            assert sorted(report.applied for report in applied) == [False, True]
            assert planned.steps in [report.steps for report in applied]
            assert await memory.migrate() == MigrationReport(
                found=MEMORY_SCHEMA_VERSION,
                target=MEMORY_SCHEMA_VERSION,
                steps=(),
                applied=False,
            )
        async with recorded_memory(vector_database_dsn, SMALL_DIMS, migrated=False) as (
            memory,
            _,
        ):
            added = await memory.migrate()
            assert (added.found, len(added.steps), added.applied) == (
                MEMORY_SCHEMA_VERSION,
                1,
                True,
            )
        assert await query_postgres(vector_database_dsn, HNSW_INDEXES) == [
            (f"hawser_agents_memory_hnsw_{SMALL_DIMS}",),
            (f"hawser_agents_memory_hnsw_{INDEXED_DIMS}",),
        ]

    asyncio.run(scenario())


@pytest.mark.parametrize("dimensions", [0, 2001, True, 3.0, "8"])
def test_postgres_memory_takes_1_to_2000_dimensions(dimensions: Any) -> None:
    with pytest.raises((ValueError, TypeError)):
        PostgresMemory(POOL_NEVER_USED, dimensions=dimensions)


@pytest.mark.parametrize("rows", [0, -1, True, 3.0, "3"])
def test_postgres_memory_takes_at_least_one_fallback_scan_row(rows: Any) -> None:
    with pytest.raises((ValueError, TypeError)):
        PostgresMemory(
            POOL_NEVER_USED, dimensions=SMALL_DIMS, fallback_scan_max_rows=rows
        )


async def embed(texts: Sequence[str]) -> Sequence[Sequence[float]]:
    return [EAST for _ in texts]


def test_memory_keeps_its_wiring() -> None:
    adapter = ExactMemoryPort()

    memory = Memory("notes", adapter, embed=embed)

    assert (memory.name, memory.adapter, memory.embed) == ("notes", adapter, embed)
    assert (memory.namespace, memory.timeout_s) == ("default", 10.0)
    scoped = Memory("n" * 48, adapter, embed=embed, namespace="a.b_c-" + "d" * 58)
    assert len(scoped.namespace) == 64


@pytest.mark.parametrize(
    "arguments",
    [
        {"name": ""},
        {"name": "n" * 49},
        {"name": "two words"},
        {"name": "dotted.name"},
        {"name": "notes\n"},
        {"namespace": ""},
        {"namespace": "n" * 65},
        {"namespace": "a/b"},
        {"timeout_s": 0},
        {"timeout_s": math.inf},
        {"timeout_s": math.nan},
    ],
)
def test_memory_refuses_values_out_of_range(arguments: dict[str, Any]) -> None:
    wiring: dict[str, Any] = {"name": "notes", "embed": embed, **arguments}
    name = wiring.pop("name")

    with pytest.raises(ValueError):
        Memory(name, ExactMemoryPort(), **wiring)


@pytest.mark.parametrize(
    "arguments",
    [
        {"name": 7},
        {"namespace": None},
        {"embed": "not callable"},
        {"adapter": object()},
        {"timeout_s": "10"},
        {"timeout_s": True},
    ],
)
def test_memory_refuses_values_of_the_wrong_type(arguments: dict[str, Any]) -> None:
    wiring: dict[str, Any] = {
        "name": "notes",
        "adapter": ExactMemoryPort(),
        "embed": embed,
        **arguments,
    }
    name, adapter = wiring.pop("name"), wiring.pop("adapter")

    with pytest.raises(TypeError):
        Memory(name, adapter, **wiring)
