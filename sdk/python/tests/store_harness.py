import os
import shutil
import sqlite3
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import parse_qsl, urlencode, urlsplit

import asyncpg
import pytest
from crash_child import SchemaStore, StoreLocation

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
from hawser_agents.stores.contract import SCHEMA_VERSION as STORE_SCHEMA_VERSION
from hawser_agents.stores.contract import RunCatalog
from postgres_database import run_on_server

ENTRY_SIZE_CHARS = 4096
CHILD_EFFECT = 0
JOURNAL_VERSION = 0
NEXT_JOURNAL_VERSION = 1
NS_PER_MS = 1_000_000
US_PER_MS = 1_000
ONE_MS = timedelta(milliseconds=1)
EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)
CLOCK_SKEW_TOLERANCE_MS = 60_000

Row = tuple[object, ...]
StorePath = str | os.PathLike[str]
StorePair = tuple[Store, Store]
StoreOperation = Callable[[SchemaStore], Awaitable[object]]


class OpenStores(Protocol):
    def __call__(
        self, *, tenant_run_cap: int | None = None
    ) -> AbstractAsyncContextManager[StorePair]: ...


def entry_of_4_kib(members: str) -> str:
    head = "{" + members + ',"pad":"'
    tail = '"}'
    return head + "x" * (ENTRY_SIZE_CHARS - len(head) - len(tail)) + tail


ENTRIES = (
    entry_of_4_kib('"b":1,"a":2'),
    entry_of_4_kib('"text":"žluťoučký kůň 🐎 日本語"'),
    entry_of_4_kib('"seq":2'),
)
NEXT_ENTRY = '{"type":"next"}'

CURRENT_SCHEMA_VERSION = STORE_SCHEMA_VERSION
NEWER_SCHEMA_VERSION = CURRENT_SCHEMA_VERSION + 1
UNWRITTEN_SCHEMA_VERSION = -1
V1_SCHEMA_VERSION = 1
V1_STORES = Path(__file__).resolve().parents[3] / "conformance" / "stores" / "v1"
V1_SQLITE_STORE = V1_STORES / "sqlite.db"
V1_POSTGRES_DUMP = V1_STORES / "postgres.sql"
SCHEMA_VERSION: Mapping[str, str] = {
    "sqlite": "PRAGMA user_version",
    "postgres": "SELECT version FROM hawser_agents_schema",
}
MARK_SCHEMA_NEWER: Mapping[str, str] = {
    "sqlite": f"PRAGMA user_version = {NEWER_SCHEMA_VERSION}",
    "postgres": f"UPDATE hawser_agents_schema SET version = {NEWER_SCHEMA_VERSION}",
}
SCHEMA_DESCRIPTION: Mapping[str, str] = {
    "sqlite": (
        "SELECT name, sql FROM sqlite_master "
        "WHERE name LIKE 'hawser_agents_%' ORDER BY name"
    ),
    "postgres": (
        "SELECT table_name, column_name, data_type, is_nullable, column_default "
        "FROM information_schema.columns WHERE table_schema = current_schema() "
        "ORDER BY table_name, column_name"
    ),
}

RUNS_SCHEMA: Mapping[str, tuple[str, ...]] = {
    "sqlite": (
        (
            'SELECT name, type, "notnull", dflt_value, pk '
            "FROM pragma_table_xinfo('hawser_agents_runs') ORDER BY cid"
        ),
        (
            "SELECT name, sql FROM sqlite_master WHERE type = 'index' "
            "AND tbl_name = 'hawser_agents_runs' AND sql IS NOT NULL ORDER BY name"
        ),
    ),
    "postgres": (
        (
            "SELECT column_name, data_type, is_nullable, column_default "
            "FROM information_schema.columns WHERE table_schema = current_schema() "
            "AND table_name = 'hawser_agents_runs' ORDER BY ordinal_position"
        ),
        (
            "SELECT indexname, replace(indexdef, current_schema() || '.', '') "
            "FROM pg_indexes "
            "WHERE schemaname = current_schema() AND tablename = 'hawser_agents_runs' "
            "ORDER BY indexname"
        ),
        (
            "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conrelid = 'hawser_agents_runs'::regclass AND contype = 'c' "
            "ORDER BY conname"
        ),
    ),
}

JOURNAL_TABLES = (
    "hawser_agents_runs",
    "hawser_agents_entries",
    "hawser_agents_tenants",
)
SELECT_RUNS = (
    "SELECT tenant, run_id, next_seq, epoch, journal_version, closed, "
    "parent_run_id, parent_effect FROM hawser_agents_runs ORDER BY tenant, run_id"
)
ROWS_IN_KEY_ORDER: Mapping[str, str] = {
    "hawser_agents_runs": "SELECT * FROM hawser_agents_runs ORDER BY tenant, run_id",
    "hawser_agents_entries": (
        "SELECT * FROM hawser_agents_entries ORDER BY tenant, run_id, seq"
    ),
    "hawser_agents_tenants": "SELECT * FROM hawser_agents_tenants ORDER BY tenant",
}

STORE_OPERATIONS: Mapping[str, StoreOperation] = {
    "create_schema": lambda store: store.create_schema(),
    "create": lambda store: store.create(
        "a", "new-run", ENTRIES, JOURNAL_VERSION, closes=False, parent=None
    ),
    "load": lambda store: store.load("a", "new-run"),
    "claim": lambda store: store.claim("a", "new-run", 1, len(ENTRIES)),
    "append": lambda store: store.append(
        "a", "new-run", 1, len(ENTRIES), (NEXT_ENTRY,), closes=True
    ),
}


def host_now_ms() -> int:
    return time.time_ns() // NS_PER_MS


def stored_ms(moment: object) -> int | None:
    if moment is None or isinstance(moment, int):
        return moment
    assert isinstance(moment, datetime), moment
    assert moment.microsecond % US_PER_MS == 0, moment
    return (moment - EPOCH_UTC) // ONE_MS


def assert_recent(stamp_ms: int | None, since_ms: int) -> None:
    assert stamp_ms is not None
    assert since_ms - CLOCK_SKEW_TOLERANCE_MS <= stamp_ms
    assert stamp_ms <= host_now_ms() + CLOCK_SKEW_TOLERANCE_MS


def open_journal(entries: Sequence[str], epoch: int) -> Journal:
    return Journal(tuple(entries), epoch, JOURNAL_VERSION, closed=False, parent=None)


@asynccontextmanager
async def open_memory_stores(
    *, tenant_run_cap: int | None = None
) -> AsyncIterator[StorePair]:
    store = InMemoryStore(tenant_run_cap=tenant_run_cap)
    yield store, store


@asynccontextmanager
async def open_sqlite_stores(
    path: StorePath, *, tenant_run_cap: int | None = None
) -> AsyncIterator[StorePair]:
    first, second = (
        SQLiteStore(path, tenant_run_cap=tenant_run_cap),
        SQLiteStore(path, tenant_run_cap=tenant_run_cap),
    )
    try:
        yield first, second
    finally:
        await first.close()
        await second.close()


@asynccontextmanager
async def open_postgres_pool(
    dsn: str, size: int = 2, **server_settings: str
) -> AsyncIterator[asyncpg.Pool]:
    pool = await asyncpg.create_pool(
        dsn, min_size=size, max_size=size, server_settings=server_settings
    )
    try:
        yield pool
    finally:
        await pool.close()


@asynccontextmanager
async def open_postgres_stores(
    dsn: str, *, tenant_run_cap: int | None = None
) -> AsyncIterator[StorePair]:
    async with open_postgres_pool(dsn) as pool:
        store = PostgresStore(pool, tenant_run_cap=tenant_run_cap)
        await store.create_schema()
        yield store, store


async def query_sqlite(path: StorePath, sql: str) -> list[Row]:
    with closing(sqlite3.connect(path)) as connection, connection:
        return connection.execute(sql).fetchall()


async def query_postgres(dsn: str, sql: str) -> list[Row]:
    connection = await asyncpg.connect(dsn)
    try:
        return [tuple(record) for record in await connection.fetch(sql)]
    finally:
        await connection.close()


async def in_fresh_postgres_schema(dsn: str) -> str:
    schema = f"isolated_{uuid.uuid4().hex}"
    await query_postgres(dsn, f'CREATE SCHEMA "{schema}"')
    address = urlsplit(dsn)
    settings = [*parse_qsl(address.query), ("search_path", schema)]
    return address._replace(query=urlencode(settings)).geturl()


@dataclass(frozen=True)
class DurableBackend:
    location: StoreLocation

    def open_stores(
        self, *, tenant_run_cap: int | None = None
    ) -> AbstractAsyncContextManager[StorePair]:
        if self.location.kind == "sqlite":
            return open_sqlite_stores(
                self.location.address, tenant_run_cap=tenant_run_cap
            )
        return open_postgres_stores(
            self.location.address, tenant_run_cap=tenant_run_cap
        )

    async def query(self, sql: str) -> list[Row]:
        if self.location.kind == "sqlite":
            return await query_sqlite(self.location.address, sql)
        return await query_postgres(self.location.address, sql)

    async def rows_in_key_order(self, tables: Sequence[str]) -> list[list[Row]]:
        return [await self.query(ROWS_IN_KEY_ORDER[table]) for table in tables]

    async def runs_schema(self) -> list[list[Row]]:
        return [
            [
                tuple(single_spaced(value) for value in row)
                for row in await self.query(sql)
            ]
            for sql in RUNS_SCHEMA[self.location.kind]
        ]


def single_spaced(value: object) -> object:
    return " ".join(value.split()) if isinstance(value, str) else value


class RecordingConnection:
    def __init__(self, connection: postgres_store.Connection, calls: list[str]) -> None:
        self._connection = connection
        self._calls = calls

    def transaction(
        self, *, isolation: str, readonly: bool
    ) -> AbstractAsyncContextManager[Any]:
        return self._connection.transaction(isolation=isolation, readonly=readonly)

    async def execute(self, query: str, *args: Any) -> str:
        self._calls.append(query)
        return await self._connection.execute(query, *args)

    async def fetchrow(self, query: str, *args: Any) -> Any:
        self._calls.append(query)
        return await self._connection.fetchrow(query, *args)

    async def fetchval(self, query: str, *args: Any) -> Any:
        self._calls.append(query)
        return await self._connection.fetchval(query, *args)

    async def fetch(self, query: str, *args: Any) -> Sequence[Any]:
        self._calls.append(query)
        return await self._connection.fetch(query, *args)


class RecordingPool:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.calls: list[str] = []

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[postgres_store.Connection]:
        async with self._pool.acquire() as connection:
            yield RecordingConnection(connection, self.calls)

    async def execute(self, query: str, *args: Any) -> str:
        self.calls.append(query)
        return await self._pool.execute(query, *args)

    async def fetchrow(self, query: str, *args: Any) -> Any:
        self.calls.append(query)
        return await self._pool.fetchrow(query, *args)

    async def fetchval(self, query: str, *args: Any) -> Any:
        self.calls.append(query)
        return await self._pool.fetchval(query, *args)

    async def fetch(self, query: str, *args: Any) -> Sequence[Any]:
        self.calls.append(query)
        return await self._pool.fetch(query, *args)


def trace_sqlite_statements(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    statements: list[str] = []
    connect_durable = sqlite_store.connect_durable

    def traced_connect(path: str) -> sqlite3.Connection:
        connection = connect_durable(path)
        connection.set_trace_callback(statements.append)
        return connection

    monkeypatch.setattr(sqlite_store, "connect_durable", traced_connect)
    return statements


@asynccontextmanager
async def open_counted_catalog(
    location: StoreLocation, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[tuple[Store, RunCatalog, list[str]]]:
    if location.kind == "sqlite":
        statements = trace_sqlite_statements(monkeypatch)
        store = SQLiteStore(location.address)
        try:
            yield store, store, statements
        finally:
            await store.close()
        return
    async with open_postgres_pool(location.address) as pool:
        recording = RecordingPool(pool)
        postgres = PostgresStore(recording)
        await postgres.create_schema()
        yield postgres, postgres, recording.calls


def as_catalog(store: Store) -> RunCatalog:
    assert isinstance(store, RunCatalog), store
    return store


async def create_run(
    store: Store,
    tenant: str,
    run_id: str,
    *,
    parent_run_id: str | None = None,
    closes: bool = False,
) -> None:
    parent = None if parent_run_id is None else Parent(parent_run_id, CHILD_EFFECT)
    await store.create(
        tenant, run_id, (NEXT_ENTRY,), JOURNAL_VERSION, closes=closes, parent=parent
    )


def copy_v1_sqlite_store(path: StorePath) -> DurableBackend:
    shutil.copyfile(V1_SQLITE_STORE, path)
    return DurableBackend(StoreLocation("sqlite", os.fspath(path)))


async def load_v1_postgres_store(bare_database_dsn: str) -> DurableBackend:
    await run_on_server(bare_database_dsn, V1_POSTGRES_DUMP.read_text(encoding="utf-8"))
    return DurableBackend(StoreLocation("postgres", bare_database_dsn))
