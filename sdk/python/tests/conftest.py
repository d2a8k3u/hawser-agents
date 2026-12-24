import asyncio
import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from functools import partial
from pathlib import Path

import pytest
from crash_child import StoreLocation
from store_harness import (
    DurableBackend,
    OpenStores,
    in_fresh_postgres_schema,
    open_memory_stores,
    open_postgres_stores,
    open_sqlite_stores,
)

from postgres_database import (
    create_database,
    database_dsn,
    drop_database,
    run_on_server,
)

PG_DSN_ENV = "HAWSER_AGENTS_PG_DSN"
SKIP_POSTGRES_ENV = "HAWSER_AGENTS_SKIP_POSTGRES"
SKIP_POSTGRES_ENABLED = "1"
POSTGRES_MARK = "postgres"
POSTGRES_FIXTURES = frozenset({"postgres_dsn", "bare_database_dsn"})
DATABASE_PREFIX = "hawser_agents_py"
QUICK_BACKOFF_BASE_S = 0.01


def _skipping_postgres() -> bool:
    return os.environ.get(SKIP_POSTGRES_ENV) == SKIP_POSTGRES_ENABLED


def _uses_postgres_fixture(item: pytest.Item) -> bool:
    return isinstance(item, pytest.Function) and not POSTGRES_FIXTURES.isdisjoint(
        item.fixturenames
    )


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    skip = pytest.mark.skip(reason=f"{SKIP_POSTGRES_ENV}={SKIP_POSTGRES_ENABLED}")
    for item in items:
        if _uses_postgres_fixture(item):
            item.add_marker(POSTGRES_MARK)
        if _skipping_postgres() and item.get_closest_marker(POSTGRES_MARK):
            item.add_marker(skip)


def _server_dsn() -> str:
    if _skipping_postgres():
        pytest.fail(
            f"a test reached Postgres under {SKIP_POSTGRES_ENV}={SKIP_POSTGRES_ENABLED};"
            f" mark it with @pytest.mark.{POSTGRES_MARK}"
        )
    server_dsn = os.environ.get(PG_DSN_ENV)
    if not server_dsn:
        pytest.fail(
            f"{PG_DSN_ENV} is not set; start Postgres with scripts/pg-test.sh up"
        )
    return server_dsn


@contextmanager
def _temporary_database(server_dsn: str) -> Iterator[str]:
    database = asyncio.run(create_database(server_dsn, DATABASE_PREFIX))
    try:
        yield database_dsn(server_dsn, database)
    finally:
        asyncio.run(drop_database(server_dsn, database))


@pytest.fixture(scope="session")
def postgres_dsn() -> Iterator[str]:
    with _temporary_database(_server_dsn()) as dsn:
        yield dsn


@pytest.fixture
def isolated_postgres_dsn(postgres_dsn: str) -> str:
    return asyncio.run(in_fresh_postgres_schema(postgres_dsn))


@pytest.fixture
def bare_database_dsn() -> Iterator[str]:
    with _temporary_database(_server_dsn()) as dsn:
        yield dsn


@pytest.fixture
def vector_database_dsn(bare_database_dsn: str) -> str:
    asyncio.run(run_on_server(bare_database_dsn, "CREATE EXTENSION vector"))
    return bare_database_dsn


@pytest.fixture
def quick_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "hawser_agents.mcp.retry.RETRY_BACKOFF_BASE_S", QUICK_BACKOFF_BASE_S
    )
    monkeypatch.setattr(
        "hawser_agents.mcp.stdio_transport.RESPAWN_BACKOFF_BASE_S",
        QUICK_BACKOFF_BASE_S,
    )


@pytest.fixture
def run_id() -> str:
    return uuid.uuid4().hex


@pytest.fixture
def sqlite_path(tmp_path: Path) -> Path:
    return tmp_path / "journal.sqlite3"


@pytest.fixture(
    params=["memory", "sqlite", pytest.param("postgres", marks=pytest.mark.postgres)]
)
def open_stores(request: pytest.FixtureRequest, sqlite_path: Path) -> OpenStores:
    if request.param == "memory":
        return open_memory_stores
    if request.param == "sqlite":
        return partial(open_sqlite_stores, sqlite_path)
    return partial(
        open_postgres_stores, request.getfixturevalue("isolated_postgres_dsn")
    )


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=pytest.mark.postgres)])
def durable(request: pytest.FixtureRequest, sqlite_path: Path) -> DurableBackend:
    if request.param == "sqlite":
        return DurableBackend(StoreLocation("sqlite", str(sqlite_path)))
    dsn: str = request.getfixturevalue("isolated_postgres_dsn")
    return DurableBackend(StoreLocation("postgres", dsn))
