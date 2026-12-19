import asyncio
import os
import sqlite3
import subprocess
import sys
from collections.abc import Mapping
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from crash_child import StoreLocation, open_schema_store
from store_harness import (
    CURRENT_SCHEMA_VERSION,
    MARK_SCHEMA_NEWER,
    NEWER_SCHEMA_VERSION,
    SCHEMA_DESCRIPTION,
    SCHEMA_VERSION,
    SELECT_RUNS,
    UNWRITTEN_SCHEMA_VERSION,
    DurableBackend,
    query_postgres,
    query_sqlite,
)

from hawser_agents import MigrationReport, StoreSchemaNewer
from hawser_agents.migrate import main

CLI = Path(sys.executable).with_name("hawser-agents-migrate")
PROCESS_TIMEOUT_S = 60
DSN_ENV = "HAWSER_AGENTS_MIGRATE_TEST_DSN"
ROLLBACK_JOURNAL_MODE = "delete"
UNKNOWN_ROLE = "hawser_agents_nobody"
WRONG_PASSWORD = "wrong-pa55word-do-not-leak"
COUNT_TENANT_ROWS = "SELECT count(*) FROM hawser_agents_tenants"
POSTGRES_BY_ENV = ["--postgres-env", DSN_ENV]
MEMORY_DIMENSIONS_8_AND_3 = ["--memory-dimensions", "8", "--memory-dimensions", "3"]
MEMORY_HNSW_INDEXES = ("hawser_agents_memory_hnsw_8", "hawser_agents_memory_hnsw_3")
MEMORY_TABLE_EXISTS = "SELECT to_regclass('hawser_agents_memory') IS NOT NULL"
MEMORY_MARKER = "SELECT version FROM hawser_agents_memory_schema"
SELECT_HNSW_INDEXES = (
    "SELECT indexname FROM pg_indexes "
    "WHERE indexname LIKE 'hawser_agents_memory_hnsw_%' ORDER BY indexname"
)
WITHOUT_ASYNCPG = (
    "import sys; sys.modules['asyncpg'] = None; "
    "from hawser_agents.migrate import main; sys.exit(main(sys.argv[1:]))"
)


async def migrated(
    location: StoreLocation, *, dry_run: bool = False
) -> MigrationReport:
    async with open_schema_store(location) as store:
        return await store.migrate(dry_run=dry_run)


def cli_arguments(
    location: StoreLocation, monkeypatch: pytest.MonkeyPatch
) -> list[str]:
    if location.kind == "sqlite":
        return ["--sqlite", location.address]
    monkeypatch.setenv(DSN_ENV, location.address)
    return ["--postgres-env", DSN_ENV]


def run_cli(
    command: list[str], extra_env: Mapping[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command,
        env={**os.environ, **(extra_env or {})},
        capture_output=True,
        text=True,
        timeout=PROCESS_TIMEOUT_S,
        check=False,
    )


def test_migrate_empty_store_creates_current_schema(durable: DurableBackend) -> None:
    location = durable.location

    async def scenario() -> None:
        report = await migrated(location)
        assert (report.found, report.target, report.applied) == (
            0,
            CURRENT_SCHEMA_VERSION,
            True,
        )
        assert report.steps
        assert await durable.query(SCHEMA_VERSION[location.kind]) == [
            (CURRENT_SCHEMA_VERSION,)
        ]
        assert await durable.query(COUNT_TENANT_ROWS) == [(0,)]
        assert await durable.query(SELECT_RUNS) == []

    asyncio.run(scenario())


def test_migrate_current_store_has_nothing_to_do(
    durable: DurableBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    location = durable.location
    description = SCHEMA_DESCRIPTION[location.kind]

    async def create_schema() -> None:
        async with open_schema_store(location) as store:
            await store.create_schema()

    asyncio.run(create_schema())
    created_schema = asyncio.run(durable.query(description))

    assert asyncio.run(migrated(location)) == MigrationReport(
        found=CURRENT_SCHEMA_VERSION,
        target=CURRENT_SCHEMA_VERSION,
        steps=(),
        applied=False,
    )
    assert main(cli_arguments(location, monkeypatch)) == 0
    assert asyncio.run(durable.query(description)) == created_schema


def test_migrate_dry_run_writes_nothing(durable: DurableBackend) -> None:
    location = durable.location

    async def scenario() -> None:
        planned = await migrated(location, dry_run=True)
        assert planned.steps
        assert (planned.found, planned.target, planned.applied) == (
            0,
            CURRENT_SCHEMA_VERSION,
            False,
        )
        assert await durable.query(SCHEMA_DESCRIPTION[location.kind]) == []
        assert (await migrated(location)).steps == planned.steps

    asyncio.run(scenario())


def test_sqlite_dry_run_of_a_missing_file_creates_nothing(tmp_path: Path) -> None:
    location = StoreLocation("sqlite", str(tmp_path / "typo.sqlite3"))

    planned = asyncio.run(migrated(location, dry_run=True))

    assert (planned.found, planned.applied) == (0, False)
    assert planned.steps
    assert list(tmp_path.iterdir()) == []


def test_sqlite_dry_run_leaves_the_journal_mode_alone(sqlite_path: Path) -> None:
    location = StoreLocation("sqlite", str(sqlite_path))
    with closing(sqlite3.connect(sqlite_path)) as connection, connection:
        connection.execute("CREATE TABLE unrelated (id INTEGER)")

    planned = asyncio.run(migrated(location, dry_run=True))

    assert planned.steps
    assert asyncio.run(query_sqlite(sqlite_path, "PRAGMA journal_mode")) == [
        (ROLLBACK_JOURNAL_MODE,)
    ]


def test_newer_store_migrate_refused(
    sqlite_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = DurableBackend(StoreLocation("sqlite", str(sqlite_path)))

    async def make_newer_store() -> None:
        async with open_schema_store(store.location) as schema_store:
            await schema_store.create_schema()
        await store.query(MARK_SCHEMA_NEWER["sqlite"])

    asyncio.run(make_newer_store())
    schema_before = asyncio.run(store.query(SCHEMA_DESCRIPTION["sqlite"]))

    with pytest.raises(StoreSchemaNewer):
        asyncio.run(migrated(store.location))
    assert main(["--sqlite", str(sqlite_path)]) == 1
    assert "StoreSchemaNewer" in capsys.readouterr().err
    assert asyncio.run(store.query(SCHEMA_VERSION["sqlite"])) == [
        (NEWER_SCHEMA_VERSION,)
    ]
    assert asyncio.run(store.query(SCHEMA_DESCRIPTION["sqlite"])) == schema_before


def test_migrate_refuses_a_schema_version_no_release_wrote(sqlite_path: Path) -> None:
    backend = DurableBackend(StoreLocation("sqlite", str(sqlite_path)))
    asyncio.run(backend.query(f"PRAGMA user_version = {UNWRITTEN_SCHEMA_VERSION}"))

    with pytest.raises(ValueError, match="not a version hawser-agents ever wrote"):
        asyncio.run(migrated(backend.location))
    assert asyncio.run(backend.query(SCHEMA_VERSION["sqlite"])) == [
        (UNWRITTEN_SCHEMA_VERSION,)
    ]


def test_cli_postgres_env_bad_password_hides_dsn(postgres_dsn: str) -> None:
    address = urlsplit(postgres_dsn)
    credentials = f"{UNKNOWN_ROLE}:{WRONG_PASSWORD}"
    bad_dsn = address._replace(
        netloc=f"{credentials}@{address.hostname}:{address.port}"
    ).geturl()

    completed = run_cli([str(CLI), "--postgres-env", DSN_ENV], {DSN_ENV: bad_dsn})

    output = completed.stdout + completed.stderr
    assert completed.returncode == 1, output
    assert "InvalidAuthorizationSpecificationError" in output
    for secret in (bad_dsn, WRONG_PASSWORD, UNKNOWN_ROLE):
        assert secret not in output


def test_cli_env_var_unset(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv(DSN_ENV, raising=False)

    assert main(["--postgres-env", DSN_ENV]) == 1
    assert DSN_ENV in capsys.readouterr().err


COMMAND_LINE_DSN = (
    f"postgresql://{UNKNOWN_ROLE}:{WRONG_PASSWORD}@127.0.0.1:1/hawser_agents"
)


@pytest.mark.parametrize(
    "argv",
    [
        ["--postgres-env", COMMAND_LINE_DSN],
        ["--postgres-env", DSN_ENV, COMMAND_LINE_DSN],
    ],
    ids=["dsn-as-variable-name", "dsn-as-extra-argument"],
)
def test_cli_dsn_on_command_line_refused_without_echo(
    argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(argv) == 1
    error_output = capsys.readouterr().err
    for secret in (COMMAND_LINE_DSN, WRONG_PASSWORD, UNKNOWN_ROLE):
        assert secret not in error_output


def test_cli_driver_missing(postgres_dsn: str) -> None:
    completed = run_cli(
        [sys.executable, "-c", WITHOUT_ASYNCPG, "--postgres-env", DSN_ENV],
        {DSN_ENV: postgres_dsn},
    )

    assert completed.returncode == 2, completed.stderr


def test_cli_memory_dimensions_migrate_memory_schema_and_each_index(
    vector_database_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv(DSN_ENV, vector_database_dsn)
    two_dimensions = [*POSTGRES_BY_ENV, *MEMORY_DIMENSIONS_8_AND_3]

    assert main([*two_dimensions, "--dry-run"]) == 0
    planned = capsys.readouterr().out
    assert "memory schema version found: 0, target: 1" in planned
    for index in MEMORY_HNSW_INDEXES:
        assert f"step: create index {index}" in planned
    assert asyncio.run(query_postgres(vector_database_dsn, MEMORY_TABLE_EXISTS)) == [
        (False,)
    ]

    assert main(two_dimensions) == 0
    capsys.readouterr()
    assert asyncio.run(query_postgres(vector_database_dsn, MEMORY_MARKER)) == [(1,)]
    assert asyncio.run(query_postgres(vector_database_dsn, SELECT_HNSW_INDEXES)) == [
        (index,) for index in sorted(MEMORY_HNSW_INDEXES)
    ]

    assert main(two_dimensions) == 0
    rerun = capsys.readouterr().out
    assert "memory schema version found: 1, target: 1" in rerun
    assert "step:" not in rerun


def test_cli_without_memory_dimensions_leaves_memory_schema_alone(
    vector_database_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(DSN_ENV, vector_database_dsn)

    assert main(POSTGRES_BY_ENV) == 0

    assert asyncio.run(query_postgres(vector_database_dsn, MEMORY_TABLE_EXISTS)) == [
        (False,)
    ]


def test_cli_memory_dimensions_name_the_missing_extension(
    bare_database_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv(DSN_ENV, bare_database_dsn)

    assert main([*POSTGRES_BY_ENV, "--memory-dimensions", "8"]) == 1

    error_output = capsys.readouterr().err
    assert "MemoryExtensionMissing" in error_output
    assert "CREATE EXTENSION vector" in error_output


@pytest.mark.parametrize(
    "argv",
    [
        ["--sqlite", "journal.sqlite3", "--memory-dimensions", "8"],
        [*POSTGRES_BY_ENV, "--memory-dimensions", "0"],
        [*POSTGRES_BY_ENV, "--memory-dimensions", "2001"],
        [*POSTGRES_BY_ENV, "--memory-dimensions", "eight"],
    ],
    ids=["sqlite", "zero", "above-2000", "not-a-number"],
)
def test_cli_memory_dimensions_usage_errors(
    argv: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv(DSN_ENV, raising=False)

    with pytest.raises(SystemExit) as usage_error:
        main(argv)

    assert usage_error.value.code == 2
    assert list(tmp_path.iterdir()) == []


def test_cli_sqlite_happy_path(sqlite_path: Path) -> None:
    path = str(sqlite_path)
    backend = DurableBackend(StoreLocation("sqlite", path))

    dry_run = run_cli([str(CLI), "--sqlite", path, "--dry-run"])
    assert dry_run.returncode == 0, dry_run.stderr
    assert f"create schema version {CURRENT_SCHEMA_VERSION}" in dry_run.stdout
    assert asyncio.run(backend.query(SCHEMA_VERSION["sqlite"])) == [(0,)]

    applied = run_cli([str(CLI), "--sqlite", path])
    assert applied.returncode == 0, applied.stderr
    assert asyncio.run(backend.query(SCHEMA_VERSION["sqlite"])) == [
        (CURRENT_SCHEMA_VERSION,)
    ]
