import argparse
import asyncio
import os
import re
import sqlite3
import sys
from collections.abc import Coroutine, Sequence
from typing import Any

from hawser_agents.errors import HawserAgentsError
from hawser_agents.memory import (
    MAX_DIMENSIONS,
    MIN_DIMENSIONS,
    checked_dimensions,
    migrate_memory,
)
from hawser_agents.stores.contract import MigrationReport
from hawser_agents.stores.postgres import PostgresStore
from hawser_agents.stores.sqlite import SQLiteStore

SchemaReports = dict[str, MigrationReport]

PROGRAM = "hawser-agents-migrate"
STORE_SCHEMA = "schema"
MEMORY_SCHEMA = "memory schema"
POSTGRES_DRIVER = "asyncpg"
EXIT_DONE = 0
EXIT_FAILED = 1
EXIT_DRIVER_MISSING = 2
POOL_SIZE = 1
LOCK_NOT_AVAILABLE_SQLSTATE = "55P03"
LOCK_HELD_ADVICE = ": another session holds a lock: stop the app, then rerun migrate"
ENVIRONMENT_VARIABLE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
STORE_FAILURES: tuple[type[Exception], ...] = (
    HawserAgentsError,
    sqlite3.Error,
    OSError,
    ValueError,
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=PROGRAM,
        description="Upgrade a hawser-agents store to the current schema version.",
    )
    store = parser.add_mutually_exclusive_group(required=True)
    store.add_argument("--sqlite", metavar="PATH", help="path of the SQLite store")
    store.add_argument(
        "--postgres-env",
        metavar="VAR",
        help="name of the environment variable that holds the Postgres DSN",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="list the steps without writing"
    )
    parser.add_argument(
        "--memory-dimensions",
        metavar="N",
        type=_memory_dimensions,
        action="append",
        default=[],
        help=(
            "also migrate the memory schema and create its index for vectors of "
            "N dimensions; repeatable, needs --postgres-env"
        ),
    )
    return parser


def _memory_dimensions(argument: str) -> int:
    try:
        return checked_dimensions(int(argument))
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"takes a whole number from {MIN_DIMENSIONS} to {MAX_DIMENSIONS}"
        ) from error


def _outcome(report: MigrationReport) -> str:
    if report.applied:
        return "migrated"
    if report.steps:
        return "dry run, nothing written"
    return "already current, nothing to do"


def report_lines(report: MigrationReport, schema: str = STORE_SCHEMA) -> list[str]:
    return [
        f"{schema} version found: {report.found}, target: {report.target}",
        *(f"step: {step}" for step in report.steps),
        _outcome(report),
    ]


def _sqlstate(error: BaseException) -> str | None:
    cause: BaseException | None = error
    while cause is not None:
        sqlstate = getattr(cause, "sqlstate", None)
        if isinstance(sqlstate, str):
            return sqlstate
        cause = cause.__cause__
    return None


def failure_line(error: Exception) -> str:
    sqlstate = _sqlstate(error)
    code = f" (SQLSTATE {sqlstate})" if sqlstate is not None else ""
    own_message = f": {error}" if isinstance(error, HawserAgentsError) else ""
    advice = LOCK_HELD_ADVICE if sqlstate == LOCK_NOT_AVAILABLE_SQLSTATE else ""
    return f"failed: {type(error).__name__}{code}{own_message}{advice}"


async def _migrate_sqlite(path: str, dry_run: bool) -> SchemaReports:
    store = SQLiteStore(path)
    try:
        return {STORE_SCHEMA: await store.migrate(dry_run=dry_run)}
    finally:
        await store.close()


async def _migrate_postgres(
    dsn: str, dry_run: bool, memory_dimensions: Sequence[int]
) -> SchemaReports:
    import asyncpg

    pool = await asyncpg.create_pool(dsn, min_size=POOL_SIZE, max_size=POOL_SIZE)
    try:
        reports = {STORE_SCHEMA: await PostgresStore(pool).migrate(dry_run=dry_run)}
        if memory_dimensions:
            reports[MEMORY_SCHEMA] = await migrate_memory(
                pool, memory_dimensions, dry_run=dry_run
            )
        return reports
    finally:
        await pool.close()


def _fail(message: str, exit_code: int) -> int:
    print(f"{PROGRAM}: {message}", file=sys.stderr)
    return exit_code


def _run(
    migration: Coroutine[Any, Any, SchemaReports],
    failures: tuple[type[Exception], ...],
) -> int:
    try:
        reports = asyncio.run(migration)
    except failures as error:
        return _fail(failure_line(error), EXIT_FAILED)
    for schema, report in reports.items():
        for line in report_lines(report, schema):
            print(line)
    return EXIT_DONE


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    arguments, unrecognized = parser.parse_known_args(argv)
    if unrecognized:
        return _fail(
            "unrecognized arguments; a DSN is passed only through --postgres-env VAR",
            EXIT_FAILED,
        )
    dry_run: bool = arguments.dry_run
    memory_dimensions: list[int] = arguments.memory_dimensions
    if arguments.sqlite is not None:
        if memory_dimensions:
            parser.error("--memory-dimensions needs --postgres-env")
        return _run(_migrate_sqlite(arguments.sqlite, dry_run), STORE_FAILURES)
    dsn_variable: str = arguments.postgres_env
    if not ENVIRONMENT_VARIABLE_NAME.fullmatch(dsn_variable):
        return _fail(
            "--postgres-env takes the name of an environment variable, not a DSN",
            EXIT_FAILED,
        )
    dsn = os.environ.get(dsn_variable)
    if not dsn:
        return _fail(f"environment variable {dsn_variable} is not set", EXIT_FAILED)
    try:
        import asyncpg
    except ModuleNotFoundError as error:
        if error.name != POSTGRES_DRIVER:
            raise
        return _fail(
            "the Postgres driver is missing, install hawser-agents[postgres]",
            EXIT_DRIVER_MISSING,
        )
    driver_failures = (asyncpg.PostgresError, asyncpg.InterfaceError)
    return _run(
        _migrate_postgres(dsn, dry_run, memory_dimensions),
        (*STORE_FAILURES, *driver_failures),
    )
