import argparse
import asyncio
import json
import os
import sqlite3
from collections.abc import Awaitable, Callable
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from crash_child import SchemaStore, StoreLocation, open_store
from fake_provider import (
    FakeProvider,
    Reply,
    ReplyScript,
    openai_text,
    openai_tool_calls,
    reply_by_instructions,
)
from tracing_harness import deterministic_clock

from conformance.driver import drift_golden_path
from hawser_agents import (
    Agent,
    Permissions,
    ProviderConfig,
    Providers,
    Rule,
    RunResult,
    tool,
)
from hawser_agents.stores import Store

API_KEY = "sk-test-store-fixtures"
MODEL = "gpt-5.5"
SQLITE_FILE_SUFFIXES = ("", "-wal", "-shm")
ROLLBACK_JOURNAL_MODE = "DELETE"

TENANT = "fixture"
COMPLETED_TREE = "tree-completed"
SUSPENDED_TREE = "tree-suspended"
APPROVAL_CALL = "call_report"
COMPLETED = "completed"
SUSPENDED = "suspended"
TREE_JOURNAL_VERSION = 2
PARENT_INSTRUCTIONS = "You are the parent."
CHILD_INSTRUCTIONS = "You are the child."
CHILD_TOOL = "child"
FINISHED_DRIFT_SCENARIO = "trim"
OPEN_DRIFT_SCENARIO = "approval"
APPROVAL_REQUESTED = "approval_requested"
DRIFT_JOURNAL_VERSION = 1

FixtureWriter = Callable[[SchemaStore], Awaitable[None]]


@dataclass(frozen=True)
class DriftRun:
    tenant: str
    run_id: str
    entries: tuple[str, ...]
    closed: bool


@tool
async def get_weather(city: str) -> str:
    return f"18 celsius in {city}"


@tool(requires_approval=True)
async def send_report(summary: str) -> str:
    return f"sent: {summary}"


def deterministic_providers(provider_url: str) -> Providers:
    config = ProviderConfig(base_url=provider_url, api_key=API_KEY)
    return Providers(
        openai=config, anthropic=config, clock=deterministic_clock(asyncio.sleep)
    )


def ask_child(text: str) -> Reply:
    return openai_tool_calls(("call_child", CHILD_TOOL, {"input": text}))


WEATHER_TASK = reply_by_instructions(
    {
        PARENT_INSTRUCTIONS: {
            0: ask_child("What is the weather in Oslo?"),
            1: openai_text("The child says it is 18 celsius in Oslo."),
        },
        CHILD_INSTRUCTIONS: {
            0: openai_tool_calls(("call_weather", "get_weather", {"city": "Oslo"})),
            1: openai_text("18 celsius in Oslo."),
        },
    }
)
APPROVAL_TASK = reply_by_instructions(
    {
        PARENT_INSTRUCTIONS: {
            0: ask_child("Send the weather report."),
            1: openai_text("The child sent the weather report."),
        },
        CHILD_INSTRUCTIONS: {
            0: openai_tool_calls((APPROVAL_CALL, "send_report", {"summary": "sunny"})),
            1: openai_text("The weather report is sent."),
        },
    }
)


def fixture_tree(store: Store, provider_url: str) -> Agent:
    providers = deterministic_providers(provider_url)
    child = Agent(
        CHILD_TOOL,
        MODEL,
        CHILD_INSTRUCTIONS,
        (get_weather, send_report),
        providers=providers,
    )
    return Agent(
        "parent",
        MODEL,
        PARENT_INSTRUCTIONS,
        (child.as_tool(description="Ask the child"),),
        store=store,
        providers=providers,
        permissions=Permissions(allow=[Rule(CHILD_TOOL)]),
    )


def require_tree_status(result: RunResult, expected_status: str) -> None:
    found = (result.status, tuple(child.status for child in result.children))
    if found != (expected_status, (expected_status,)):
        raise RuntimeError(
            f"tree {result.run_id!r} is {found}, expected {expected_status!r}"
            " for the root and its one child"
        )


async def run_tree_to_status(
    store: Store, task: ReplyScript, input: str, run_id: str, expected_status: str
) -> None:
    with FakeProvider((), reply_to=task) as fake:
        tree = fixture_tree(store, fake.url)
        result = await tree.run(input, run_id=run_id, tenant=TENANT)
    require_tree_status(result, expected_status)


async def write_runs(store: Store) -> None:
    await run_tree_to_status(
        store, WEATHER_TASK, "Ask the child for the weather.", COMPLETED_TREE, COMPLETED
    )
    await run_tree_to_status(
        store,
        APPROVAL_TASK,
        "Have the child send the report.",
        SUSPENDED_TREE,
        SUSPENDED,
    )


async def require_schema_version(store: SchemaStore, expected: int) -> None:
    found = (await store.migrate(dry_run=True)).found
    if found != expected:
        raise RuntimeError(
            f"the SDK writes store schema version {found}, expected {expected}"
        )


async def write_fixture_runs(store: SchemaStore, schema_version: int) -> None:
    await write_runs(store)
    await require_schema_version(store, schema_version)


def schema_fixture_writer(schema_version: int) -> FixtureWriter:
    async def write(store: SchemaStore) -> None:
        await write_fixture_runs(store, schema_version)

    return write


def drift_golden(name: str) -> tuple[str, ...]:
    return tuple(drift_golden_path(name).read_text(encoding="utf-8").splitlines())


def through_first_approval_request(entries: tuple[str, ...]) -> tuple[str, ...]:
    for index, entry in enumerate(entries):
        if json.loads(entry)["type"] == APPROVAL_REQUESTED:
            return entries[: index + 1]
    raise RuntimeError("the drift approval golden requests no approval")


def drift_run(entries: tuple[str, ...], closed: bool) -> DriftRun:
    run_started = json.loads(entries[0])
    return DriftRun(run_started["tenant"], run_started["run_id"], entries, closed)


def drift_runs() -> tuple[DriftRun, ...]:
    return (
        drift_run(drift_golden(FINISHED_DRIFT_SCENARIO), closed=True),
        drift_run(
            through_first_approval_request(drift_golden(OPEN_DRIFT_SCENARIO)),
            closed=False,
        ),
    )


async def write_drift_runs(store: SchemaStore) -> None:
    for run in drift_runs():
        await store.create(
            run.tenant,
            run.run_id,
            run.entries,
            DRIFT_JOURNAL_VERSION,
            closes=run.closed,
            parent=None,
        )


def switch_to_rollback_journal(path: Path) -> None:
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        connection.execute(f"PRAGMA journal_mode = {ROLLBACK_JOURNAL_MODE}")


async def write_sqlite_fixture(path: Path, write: FixtureWriter) -> None:
    for suffix in SQLITE_FILE_SUFFIXES:
        path.with_name(path.name + suffix).unlink(missing_ok=True)
    async with open_store(StoreLocation("sqlite", str(path))) as store:
        await write(store)
    switch_to_rollback_journal(path)


async def write_sqlite_store(path: Path, schema_version: int) -> None:
    await write_sqlite_fixture(path, schema_fixture_writer(schema_version))


async def write_sqlite_drift_store(path: Path) -> None:
    await write_sqlite_fixture(path, write_drift_runs)


async def write_postgres_fixture(dsn: str, write: FixtureWriter) -> None:
    async with open_store(StoreLocation("postgres", dsn)) as store:
        await write(store)


async def write_stores(
    sqlite_path: Path, postgres_dsn: str, write: FixtureWriter
) -> None:
    await write_sqlite_fixture(sqlite_path, write)
    await write_postgres_fixture(postgres_dsn, write)


def postgres_dsn(variable: str) -> str:
    dsn = os.environ.get(variable, "")
    if not dsn:
        raise SystemExit(f"environment variable {variable} is unset or empty")
    return dsn


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Write the SQLite and Postgres store fixtures of one store schema"
        " version, failing when the SDK writes another version, or the drift"
        " fixtures that hold the drift goldens at the SDK's schema version."
    )
    fixture = parser.add_mutually_exclusive_group(required=True)
    fixture.add_argument("--schema-version", type=int)
    fixture.add_argument("--drift", action="store_true")
    parser.add_argument("--sqlite", type=Path, required=True)
    parser.add_argument("--postgres-env", metavar="VAR", required=True)
    arguments = parser.parse_args()
    write = (
        write_drift_runs
        if arguments.drift
        else schema_fixture_writer(arguments.schema_version)
    )
    asyncio.run(
        write_stores(arguments.sqlite, postgres_dsn(arguments.postgres_env), write)
    )


if __name__ == "__main__":
    main()
