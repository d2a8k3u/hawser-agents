import argparse
import asyncio
import os
import sqlite3
from contextlib import closing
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


def switch_to_rollback_journal(path: Path) -> None:
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        connection.execute(f"PRAGMA journal_mode = {ROLLBACK_JOURNAL_MODE}")


async def write_sqlite_store(path: Path, schema_version: int) -> None:
    for suffix in SQLITE_FILE_SUFFIXES:
        path.with_name(path.name + suffix).unlink(missing_ok=True)
    async with open_store(StoreLocation("sqlite", str(path))) as store:
        await write_fixture_runs(store, schema_version)
    switch_to_rollback_journal(path)


async def write_postgres_store(dsn: str, schema_version: int) -> None:
    async with open_store(StoreLocation("postgres", dsn)) as store:
        await write_fixture_runs(store, schema_version)


async def write_stores(
    sqlite_path: Path, postgres_dsn: str, schema_version: int
) -> None:
    await write_sqlite_store(sqlite_path, schema_version)
    await write_postgres_store(postgres_dsn, schema_version)


def postgres_dsn(variable: str) -> str:
    dsn = os.environ.get(variable, "")
    if not dsn:
        raise SystemExit(f"environment variable {variable} is unset or empty")
    return dsn


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Write the SQLite and Postgres store fixtures of one store schema"
        " version; fails when the SDK writes another version."
    )
    parser.add_argument("--schema-version", type=int, required=True)
    parser.add_argument("--sqlite", type=Path, required=True)
    parser.add_argument("--postgres-env", metavar="VAR", required=True)
    arguments = parser.parse_args()
    asyncio.run(
        write_stores(
            arguments.sqlite,
            postgres_dsn(arguments.postgres_env),
            arguments.schema_version,
        )
    )


if __name__ == "__main__":
    main()
