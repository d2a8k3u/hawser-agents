import asyncio
import json
import os
import tempfile
from collections import Counter
from collections.abc import Mapping
from pathlib import Path
from typing import Protocol

from hawser_agents import (
    Agent,
    Budgets,
    ModelSettings,
    Providers,
    RunResult,
    SQLiteStore,
    tool,
)
from hawser_agents.stores.contract import DEFAULT_TENANT

LIVE_TOKEN_BUDGET = 200_000
RUN_TIMEOUT_S = 300.0
SCRATCH_PARENT_VAR = "HAWSER_AGENTS_LIVE_DIR"
TWO_TOOLS_INSTRUCTIONS = (
    "Use the tools. After the last tool result, reply with the answer"
    " and call no more tools."
)
TWO_TOOLS_ITEM = "blue lamp"
TWO_TOOLS_SHELF = "K7"
TWO_TOOLS_ANSWER = "418"
TWO_TOOLS_INPUT = (
    f"How many units are on the shelf that holds the {TWO_TOOLS_ITEM}?"
    " Call find_shelf first, then count_units with its result, each exactly once."
)
EXPECTED_TOOL_RETURNS = 2


@tool
def find_shelf(item: str) -> str:
    """Return the shelf that holds an item."""
    if item != TWO_TOOLS_ITEM:
        raise ValueError(f"unknown item {item}")
    return TWO_TOOLS_SHELF


@tool
def count_units(shelf: str) -> str:
    """Return the number of units on a shelf."""
    if shelf != TWO_TOOLS_SHELF:
        raise ValueError(f"unknown shelf {shelf}")
    return TWO_TOOLS_ANSWER


@tool
def add(a: int, b: int) -> int:
    """Add two integers."""
    return a + b


@tool
def multiply(a: int, b: int) -> int:
    """Multiply two integers."""
    return a * b


class Runner(Protocol):
    async def run(self, input: str) -> RunResult: ...


def scratch_directory() -> Path:
    parent = os.environ.get(SCRATCH_PARENT_VAR)
    if parent is not None:
        Path(parent).mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix="hawser-agents-live-", dir=parent))


async def run_live(
    agent: Runner, input: str, timeout_s: float = RUN_TIMEOUT_S
) -> RunResult:
    limit = asyncio.timeout(timeout_s)
    try:
        async with limit:
            return await agent.run(input)
    except TimeoutError:
        if not limit.expired():
            raise
        raise SystemExit(f"FAIL run exceeded {timeout_s} s") from None


def open_store() -> SQLiteStore:
    directory = scratch_directory()
    print(f"scratch={directory}")
    return SQLiteStore(directory / "journal.db")


def live_agent(
    model: str,
    store: SQLiteStore,
    models: Mapping[str, ModelSettings],
    providers: Providers | None = None,
) -> Agent:
    return Agent(
        name="Live Agent",
        model=model,
        instructions=TWO_TOOLS_INSTRUCTIONS,
        tools=[find_shelf, count_units, add, multiply],
        store=store,
        providers=providers,
        budgets=Budgets(tokens=LIVE_TOKEN_BUDGET),
        models=models,
    )


async def journal_entries(store: SQLiteStore, run_id: str) -> list[dict[str, object]]:
    journal = await store.load(DEFAULT_TENANT, run_id)
    if journal is None:
        raise SystemExit(f"run {run_id} has no journal")
    return [json.loads(entry) for entry in journal.entries]


def report(result: RunResult, entries: list[dict[str, object]]) -> None:
    types = Counter(entry["type"] for entry in entries)
    print(f"status={result.status} reason={result.reason}")
    print(f"output={result.output}")
    print(
        f"usage input_tokens={result.usage.input_tokens}"
        f" output_tokens={result.usage.output_tokens}"
    )
    print(f"run_id={result.run_id}")
    print(f"journal={dict(types)}")


def completed_problems(
    result: RunResult, entries: list[dict[str, object]], expected_answer: str
) -> list[str]:
    types = [entry["type"] for entry in entries]
    problems = []
    if result.status != "completed":
        problems.append(f"status {result.status}")
    if result.output is None or expected_answer not in result.output:
        problems.append("output lacks the expected answer")
    if types[-1:] != ["run_completed"]:
        problems.append("journal does not end with run_completed")
    return problems


def two_tools_problems(
    result: RunResult, entries: list[dict[str, object]]
) -> list[str]:
    problems = completed_problems(result, entries, TWO_TOOLS_ANSWER)
    tool_returns = sum(entry["type"] == "tool_returned" for entry in entries)
    if tool_returns != EXPECTED_TOOL_RETURNS:
        problems.append(f"{tool_returns} tool_returned entries")
    if result.usage.input_tokens + result.usage.output_tokens == 0:
        problems.append("no usage recorded")
    return problems


def stream_problems(streamed: str, result: RunResult) -> list[str]:
    if streamed != result.output:
        return ["streamed text differs from the run output"]
    return []


def trim_problems(entries: list[dict[str, object]]) -> list[str]:
    types = [entry["type"] for entry in entries]
    if "history_trimmed" not in types:
        return ["no history_trimmed entry"]
    problems = []
    if "tool_returned" not in types[types.index("history_trimmed") :]:
        problems.append("no tool step after history_trimmed")
    rejected = sum(
        entry["type"] == "model_failed" and entry["class"] == "rejected"
        for entry in entries
    )
    if rejected:
        problems.append(f"{rejected} model_failed entries of class rejected")
    return problems


def finish(problems: list[str]) -> None:
    if problems:
        raise SystemExit("FAIL " + "; ".join(problems))
