import asyncio
import json
import logging
from collections.abc import Callable, Coroutine, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from agent_harness import APPROVAL_CALL_ID, APPROVAL_TASK
from crash_child import USER_INPUT, build_agent, recorded_tools
from fake_provider import FakeProvider, openai_text, openai_tool_calls
from tracing_harness import captured_logs, log_text

from hawser_agents import (
    Agent,
    InMemoryStore,
    MissingApiKey,
    ModelSettings,
    ProviderConfig,
    Providers,
    RunResult,
    StartError,
    Usage,
    tool,
)
from hawser_agents.stores import Journal
from hawser_agents.stores.contract import DEFAULT_TENANT

KEY = "sk-test-api"
RUN_ID = "actor-run"
ACTOR = "ops-oncall-7f3a"
INVALID_ACTORS = {"too_long": "a" * 257, "control_character": "ops\noncall"}
ActorCall = Callable[[Agent, str], Coroutine[Any, Any, RunResult]]
ACTOR_CALLS: Mapping[str, ActorCall] = {
    "approve": lambda agent, actor: agent.approve(
        RUN_ID, APPROVAL_CALL_ID, actor=actor
    ),
    "deny": lambda agent, actor: agent.deny(RUN_ID, APPROVAL_CALL_ID, actor=actor),
    "close_run": lambda agent, actor: agent.close_run(RUN_ID, actor=actor),
}


def stored_journal(store: InMemoryStore, run_id: str) -> Journal:
    journal = asyncio.run(store.load(DEFAULT_TENANT, run_id))
    assert journal is not None
    return journal


def entry_of_type(journal: Journal, entry_type: str) -> dict[str, object]:
    entries: list[dict[str, object]] = [json.loads(entry) for entry in journal.entries]
    [entry] = [parsed for parsed in entries if parsed["type"] == entry_type]
    return entry


class CustomerDatabase:
    def __init__(self) -> None:
        self.queries: list[str] = []

    def search(self, query: str) -> list[str]:
        self.queries.append(query)
        return ["Acme", "Globex"]


def test_quickstart_example_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    db = CustomerDatabase()
    replies = [
        openai_tool_calls(
            ("call_1", "search_database", {"query": "customers"}), usage=(30, 8)
        ),
        openai_text("We have 2 customers: Acme and Globex.", usage=(52, 12)),
    ]

    with FakeProvider(replies) as fake:
        monkeypatch.setenv("OPENAI_BASE_URL", fake.url)
        monkeypatch.setenv("OPENAI_API_KEY", KEY)

        @tool
        def search_database(query: str) -> list[str]:
            """Search internal database."""
            return db.search(query)

        agent = Agent(
            name="Research Agent",
            model="gpt-5.5",
            instructions="Research the requested topic.",
            tools=[search_database],
        )

        result = asyncio.run(agent.run("Find information about our customers"))

    assert db.queries == ["customers"]
    assert json.loads(fake.requests[1].body)["messages"][-1] == {
        "role": "tool",
        "tool_call_id": "call_1",
        "content": '["Acme","Globex"]',
    }
    assert result.status == "completed"
    assert result.output == "We have 2 customers: Acme and Globex."
    assert result.usage == Usage(input_tokens=82, output_tokens=20)


@tool
def lookup(query: str) -> str:
    return query


LOOPBACK_PROVIDERS = Providers(
    openai=ProviderConfig(base_url="http://127.0.0.1:9", api_key=KEY)
)
START_REJECTIONS: dict[str, tuple[dict[str, Any], str, type[Exception], str]] = {
    "blank_input": ({}, " \n", StartError, r"^input: must not be blank$"),
    "unresolvable_model": (
        {"model": "llama-3"},
        "hi",
        StartError,
        "cannot resolve provider",
    ),
    "duplicate_tool_name": (
        {"tools": [lookup, lookup]},
        "hi",
        StartError,
        "duplicate tool name",
    ),
    "invalid_tool_name": (
        {"tools": [replace(lookup, name="bad.name")]},
        "hi",
        StartError,
        r"tools\[0\]\.name",
    ),
    "unknown_window": ({"model": "gpt-6"}, "hi", StartError, "context_window"),
    "responses_only_model_with_tools": (
        {"model": "gpt-6-astra", "tools": [lookup]},
        "hi",
        StartError,
        "requires the Responses API",
    ),
    "missing_api_key": (
        {"providers": Providers(openai=ProviderConfig(base_url="http://127.0.0.1:9"))},
        "hi",
        MissingApiKey,
        "OPENAI_API_KEY",
    ),
    "cleartext_remote_base_url": (
        {
            "providers": Providers(
                openai=ProviderConfig(base_url="http://10.0.0.1", api_key=KEY)
            )
        },
        "hi",
        StartError,
        r"^providers\.openai\.base_url: https required off loopback$",
    ),
}


@pytest.mark.parametrize(
    ("options", "input", "error", "message"),
    START_REJECTIONS.values(),
    ids=START_REJECTIONS.keys(),
)
def test_start_rejections_write_no_rows(
    monkeypatch: pytest.MonkeyPatch,
    options: dict[str, Any],
    input: str,
    error: type[Exception],
    message: str,
) -> None:
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    store = InMemoryStore()
    agent = Agent(
        **{
            "name": "assistant",
            "model": "gpt-5.5",
            "store": store,
            "providers": LOOPBACK_PROVIDERS,
            **options,
        }
    )

    with pytest.raises(error, match=message):
        asyncio.run(agent.run(input, run_id="rejected"))

    assert asyncio.run(store.load(DEFAULT_TENANT, "rejected")) is None


UNBOUNDED_TIMEOUTS: dict[str, tuple[dict[str, Any], str]] = {
    "zero_tool_timeout": ({"tool_timeout_s": 0}, "tool_timeout_s"),
    "nan_tool_timeout": ({"tool_timeout_s": float("nan")}, "tool_timeout_s"),
    "infinite_tool_timeout": ({"tool_timeout_s": float("inf")}, "tool_timeout_s"),
    "negative_model_timeout": (
        {"models": {"gpt-5.5": ModelSettings(timeout_s=-1)}},
        r"models\['gpt-5\.5'\]\.timeout_s",
    ),
}


@pytest.mark.parametrize(
    ("options", "field"), UNBOUNDED_TIMEOUTS.values(), ids=UNBOUNDED_TIMEOUTS.keys()
)
def test_unbounded_timeouts_rejected_at_construction(
    options: dict[str, Any], field: str
) -> None:
    with pytest.raises(ValueError, match=f"^{field} must be a positive finite"):
        Agent("assistant", "gpt-5.5", providers=LOOPBACK_PROVIDERS, **options)


@pytest.mark.parametrize("actor", INVALID_ACTORS.values(), ids=INVALID_ACTORS.keys())
@pytest.mark.parametrize("call", ACTOR_CALLS.values(), ids=ACTOR_CALLS.keys())
def test_invalid_actor_rejected_before_any_write(
    call: ActorCall, actor: str, tmp_path: Path
) -> None:
    store = InMemoryStore()

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        agent = build_agent(store, fake.url, recorded_tools(tmp_path))
        asyncio.run(agent.run(USER_INPUT, run_id=RUN_ID))
        suspended = stored_journal(store, RUN_ID)
        with pytest.raises(
            ValueError,
            match="^actor: must be 1 to 256 characters without control characters$",
        ):
            asyncio.run(call(agent, actor))

    assert stored_journal(store, RUN_ID) == suspended


def test_actor_journaled_never_logged(tmp_path: Path) -> None:
    store = InMemoryStore()
    closed_run = f"{RUN_ID}-closed"

    async def decide_and_close(agent: Agent) -> None:
        await agent.approve(RUN_ID, APPROVAL_CALL_ID, actor=ACTOR)
        await agent.close_run(closed_run, actor=ACTOR)

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        agent = build_agent(store, fake.url, recorded_tools(tmp_path))
        asyncio.run(agent.run(USER_INPUT, run_id=RUN_ID))
        asyncio.run(agent.run(USER_INPUT, run_id=closed_run))
        with captured_logs() as records:
            asyncio.run(decide_and_close(agent))

    approved = entry_of_type(stored_journal(store, RUN_ID), "approval_decided")
    closed = entry_of_type(stored_journal(store, closed_run), "close_requested")
    assert (approved["actor"], closed["actor"]) == (ACTOR, ACTOR)
    assert [
        (record.levelno, record.__dict__["run_id"])
        for record in records
        if record.__dict__["event"] == "run_closed"
    ] == [(logging.INFO, closed_run)]
    assert [record for record in records if ACTOR in log_text(record)] == []
