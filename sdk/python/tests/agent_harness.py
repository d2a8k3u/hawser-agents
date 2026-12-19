import asyncio
import json
from collections.abc import Sequence
from typing import Any

from fake_provider import (
    FakeProvider,
    openai_text,
    openai_tool_calls,
    reply_by_tool_results,
)

from hawser_agents import Clock, ProviderConfig, Providers
from hawser_agents.providers import SYSTEM_CLOCK
from hawser_agents.stores import Journal, Store
from hawser_agents.stores.contract import DEFAULT_TENANT

KEY = "sk-test-run-loop"
APPROVAL_CALL_ID = "call_report"
APPROVAL_TASK = reply_by_tool_results(
    {
        0: openai_tool_calls((APPROVAL_CALL_ID, "send_report", {"summary": "sunny"})),
        1: openai_text("The report was handled."),
    }
)
ONE_TOOL_TASK = reply_by_tool_results(
    {
        0: openai_tool_calls(("call_weather", "get_weather", {"city": "Oslo"})),
        1: openai_text("It is 18 celsius in Oslo."),
    }
)


def fake_providers(fake: FakeProvider, clock: Clock = SYSTEM_CLOCK) -> Providers:
    config = ProviderConfig(base_url=fake.url, api_key=KEY)
    return Providers(openai=config, anthropic=config, clock=clock)


def loaded_journal(store: Store, run_id: str) -> Journal:
    loaded = asyncio.run(store.load(DEFAULT_TENANT, run_id))
    assert loaded is not None
    return loaded


def journal(store: Store, run_id: str) -> list[dict[str, Any]]:
    return [json.loads(entry) for entry in loaded_journal(store, run_id).entries]


def of_type(entries: Sequence[dict[str, Any]], type: str) -> list[dict[str, Any]]:
    return [entry for entry in entries if entry["type"] == type]


def request_messages(fake: FakeProvider, index: int) -> list[dict[str, object]]:
    messages: list[dict[str, object]] = json.loads(fake.requests[index].body)[
        "messages"
    ]
    return messages
