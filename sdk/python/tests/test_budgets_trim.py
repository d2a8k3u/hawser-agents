import asyncio
from collections.abc import Mapping

import pytest
from agent_harness import fake_providers, journal, of_type, request_messages
from fake_provider import FakeProvider, Reply, openai_text, openai_tool_calls

from hawser_agents import Agent, Budgets, InMemoryStore, ModelSettings, RunResult, tool
from hawser_agents.stores.contract import DEFAULT_TENANT

RUN_ID = "budgets-trim"
MODEL = "gpt-5.5"
CONTEXT_WINDOW = 20_000
MAX_OUTPUT_TOKENS = 1_000
TRIM_MARGIN_PCT = 15
BYTES_PER_TOKEN = 3
LIMIT_BYTES = (
    BYTES_PER_TOKEN
    * (CONTEXT_WINDOW - MAX_OUTPUT_TOKENS)
    * (100 - TRIM_MARGIN_PCT)
    // 100
)
PROVIDER_MAX_BODY_BYTES = BYTES_PER_TOKEN * (CONTEXT_WINDOW - MAX_OUTPUT_TOKENS)
TOOL_ROUNDS = 6
SMALL_WINDOW = ModelSettings(context_window=1_000, max_output_tokens=900)
DEFAULT_BUDGETS = Budgets()


class Pages:
    def __init__(self, page_bytes: int) -> None:
        self.page_bytes = page_bytes
        self.fetched: list[int] = []

    def fetch(self, page: int) -> str:
        self.fetched.append(page)
        return "x" * self.page_bytes


def run_with(
    replies: list[Reply],
    pages: Pages,
    *,
    budgets: Budgets = DEFAULT_BUDGETS,
    models: Mapping[str, ModelSettings] = {},
    input: str = "Read the pages.",
    max_body_bytes: int | None = None,
) -> tuple[RunResult, list[dict[str, object]], FakeProvider]:
    @tool
    def fetch(page: int) -> str:
        return pages.fetch(page)

    store = InMemoryStore()
    with FakeProvider(replies, max_body_bytes=max_body_bytes) as fake:
        agent = Agent(
            "reader",
            MODEL,
            tools=[fetch],
            store=store,
            providers=fake_providers(fake),
            budgets=budgets,
            models=models,
            trim_margin_pct=TRIM_MARGIN_PCT,
        )
        result = asyncio.run(agent.run(input, run_id=RUN_ID))
    return result, journal(store, RUN_ID), fake


def fetch_call(page: int, *, usage: tuple[int, int] | None = (10, 5)) -> Reply:
    return openai_tool_calls((f"call_{page}", "fetch", {"page": page}), usage=usage)


BUDGET_CASES = {
    "steps": (
        Budgets(steps=1),
        [fetch_call(1), openai_text("Done.")],
        "budget_steps",
        1,
    ),
    "model_calls": (
        Budgets(model_calls=1),
        [Reply(503, body="{}"), openai_text("Done.")],
        "budget_model_calls",
        0,
    ),
    "tokens": (
        Budgets(tokens=30),
        [fetch_call(1, usage=(25, 5)), openai_text("Done.")],
        "budget_tokens",
        1,
    ),
    "tool_calls": (
        Budgets(tool_calls_per_tool=1),
        [
            openai_tool_calls(
                ("call_1", "fetch", {"page": 1}), ("call_2", "fetch", {"page": 2})
            ),
            openai_text("Done."),
        ],
        "budget_tool_calls",
        0,
    ),
}


@pytest.mark.parametrize(
    ("budgets", "replies", "reason", "fetches"),
    BUDGET_CASES.values(),
    ids=BUDGET_CASES.keys(),
)
def test_budget_kinds_stop_typed(
    budgets: Budgets, replies: list[Reply], reason: str, fetches: int
) -> None:
    pages = Pages(page_bytes=10)

    result, entries, fake = run_with(replies, pages, budgets=budgets)

    assert (result.status, result.reason) == ("stopped", reason)
    assert len(fake.requests) == 1
    assert len(pages.fetched) == fetches
    assert entries[-1]["type"] == "run_stopped"


@pytest.mark.parametrize("fill_pct", [50, 90, 100, 150])
def test_trim_window_fill(fill_pct: int) -> None:
    pages = Pages(page_bytes=LIMIT_BYTES * fill_pct // 100 // TOOL_ROUNDS)
    replies = [fetch_call(page, usage=None) for page in range(TOOL_ROUNDS)]

    result, entries, fake = run_with(
        [*replies, openai_text("Read.", usage=None)],
        pages,
        models={MODEL: ModelSettings(CONTEXT_WINDOW, MAX_OUTPUT_TOKENS)},
        max_body_bytes=PROVIDER_MAX_BODY_BYTES,
    )

    untrimmed_messages = 1 + 2 * TOOL_ROUNDS
    sent_messages = len(request_messages(fake, TOOL_ROUNDS))
    assert of_type(entries, "model_failed") == []
    assert max(len(request.body) for request in fake.requests) <= (
        PROVIDER_MAX_BODY_BYTES
    )
    assert bool(of_type(entries, "history_trimmed")) == (
        sent_messages < untrimmed_messages
    )
    assert (result.status, result.output) == ("completed", "Read.")


def test_minimal_request_over_window_stops_without_request() -> None:
    result, entries, fake = run_with(
        [openai_text("Never.")],
        Pages(page_bytes=1),
        models={MODEL: SMALL_WINDOW},
        input="x" * 1_000,
    )

    assert fake.requests == []
    assert (result.status, result.reason) == ("stopped", "context_too_large")
    assert entries[-1]["reason"] == "context_too_large"


def test_run_stopped_at_start_holds_no_tenant_slot() -> None:
    store = InMemoryStore(tenant_run_cap=1)
    with FakeProvider([openai_text("Fits.")]) as fake:
        agent = Agent(
            "reader",
            MODEL,
            store=store,
            providers=fake_providers(fake),
            models={MODEL: SMALL_WINDOW},
        )

        async def scenario() -> tuple[RunResult, RunResult]:
            too_large = await agent.run("x" * 1_000, run_id="too-large")
            fits = await agent.run("hi", run_id="fits")
            return too_large, fits

        too_large, fits = asyncio.run(scenario())

    stored = asyncio.run(store.load(DEFAULT_TENANT, "too-large"))
    assert (too_large.status, too_large.reason) == ("stopped", "context_too_large")
    assert stored is not None and stored.closed
    assert fits.status == "completed"
