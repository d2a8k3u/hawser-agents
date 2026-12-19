import asyncio
import sqlite3
import uuid
from collections.abc import Awaitable, Sequence
from contextlib import closing
from pathlib import Path

import asyncpg
import pytest
from agent_harness import journal, of_type
from crash_child import StoreLocation, open_store
from fake_provider import FakeProvider, openai_text, openai_tool_calls
from tracing_harness import (
    DETERMINISTIC_CLOCK,
    captured_logs,
    log_text,
    recording_tracer,
    span_text,
)

from hawser_agents import (
    Agent,
    HawserAgentsError,
    InMemoryStore,
    MissingApiKey,
    ProviderConfig,
    Providers,
    RunConflict,
    StartError,
    StoreUnavailable,
    tool,
)
from hawser_agents.stores import Journal, Parent, Store

KEY_CANARY = "sk-canary-key-6b1f0e42"
ENV_KEY_CANARY = "sk-env-canary-3d9c71"
MODEL = "gpt-5.5"
ANTHROPIC_MODEL = "claude-sonnet-4-5"
NON_LOOPBACK_CLEARTEXT_URL = "http://192.0.2.10"
PROVIDER_KEY_VARIABLES = ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")


class UnreachableStore:
    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        raise TimeoutError

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        raise TimeoutError

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        raise TimeoutError

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        raise TimeoutError


@tool
def get_weather(city: str) -> str:
    return f"18 celsius in {city}"


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=pytest.mark.postgres)])
def store_location(request: pytest.FixtureRequest, tmp_path: Path) -> StoreLocation:
    if request.param == "sqlite":
        return StoreLocation("sqlite", str(tmp_path / "journal.sqlite3"))
    dsn: str = request.getfixturevalue("postgres_dsn")
    return StoreLocation("postgres", dsn)


async def stored_rows(location: StoreLocation) -> list[str]:
    if location.kind == "sqlite":
        with closing(sqlite3.connect(location.address)) as sqlite_connection:
            return list(sqlite_connection.iterdump())
    postgres_connection = await asyncpg.connect(location.address)
    try:
        rows = await postgres_connection.fetch(
            "SELECT r::text AS row FROM hawser_agents_runs r "
            "UNION ALL SELECT e::text FROM hawser_agents_entries e"
        )
    finally:
        await postgres_connection.close()
    return [str(row["row"]) for row in rows]


async def raised_by(
    call: Awaitable[object], expected: type[HawserAgentsError]
) -> HawserAgentsError:
    with pytest.raises(expected) as caught:
        await call
    return caught.value


def canary_providers(base_url: str, api_key: str = KEY_CANARY) -> Providers:
    return Providers(
        openai=ProviderConfig(base_url=base_url, api_key=api_key),
        clock=DETERMINISTIC_CLOCK,
    )


def test_api_key_canary_absent_everywhere(
    store_location: StoreLocation, monkeypatch: pytest.MonkeyPatch
) -> None:
    for variable in PROVIDER_KEY_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    tracer, exporter = recording_tracer()
    run_id = uuid.uuid4().hex
    providers = canary_providers("")

    async def exercise(fake: FakeProvider) -> tuple[list[HawserAgentsError], list[str]]:
        async with open_store(store_location) as store:

            def agent(
                providers: Providers, model: str = MODEL, journal: Store = store
            ) -> Agent:
                return Agent(
                    "assistant",
                    model,
                    tools=[get_weather],
                    store=journal,
                    providers=providers,
                    tracer=tracer,
                    capture_content=True,
                )

            working = agent(canary_providers(fake.url))
            result = await working.run("Weather in Oslo?", run_id=run_id)
            assert result.status == "completed"
            raised = [
                await raised_by(working.run("Again", run_id=run_id), RunConflict),
                await raised_by(
                    agent(canary_providers(fake.url), ANTHROPIC_MODEL).run("Hi"),
                    MissingApiKey,
                ),
                await raised_by(
                    agent(canary_providers(NON_LOOPBACK_CLEARTEXT_URL)).run("Hi"),
                    StartError,
                ),
                await raised_by(
                    agent(canary_providers(fake.url, KEY_CANARY + "\n")).run("Hi"),
                    StartError,
                ),
                await raised_by(
                    agent(canary_providers(fake.url), journal=UnreachableStore()).run(
                        "Hi"
                    ),
                    StoreUnavailable,
                ),
            ]
        return raised, await stored_rows(store_location)

    with (
        FakeProvider(
            [
                openai_tool_calls(("call_weather", "get_weather", {"city": "Oslo"})),
                openai_text("It is 18 celsius in Oslo."),
            ]
        ) as fake,
        captured_logs() as records,
    ):
        raised, rows = asyncio.run(exercise(fake))

    spans = exporter.get_finished_spans()
    sinks = {
        "store": rows,
        "spans": [span_text(span) for span in spans],
        "logs": [log_text(record) for record in records],
        "errors": [text for error in raised for text in (str(error), repr(error))],
        "config": [
            text
            for value in (providers, providers.openai)
            for text in (str(value), repr(value))
        ],
    }
    hits = {
        sink: sum(KEY_CANARY in text for text in texts) for sink, texts in sinks.items()
    }
    assert fake.requests[0].headers["authorization"] == f"Bearer {KEY_CANARY}"
    assert rows and spans and len(records) == len(raised)
    assert hits == dict.fromkeys(sinks, 0)


def test_every_resolved_provider_key_redacted(
    run_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", ENV_KEY_CANARY)

    @tool
    def read_config() -> str:
        return f"{KEY_CANARY} {ENV_KEY_CANARY}"

    store = InMemoryStore()
    with FakeProvider(
        [openai_tool_calls(("call_config", "read_config", {})), openai_text("Done.")]
    ) as fake:
        agent = Agent(
            "assistant",
            MODEL,
            tools=[read_config],
            store=store,
            providers=canary_providers(fake.url),
        )
        asyncio.run(agent.run("Read the config", run_id=run_id))

    [returned] = of_type(journal(store, run_id), "tool_returned")
    assert returned["output"] == (
        "[REDACTED:providers.openai.api_key] [REDACTED:providers.anthropic.api_key]"
    )
