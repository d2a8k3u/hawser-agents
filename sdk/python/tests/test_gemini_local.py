import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass

import pytest
from agent_harness import journal, of_type
from fake_provider import (
    FakeProvider,
    Reply,
    gemini_function_calls,
    gemini_text,
    governance_reply,
    openai_text,
    openai_tool_calls,
)
from tracing_harness import (
    DETERMINISTIC_CLOCK,
    captured_logs,
    log_text,
    recording_tracer,
    span_text,
)

from hawser_agents import (
    Agent,
    Budgets,
    InMemoryStore,
    MissingApiKey,
    ModelSettings,
    ProviderConfig,
    Providers,
    Retry,
    StartError,
    tool,
)
from hawser_agents.stores.contract import DEFAULT_TENANT

RUN_ID = "gemini-local"
GEMINI_MODEL = "gemini-3.5-flash"
GEMINI_PATH = f"/v1beta/models/{GEMINI_MODEL}:generateContent"
KEY_CANARY = "AIza-canary-5e7d21c9"
AUTHORIZATION = "authorization"
LOCAL_MODEL = "local:llama3"
LOCAL_KEY = "local-key-91c2e0"
OFF_LOOPBACK_URL = "https://models.example.com/v1"
LOCAL_WINDOWS = {
    LOCAL_MODEL: ModelSettings(context_window=8_192, max_output_tokens=1_024)
}


MAX_RETRIES = Retry().max_retries
CONTEXT_WINDOW = 20_000
MAX_OUTPUT_TOKENS = 1_000
TRIM_MARGIN_PCT = 15
BYTES_PER_TOKEN = 3
TRIM_LIMIT_BYTES = (
    BYTES_PER_TOKEN
    * (CONTEXT_WINDOW - MAX_OUTPUT_TOKENS)
    * (100 - TRIM_MARGIN_PCT)
    // 100
)
TOOL_ROUNDS = 6
OVERFILL_PCT = 150
SMALL_PAGE_BYTES = 10
DEFAULT_BUDGETS = Budgets()
TextReply = Callable[..., Reply]
CallsReply = Callable[..., Reply]


@dataclass(frozen=True)
class Dialect:
    model: str
    fallback: str
    text: TextReply
    calls: CallsReply
    rate_limited: Reply
    providers: Callable[[str], Providers]
    windows: Mapping[str, ModelSettings]

    def trim_windows(self) -> dict[str, ModelSettings]:
        return {
            **self.windows,
            self.model: ModelSettings(CONTEXT_WINDOW, MAX_OUTPUT_TOKENS),
        }


DIALECTS = {
    "gemini": Dialect(
        model=GEMINI_MODEL,
        fallback="gemini-4-carbon",
        text=gemini_text,
        calls=gemini_function_calls,
        rate_limited=governance_reply("gemini-error-rate-limit.json", 429),
        providers=lambda base_url: Providers(
            gemini=ProviderConfig(base_url=base_url, api_key=KEY_CANARY),
            clock=DETERMINISTIC_CLOCK,
        ),
        windows={},
    ),
    "local": Dialect(
        model=LOCAL_MODEL,
        fallback="local:qwen3",
        text=openai_text,
        calls=openai_tool_calls,
        rate_limited=Reply(429, body_file="openai-error-rate-limit.json"),
        providers=lambda base_url: Providers(
            local=ProviderConfig(base_url=base_url), clock=DETERMINISTIC_CLOCK
        ),
        windows={
            LOCAL_MODEL: ModelSettings(CONTEXT_WINDOW, MAX_OUTPUT_TOKENS),
            "local:qwen3": ModelSettings(CONTEXT_WINDOW, MAX_OUTPUT_TOKENS),
        },
    ),
}


@dataclass(frozen=True)
class Scenario:
    replies: Callable[[Dialect], list[Reply]]
    expected: tuple[str, str | None]
    cycle: bool = False
    budgets: Budgets = DEFAULT_BUDGETS
    trim: bool = False


def fetch_call(dialect: Dialect, page: int, **usage: object) -> Reply:
    return dialect.calls((f"call_{page}", "fetch", {"page": page}), **usage)


SCENARIOS = {
    "two_tool": Scenario(
        lambda d: [
            d.calls(("call_1", "fetch", {"page": 1}), ("call_2", "fetch", {"page": 2})),
            d.text("Done."),
        ],
        ("completed", "Done."),
    ),
    "retry_429": Scenario(
        lambda d: [d.rate_limited, d.text("Done.")], ("completed", "Done.")
    ),
    "fallback": Scenario(
        lambda d: [*[Reply(503, body="{}")] * (1 + MAX_RETRIES), d.text("Done.")],
        ("completed", "Done."),
    ),
    "exhausted": Scenario(
        lambda d: [Reply(503, body="{}")],
        ("suspended", "models_exhausted"),
        cycle=True,
    ),
    "budget_steps": Scenario(
        lambda d: [fetch_call(d, 1), d.text("Done.")],
        ("stopped", "budget_steps"),
        budgets=Budgets(steps=1),
    ),
    "budget_model_calls": Scenario(
        lambda d: [Reply(503, body="{}"), d.text("Done.")],
        ("stopped", "budget_model_calls"),
        budgets=Budgets(model_calls=1),
    ),
    "budget_tokens": Scenario(
        lambda d: [fetch_call(d, 1, usage=(25, 5)), d.text("Done.")],
        ("stopped", "budget_tokens"),
        budgets=Budgets(tokens=30),
    ),
    "budget_tool_calls": Scenario(
        lambda d: [
            d.calls(("call_1", "fetch", {"page": 1}), ("call_2", "fetch", {"page": 2})),
            d.text("Done."),
        ],
        ("stopped", "budget_tool_calls"),
        budgets=Budgets(tool_calls_per_tool=1),
    ),
    "trim": Scenario(
        lambda d: [
            *[fetch_call(d, page, usage=None) for page in range(TOOL_ROUNDS)],
            d.text("Read.", usage=None),
        ],
        ("completed", "Read."),
        trim=True,
    ),
}


@pytest.mark.parametrize("scenario_name", SCENARIOS.keys())
@pytest.mark.parametrize("provider", DIALECTS.keys())
def test_gemini_and_local_pass_the_providers_scenarios(
    provider: str, scenario_name: str
) -> None:
    dialect = DIALECTS[provider]
    scenario = SCENARIOS[scenario_name]
    page_bytes = (
        TRIM_LIMIT_BYTES * OVERFILL_PCT // 100 // TOOL_ROUNDS
        if scenario.trim
        else SMALL_PAGE_BYTES
    )

    @tool
    def fetch(page: int) -> str:
        return "x" * page_bytes

    store = InMemoryStore()
    with FakeProvider(scenario.replies(dialect), cycle=scenario.cycle) as fake:
        agent = Agent(
            "reader",
            dialect.model,
            tools=[fetch],
            fallback=[dialect.fallback],
            store=store,
            providers=dialect.providers(fake.url),
            budgets=scenario.budgets,
            models=dialect.trim_windows() if scenario.trim else dialect.windows,
            trim_margin_pct=TRIM_MARGIN_PCT,
        )
        result = asyncio.run(agent.run("Read the pages.", run_id=RUN_ID))

    entries = journal(store, RUN_ID)
    detail = result.output if result.status == "completed" else result.reason
    assert (result.status, detail) == scenario.expected
    assert bool(of_type(entries, "history_trimmed")) == scenario.trim
    if scenario_name == "two_tool":
        assert len(of_type(entries, "tool_returned")) == 2
    if scenario_name == "fallback":
        called = [entry["model"] for entry in of_type(entries, "model_called")]
        assert called[-1] == dialect.fallback.removeprefix("local:")


def local_agent(config: ProviderConfig, store: InMemoryStore) -> Agent:
    return Agent(
        "assistant",
        LOCAL_MODEL,
        store=store,
        providers=Providers(local=config),
        models=LOCAL_WINDOWS,
    )


def test_local_loopback_without_key() -> None:
    with FakeProvider([openai_text("Hi.")], cycle=True) as fake:
        configs = [
            ProviderConfig(base_url=fake.url),
            ProviderConfig(base_url=fake.url, api_key=LOCAL_KEY, auth="none"),
        ]
        results = [
            asyncio.run(local_agent(config, InMemoryStore()).run("Hello?"))
            for config in configs
        ]

    assert [result.status for result in results] == ["completed", "completed"]
    assert [request.path for request in fake.requests] == ["/chat/completions"] * 2
    assert [AUTHORIZATION in request.headers for request in fake.requests] == [
        False,
        False,
    ]
    with pytest.raises(MissingApiKey):
        Providers(local=ProviderConfig(base_url=OFF_LOOPBACK_URL)).check(["local"])
    Providers(local=ProviderConfig(base_url=OFF_LOOPBACK_URL, auth="none")).check(
        ["local"]
    )


@pytest.mark.parametrize("provider", ["openai", "anthropic", "gemini"])
def test_auth_none_only_for_local(provider: str) -> None:
    config = ProviderConfig(base_url=OFF_LOOPBACK_URL, api_key=LOCAL_KEY, auth="none")

    with pytest.raises(StartError, match=f"^providers.{provider}.auth: "):
        Providers(openai=config, anthropic=config, gemini=config).check([provider])


def test_local_key_sent_as_bearer() -> None:
    with FakeProvider([openai_text("Hi.")]) as fake:
        config = ProviderConfig(base_url=fake.url, api_key=LOCAL_KEY)
        asyncio.run(local_agent(config, InMemoryStore()).run("Hello?"))

    assert fake.requests[0].headers[AUTHORIZATION] == f"Bearer {LOCAL_KEY}"


@pytest.mark.parametrize(
    ("config", "source"),
    [
        (
            ProviderConfig(base_url="http://127.0.0.1:9", api_key="6bytes"),
            "providers.local.api_key",
        ),
        (ProviderConfig(), "providers.local.base_url"),
    ],
    ids=["short_key", "no_base_url"],
)
def test_local_short_key_start_error(config: ProviderConfig, source: str) -> None:
    store = InMemoryStore()

    with pytest.raises(StartError, match=f"^{source}: "):
        asyncio.run(local_agent(config, store).run("Hello?", run_id=RUN_ID))

    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None


def test_gemini_key_in_header_never_url() -> None:
    tracer, exporter = recording_tracer()
    with captured_logs() as records, FakeProvider([gemini_text("Hi.")]) as fake:
        agent = Agent(
            "assistant",
            GEMINI_MODEL,
            store=InMemoryStore(),
            providers=Providers(
                gemini=ProviderConfig(base_url=fake.url, api_key=KEY_CANARY)
            ),
            tracer=tracer,
            capture_content=True,
        )
        result = asyncio.run(agent.run("Hello?", run_id=RUN_ID))

    [sent] = fake.requests
    assert (result.status, result.output) == ("completed", "Hi.")
    assert sent.path == GEMINI_PATH
    assert [name for name, value in sent.headers.items() if KEY_CANARY in value] == [
        "x-goog-api-key"
    ]
    assert sent.headers["x-goog-api-key"] == KEY_CANARY
    assert not any(
        KEY_CANARY in span_text(span) for span in exporter.get_finished_spans()
    )
    assert not any(KEY_CANARY in log_text(record) for record in records)
