import asyncio
import json
import logging
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import cast

import pytest
from agent_harness import KEY, fake_providers, journal, of_type, request_messages
from fake_provider import (
    PROVIDER_FIXTURES,
    FakeProvider,
    Reply,
    openai_text,
    openai_tool_calls,
)
from tracing_harness import deterministic_clock

from hawser_agents import (
    Agent,
    InMemoryStore,
    ModelSettings,
    PendingApproval,
    ProviderConfig,
    ProviderFailure,
    Providers,
    Retry,
    RunResult,
    tool,
)
from hawser_agents.tools import Tool

RUN_ID = "run-loop"
MAX_RETRIES = Retry().max_retries
EXHAUST_ONE_MODEL_BOUND_S = 810
OSLO = {"city": "Oslo", "unit": "celsius"}


def run_agent(
    replies: list[Reply],
    *tools: Tool,
    tool_timeout_s: float = 60,
    delay_s: float = 0,
) -> tuple[RunResult, InMemoryStore, FakeProvider]:
    store = InMemoryStore()
    with FakeProvider(replies, delay_s=delay_s) as fake:
        agent = Agent(
            "assistant",
            "gpt-5.5",
            tools=tools,
            store=store,
            providers=fake_providers(fake),
            tool_timeout_s=tool_timeout_s,
        )
        result = asyncio.run(agent.run("What is the weather?", run_id=RUN_ID))
    return result, store, fake


def test_invalid_args_reach_model_tool_not_called() -> None:
    calls: list[dict[str, int]] = []

    @tool
    def tally(counts: dict[str, int]) -> int:
        calls.append(counts)
        return sum(counts.values())

    result, _, fake = run_agent(
        [
            openai_tool_calls(("call_1", "tally", {"counts": {"x": "a"}})),
            openai_text("The counts were invalid."),
        ],
        tally,
    )

    assert calls == []
    assert request_messages(fake, 1)[-1] == {
        "role": "tool",
        "tool_call_id": "call_1",
        "content": '{"error":"Invalid tool arguments: arguments.counts.x: must be integer"}',
    }
    assert result.status == "completed"


def test_tool_exception_becomes_error_result() -> None:
    @tool
    def get_weather(city: str, unit: str) -> str:
        raise RuntimeError(f"weather service down for {city}")

    result, store, _ = run_agent(
        [openai_tool_calls(("call_1", "get_weather", OSLO)), openai_text("Sorry.")],
        get_weather,
    )

    assert of_type(journal(store, RUN_ID), "tool_returned")[0]["error"] == {
        "message": "weather service down for Oslo"
    }
    assert (result.status, result.output) == ("completed", "Sorry.")


def nested_lists(depth: int) -> list[object]:
    nested: list[object] = []
    for _ in range(depth - 1):
        nested = [nested]
    return nested


@pytest.mark.parametrize(
    ("output", "problem"),
    [(float("nan"), "Out of range float values"), (nested_lists(65), "nest")],
    ids=["not_json", "too_deep"],
)
def test_rejected_tool_output_reaches_model_as_error(
    output: object, problem: str
) -> None:
    @tool
    def get_weather(city: str, unit: str) -> object:
        return output

    result, store, _ = run_agent(
        [openai_tool_calls(("call_1", "get_weather", OSLO)), openai_text("Odd.")],
        get_weather,
    )

    [returned] = of_type(journal(store, RUN_ID), "tool_returned")
    assert "output" not in returned
    message = cast(dict[str, str], returned["error"])["message"]
    assert message.startswith("Tool output rejected: ")
    assert problem in message
    assert result.status == "completed"


def test_cancelled_async_tool_becomes_error_result() -> None:
    @tool
    async def get_weather(city: str, unit: str) -> str:
        raise asyncio.CancelledError

    result, store, _ = run_agent(
        [openai_tool_calls(("call_1", "get_weather", OSLO)), openai_text("Sorry.")],
        get_weather,
    )

    [returned] = of_type(journal(store, RUN_ID), "tool_returned")
    assert returned["error"] == {"message": "Tool cancelled"}
    assert (result.status, result.output) == ("completed", "Sorry.")


def test_approval_tool_suspends_with_pending() -> None:
    calls: list[str] = []

    @tool(requires_approval=True)
    def get_weather(city: str, unit: str) -> str:
        calls.append(city)
        return "sunny"

    result, _, fake = run_agent(
        [openai_tool_calls(("call_1", "get_weather", OSLO))], get_weather
    )

    assert calls == []
    assert len(fake.requests) == 1
    assert (result.status, result.output) == ("suspended", None)
    assert result.pending_approvals == (
        PendingApproval(call_id="call_1", tool="get_weather", arguments=OSLO),
    )


@tool
def get_weather(city: str, unit: str) -> str:
    return f"18 {unit} in {city}"


@tool
def weather(city: str, unit: str | None = None) -> str:
    return f"18 degrees in {city}"


def fixture_replies(*names: str) -> list[Reply]:
    return [Reply(body_file=f"{name}.json") for name in names]


PROVIDER_TASKS = {
    "openai": (
        "gpt-5.5",
        get_weather,
        fixture_replies("openai-tool-calls", "openai-text"),
        2,
        "Hello! How can I help you today?",
    ),
    "anthropic": (
        "claude-sonnet-4-5",
        weather,
        fixture_replies(
            "anthropic-tool-use-thinking", "anthropic-two-tool-uses", "anthropic-text"
        ),
        3,
        "It is 18 degrees and sunny in Prague.",
    ),
}


@pytest.mark.parametrize(
    ("model", "weather_tool", "replies", "tool_calls", "output"),
    PROVIDER_TASKS.values(),
    ids=PROVIDER_TASKS.keys(),
)
def test_tool_task_per_provider(
    model: str, weather_tool: Tool, replies: list[Reply], tool_calls: int, output: str
) -> None:
    store = InMemoryStore()
    with FakeProvider(replies) as fake:
        agent = Agent(
            "assistant",
            model,
            tools=[weather_tool],
            store=store,
            providers=fake_providers(fake),
        )
        result = asyncio.run(agent.run("Weather in two cities?", run_id=RUN_ID))

    entries = journal(store, RUN_ID)
    assert len(of_type(entries, "tool_returned")) == tool_calls
    assert entries[-1]["type"] == "run_completed"
    assert (result.status, result.output) == ("completed", output)


def test_anthropic_request_replays_thinking_blocks() -> None:
    thinking_reply = json.loads(
        (PROVIDER_FIXTURES / "anthropic-tool-use-thinking.json").read_text()
    )
    with FakeProvider(
        fixture_replies("anthropic-tool-use-thinking", "anthropic-text")
    ) as fake:
        agent = Agent(
            "assistant",
            "claude-sonnet-4-5",
            tools=[weather],
            providers=fake_providers(fake),
        )
        asyncio.run(agent.run("Weather in Prague?"))

    replayed = request_messages(fake, 1)[1]
    assert replayed == {"role": "assistant", "content": thinking_reply["content"]}


class FakeClock:
    def __init__(self, random_u32: int = 0) -> None:
        self.sleeps: list[float] = []
        self.clock = deterministic_clock(self._sleep, random_u32)

    async def _sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)


def run_on_fake_clock(
    replies: list[Reply],
    *,
    fallback: Sequence[str] = (),
    random_u32: int = 0,
    cycle: bool = False,
) -> tuple[RunResult, list[dict[str, object]], FakeClock, FakeProvider]:
    store = InMemoryStore()
    fake_clock = FakeClock(random_u32)
    with FakeProvider(replies, cycle=cycle) as fake:
        agent = Agent(
            "assistant",
            "gpt-5.5",
            fallback=fallback,
            store=store,
            providers=fake_providers(fake, fake_clock.clock),
        )
        result = asyncio.run(agent.run("Hello?", run_id=RUN_ID))
    return result, journal(store, RUN_ID), fake_clock, fake


def test_retry_after_honoured() -> None:
    rate_limited = Reply(
        429,
        headers=[("retry-after", "2")],
        body_file="openai-error-rate-limit.json",
    )

    result, entries, fake_clock, _ = run_on_fake_clock(
        [rate_limited, openai_text("Hi.")]
    )

    retried = of_type(entries, "model_called")[1]
    assert (retried["attempt"], retried["delay_ms"]) == (1, 2000)
    assert fake_clock.sleeps == [2.0]
    assert result.status == "completed"


@pytest.mark.parametrize("status", [400, 401, 402, 403, 404, 413, 422])
def test_non_retryable_suspends_rejected(status: int) -> None:
    refused = Reply(status, body='{"error":{"message":"refused","type":"x"}}')

    result, _, _, fake = run_on_fake_clock([refused, openai_text("Hi.")])

    assert len(fake.requests) == 1
    assert (result.status, result.reason) == ("suspended", "provider_rejected")


def test_fallback_then_models_exhausted() -> None:
    chain = ["gpt-5.5", "claude-sonnet-4-5", "claude-opus-4-5"]

    result, entries, _, _ = run_on_fake_clock(
        [Reply(503, body="{}")], fallback=chain[1:], cycle=True
    )

    called = [entry["model"] for entry in of_type(entries, "model_called")]
    assert called == [model for model in chain for _ in range(1 + MAX_RETRIES)]
    assert (result.status, result.reason) == ("suspended", "models_exhausted")


BILLING_SECRET = "billing-token-7f3a9c"
BILLING_ERROR = Reply(
    402,
    body=json.dumps(
        {
            "error": {
                "message": f"Insufficient balance: {BILLING_SECRET}\nretry",
                "code": "insufficient_quota",
            }
        }
    ),
)


def suspend_on_billing_error() -> tuple[RunResult, RunResult]:
    with FakeProvider([BILLING_ERROR]) as fake:
        agent = Agent(
            "assistant",
            "gpt-5.5",
            store=InMemoryStore(),
            providers=fake_providers(fake),
            secrets={"billing": BILLING_SECRET},
        )

        async def run_then_get() -> tuple[RunResult, RunResult]:
            result = await agent.run("Hello?", run_id=RUN_ID)
            return result, await agent.get(RUN_ID)

        return asyncio.run(run_then_get())


def test_provider_error_text_on_suspended_result() -> None:
    result, _ = suspend_on_billing_error()

    assert (result.status, result.reason) == ("suspended", "provider_rejected")
    assert result.failure == ProviderFailure(
        402, "insufficient_quota", "Insufficient balance: [REDACTED:billing] retry"
    )
    assert BILLING_SECRET not in repr(result)


def test_get_reports_failure_without_text() -> None:
    _, read = suspend_on_billing_error()

    assert read.failure == ProviderFailure(402, "insufficient_quota", None)


def test_completed_and_approval_results_have_no_failure() -> None:
    @tool(requires_approval=True)
    def send_weather(city: str, unit: str) -> str:
        return "sent"

    completed, _, _ = run_agent([openai_text("Hi.")])
    awaiting, _, _ = run_agent(
        [openai_tool_calls(("call_1", "send_weather", OSLO))], send_weather
    )

    assert (completed.status, completed.failure) == ("completed", None)
    assert (awaiting.status, awaiting.failure) == ("suspended", None)


def test_failure_without_body_message_has_no_text() -> None:
    result, _, _, _ = run_on_fake_clock(
        [Reply(503, body="{}")],
        fallback=["claude-sonnet-4-5", "claude-opus-4-5"],
        cycle=True,
    )

    assert result.reason == "models_exhausted"
    assert result.failure == ProviderFailure(503, None, None)


def test_exhaust_one_model_within_worst_case_bound() -> None:
    result, entries, fake_clock, fake = run_on_fake_clock(
        [Reply(503, body="{}")], random_u32=2**32 - 1, cycle=True
    )

    attempts = len(fake.requests)
    worst_case_s = attempts * ProviderConfig().timeout_s + sum(fake_clock.sleeps)
    assert attempts == len(of_type(entries, "model_called")) == 1 + MAX_RETRIES
    assert sum(fake_clock.sleeps) <= MAX_RETRIES * Retry().cap_ms / 1000
    assert worst_case_s <= EXHAUST_ONE_MODEL_BOUND_S
    assert (result.status, result.reason) == ("suspended", "models_exhausted")


def test_model_timeout_overrides_provider_timeout() -> None:
    store = InMemoryStore()
    with FakeProvider([openai_text("Too late.")], delay_s=1) as fake:
        agent = Agent(
            "assistant",
            "gpt-5.5",
            store=store,
            providers=fake_providers(fake),
            retry=Retry(max_retries=0),
            models={"gpt-5.5": ModelSettings(timeout_s=0.2)},
        )
        result = asyncio.run(agent.run("Hello?", run_id=RUN_ID))

    [failed] = of_type(journal(store, RUN_ID), "model_failed")
    assert failed["class"] == "timeout"
    assert (result.status, result.reason) == ("suspended", "models_exhausted")


def test_cancelled_run_cancels_running_tools_and_keeps_journal() -> None:
    store = InMemoryStore()
    started = asyncio.Event()
    tool_cancelled = asyncio.Event()

    @tool
    async def get_weather(city: str, unit: str) -> str:
        started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            tool_cancelled.set()
            raise
        return "sunny"

    async def cancel_mid_tool(agent: Agent) -> bool:
        run = asyncio.create_task(agent.run("Weather?", run_id=RUN_ID))
        await started.wait()
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
        return tool_cancelled.is_set()

    with FakeProvider([openai_tool_calls(("call_1", "get_weather", OSLO))]) as fake:
        agent = Agent(
            "assistant",
            "gpt-5.5",
            tools=[get_weather],
            store=store,
            providers=fake_providers(fake),
        )
        cancelled_before_run_returned = asyncio.run(cancel_mid_tool(agent))

    assert cancelled_before_run_returned
    assert journal(store, RUN_ID)[-1]["type"] == "tool_called"


class SlowRecordingStore(InMemoryStore):
    def __init__(self, order: list[str]) -> None:
        super().__init__()
        self._order = order

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        await asyncio.sleep(0.05)
        await super().append(tenant, run_id, epoch, seq, entries, closes)
        self._order.extend(f"appended {json.loads(entry)['type']}" for entry in entries)


def test_entries_appended_before_dispatch() -> None:
    order: list[str] = []

    @tool
    async def get_weather(city: str, unit: str) -> str:
        order.append("tool started")
        return "sunny"

    with FakeProvider(
        [openai_tool_calls(("call_1", "get_weather", OSLO)), openai_text("Sunny.")]
    ) as fake:
        agent = Agent(
            "assistant",
            "gpt-5.5",
            tools=[get_weather],
            store=SlowRecordingStore(order),
            providers=fake_providers(fake),
        )
        result = asyncio.run(agent.run("Weather?"))

    assert order.index("appended tool_called") < order.index("tool started")
    assert result.status == "completed"


def thread_running_records(caplog: pytest.LogCaptureFixture) -> list[tuple[str, str]]:
    return [
        (record.__dict__["run_id"], record.__dict__["tool"])
        for record in caplog.records
        if record.__dict__.get("event") == "tool_thread_running"
    ]


def test_tool_timeout_drops_late_result(caplog: pytest.LogCaptureFixture) -> None:
    late_result_ready = threading.Event()

    @tool
    def get_weather(city: str, unit: str) -> str:
        time.sleep(0.5)
        late_result_ready.set()
        return "sunny"

    with caplog.at_level(logging.WARNING, logger="hawser_agents"):
        result, store, _ = run_agent(
            [openai_tool_calls(("call_1", "get_weather", OSLO)), openai_text("Late.")],
            get_weather,
            tool_timeout_s=0.2,
            delay_s=0.5,
        )

    returned = of_type(journal(store, RUN_ID), "tool_returned")
    assert late_result_ready.is_set()
    assert [entry.get("error") for entry in returned] == [{"message": "Tool timed out"}]
    assert "output" not in returned[0]
    assert thread_running_records(caplog) == [(RUN_ID, "get_weather")]
    assert result.status == "completed"


def test_timed_out_async_tool_finishes_cleanup_before_its_error_is_journaled() -> None:
    order: list[str] = []

    @tool
    async def get_weather(city: str, unit: str) -> str:
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            await asyncio.sleep(0.1)
            order.append("cleanup finished")
            raise
        return "sunny"

    with FakeProvider(
        [openai_tool_calls(("call_1", "get_weather", OSLO)), openai_text("Late.")]
    ) as fake:
        agent = Agent(
            "assistant",
            "gpt-5.5",
            tools=[get_weather],
            store=SlowRecordingStore(order),
            providers=fake_providers(fake),
            tool_timeout_s=0.1,
        )
        result = asyncio.run(agent.run("Weather?", run_id=RUN_ID))

    assert order.index("cleanup finished") < order.index("appended tool_returned")
    assert result.status == "completed"


def test_timed_out_async_tool_that_ignores_cancellation_is_logged(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("hawser_agents.run.tool_effect.TOOL_CANCEL_GRACE_S", 0.05)

    @tool
    async def get_weather(city: str, unit: str) -> str:
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            await asyncio.sleep(0.3)
        return "sunny"

    with caplog.at_level(logging.WARNING, logger="hawser_agents"):
        result, _, _ = run_agent(
            [openai_tool_calls(("call_1", "get_weather", OSLO)), openai_text("Late.")],
            get_weather,
            tool_timeout_s=0.1,
        )

    running = [
        (record.__dict__["run_id"], record.__dict__["tool"])
        for record in caplog.records
        if record.__dict__.get("event") == "tool_task_running"
    ]
    assert running == [(RUN_ID, "get_weather")]
    assert result.status == "completed"


def test_full_sync_pool_does_not_starve_model_calls(
    caplog: pytest.LogCaptureFixture,
) -> None:
    pool_size = 2
    release = threading.Event()
    started = threading.Semaphore(0)

    @tool
    def block(city: str) -> str:
        started.release()
        release.wait(timeout=10)
        return city

    @tool
    async def get_weather(city: str, unit: str) -> str:
        return "sunny"

    blocking_calls = [
        openai_tool_calls(
            ("call_1", "block", {"city": "Oslo"}),
            ("call_2", "block", {"city": "Rome"}),
        ),
        openai_text("Blocked."),
    ]
    weather_calls = [
        openai_tool_calls(("call_1", "get_weather", OSLO)),
        openai_text("Sunny."),
    ]

    async def both_runs(blocked: Agent, other: Agent) -> tuple[RunResult, RunResult]:
        asyncio.get_running_loop().set_default_executor(
            ThreadPoolExecutor(max_workers=pool_size)
        )
        blocked_run = asyncio.create_task(blocked.run("Block.", run_id="blocked"))
        for _ in range(pool_size):
            while not started.acquire(blocking=False):
                await asyncio.sleep(0.01)
        async with asyncio.timeout(1):
            other_result = await other.run("Weather?", run_id="other")
        return await blocked_run, other_result

    with (
        FakeProvider(blocking_calls) as blocking_fake,
        FakeProvider(weather_calls) as weather_fake,
        caplog.at_level(logging.WARNING, logger="hawser_agents"),
    ):
        blocked = Agent(
            "blocked",
            "gpt-5.5",
            tools=[block],
            providers=fake_providers(blocking_fake),
            tool_timeout_s=1.5,
            sync_tool_threads=pool_size,
        )
        local_url = weather_fake.url.replace("127.0.0.1", "localhost")
        other = Agent(
            "other",
            "gpt-5.5",
            tools=[get_weather],
            providers=Providers(
                openai=ProviderConfig(base_url=local_url, api_key=KEY, timeout_s=1)
            ),
        )
        try:
            blocked_result, other_result = asyncio.run(both_runs(blocked, other))
        finally:
            release.set()

    assert (other_result.status, other_result.output) == ("completed", "Sunny.")
    assert blocked_result.status == "completed"
    assert thread_running_records(caplog) == [("blocked", "block")] * pool_size
