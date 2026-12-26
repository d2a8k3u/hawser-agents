import asyncio
import json
import logging
from collections import Counter, defaultdict
from collections.abc import Callable, Sequence
from dataclasses import replace
from typing import Any, cast

import pytest
from agent_harness import KEY, request_messages
from fake_mcp import FakeMcpHttp, Script, text_tool
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    Reply,
    openai_text,
    openai_tool_calls,
    reply_by_instructions,
    reply_by_tool_results,
)
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind, StatusCode, Tracer
from tracing_harness import (
    DETERMINISTIC_CLOCK,
    captured_logs,
    log_text,
    record_event,
    recording_tracer,
    span_text,
)

from hawser_agents import (
    Agent,
    ApprovalNotPending,
    Budgets,
    InMemoryStore,
    McpHttp,
    MissingApiKey,
    ModelSettings,
    Permissions,
    ProviderConfig,
    Providers,
    Retry,
    Rule,
    RunNotFound,
    tool,
    tracing,
)
from hawser_agents.stores.contract import DEFAULT_TENANT
from hawser_agents.tools import Tool
from hawser_agents.tracing import (
    TENANT_ATTRIBUTE,
    LogFields,
    LogRecord,
    log_event,
    message_text,
)

RUN_ID = "traced-run"
TENANT_A = "a"
MODEL = "gpt-5.5"
FALLBACK_MODEL = "claude-sonnet-4-5"
AGENT_NAME = "assistant"
INVOKE_SPAN = f"invoke_agent {AGENT_NAME}"
CHAT_SPAN = f"chat {MODEL}"
SERVER_ERROR_STATUS = 500
TOOL_TIMEOUT_S = 0.05
STALLED_TOOL_S = 5
CANARIES = {
    "instructions": "canary-instructions-5c1d",
    "input": "canary-input-8e2f",
    "tool_definitions": "canary-tooldef-3b9a",
    "arguments": "canary-arguments-71d0",
    "result": "canary-result-a4e6",
    "reply": "canary-reply-0f58",
    "provider_error": "canary-provider-error-9d27",
}
LOG_FIELDS = frozenset(
    {
        "event",
        "run_id",
        "tenant",
        "seq",
        "class",
        "reason",
        "model",
        "attempt",
        "delay_ms",
        "tool",
    }
)
STANDARD_RECORD_ATTRIBUTES = frozenset(logging.makeLogRecord({}).__dict__) | {
    "message",
    "asctime",
}


def providers_for(fake: FakeProvider) -> Providers:
    config = ProviderConfig(base_url=fake.url, api_key=KEY)
    return Providers(openai=config, anthropic=config, clock=DETERMINISTIC_CLOCK)


def named(spans: Sequence[ReadableSpan], name: str) -> list[ReadableSpan]:
    return [span for span in spans if span.name == name]


def attributes(span: ReadableSpan) -> dict[str, object]:
    return dict(span.attributes or {})


def parent_id(span: ReadableSpan) -> int | None:
    return None if span.parent is None else span.parent.span_id


def own_id(span: ReadableSpan) -> int:
    context = span.get_span_context()
    assert context is not None
    return context.span_id


def weather_tool() -> Tool:
    @tool
    def get_weather(city: str) -> str:
        return f"18 celsius in {city}, {CANARIES['result']}"

    return replace(
        get_weather, description=f"Current weather {CANARIES['tool_definitions']}"
    )


def canary_replies() -> list[Reply]:
    return [
        openai_tool_calls(
            ("call_weather", "get_weather", {"city": CANARIES["arguments"]})
        ),
        openai_text(f"Sunny, {CANARIES['reply']}"),
    ]


def run_canary_task(
    tracer: Tracer | None, *, capture_content: bool = False
) -> InMemoryStore:
    store = InMemoryStore()
    with FakeProvider(canary_replies()) as fake:
        agent = Agent(
            AGENT_NAME,
            MODEL,
            instructions=f"Be brief. {CANARIES['instructions']}",
            tools=[weather_tool()],
            store=store,
            providers=providers_for(fake),
            tracer=tracer,
            capture_content=capture_content,
        )
        result = asyncio.run(agent.run(f"Weather? {CANARIES['input']}", run_id=RUN_ID))
    assert result.status == "completed"
    return store


def test_one_tool_span_tree() -> None:
    tracer, exporter = recording_tracer()

    with FakeProvider(
        [
            openai_tool_calls(
                ("call_weather", "get_weather", {"city": "Oslo"}), usage=(11, 3)
            ),
            openai_text("It is 18 celsius.", usage=(23, 7)),
        ]
    ) as fake:
        agent = Agent(
            AGENT_NAME,
            MODEL,
            tools=[weather_tool()],
            providers=providers_for(fake),
            tracer=tracer,
        )
        asyncio.run(agent.run("What is the weather in Oslo?", run_id=RUN_ID))

    spans = exporter.get_finished_spans()
    [invoke] = named(spans, INVOKE_SPAN)
    chats = named(spans, CHAT_SPAN)
    [execution] = named(spans, "execute_tool get_weather")
    assert len(spans) == 4
    assert (invoke.kind, parent_id(invoke)) == (SpanKind.INTERNAL, None)
    assert attributes(invoke) == {
        "gen_ai.operation.name": "invoke_agent",
        "gen_ai.agent.name": AGENT_NAME,
        "hawser_agents.run_id": RUN_ID,
        "hawser_agents.tenant": DEFAULT_TENANT,
    }
    assert [(chat.kind, parent_id(chat)) for chat in chats] == [
        (SpanKind.CLIENT, own_id(invoke))
    ] * 2
    assert [attributes(chat) for chat in chats] == [
        {
            "gen_ai.operation.name": "chat",
            "gen_ai.provider.name": "openai",
            "gen_ai.request.model": MODEL,
            "gen_ai.usage.input_tokens": input_tokens,
            "gen_ai.usage.output_tokens": output_tokens,
            "hawser_agents.tenant": DEFAULT_TENANT,
        }
        for input_tokens, output_tokens in [(11, 3), (23, 7)]
    ]
    assert (execution.kind, parent_id(execution)) == (
        SpanKind.INTERNAL,
        own_id(invoke),
    )
    assert attributes(execution) == {
        "gen_ai.operation.name": "execute_tool",
        "gen_ai.tool.name": "get_weather",
        "gen_ai.tool.call.id": "call_weather",
        "hawser_agents.tenant": DEFAULT_TENANT,
    }
    assert all(span.status.status_code == StatusCode.UNSET for span in spans)


async def stalled_lookup(city: str) -> str:
    await asyncio.sleep(STALLED_TOOL_S)
    return city


def failed_lookup(city: str) -> str:
    raise RuntimeError(f"no weather for {city}")


@pytest.mark.parametrize(
    ("lookup", "error_type"),
    [(failed_lookup, "tool_error"), (stalled_lookup, "timeout")],
    ids=["raised", "timed_out"],
)
def test_failed_tool_call_marks_tool_span(
    lookup: Callable[[str], object], error_type: str
) -> None:
    tracer, exporter = recording_tracer()
    lookup_tool = replace(tool(lookup), name="lookup")

    with FakeProvider(
        [
            openai_tool_calls(("call_lookup", "lookup", {"city": "Oslo"})),
            openai_text("Unknown."),
        ]
    ) as fake:
        agent = Agent(
            AGENT_NAME,
            MODEL,
            tools=[lookup_tool],
            providers=providers_for(fake),
            tracer=tracer,
            tool_timeout_s=TOOL_TIMEOUT_S,
        )
        asyncio.run(agent.run("Weather?", run_id=RUN_ID))

    [execution] = named(exporter.get_finished_spans(), "execute_tool lookup")
    assert attributes(execution)["error.type"] == error_type
    assert execution.status.status_code == StatusCode.ERROR


def test_retry_attempts_are_separate_error_spans() -> None:
    tracer, exporter = recording_tracer()

    with FakeProvider(
        [Reply(SERVER_ERROR_STATUS, body="{}"), openai_text("Done.")]
    ) as fake:
        agent = Agent(AGENT_NAME, MODEL, providers=providers_for(fake), tracer=tracer)
        result = asyncio.run(agent.run("Hello", run_id=RUN_ID))

    failed, succeeded = named(exporter.get_finished_spans(), CHAT_SPAN)
    assert result.status == "completed"
    assert attributes(failed)["error.type"] == "server_error"
    assert failed.status.status_code == StatusCode.ERROR
    assert "error.type" not in attributes(succeeded)
    assert succeeded.status.status_code == StatusCode.UNSET


def test_resume_and_approve_open_invoke_agent_spans() -> None:
    tracer, exporter = recording_tracer()
    sent: list[str] = []

    @tool(requires_approval=True)
    def send_report(summary: str) -> str:
        sent.append(summary)
        return "sent"

    with FakeProvider(
        [],
        reply_to=reply_by_tool_results(
            {
                0: openai_tool_calls(
                    ("call_a", "send_report", {"summary": "a"}),
                    ("call_b", "send_report", {"summary": "b"}),
                ),
                2: openai_text("One report sent."),
            }
        ),
    ) as fake:
        agent = Agent(
            AGENT_NAME,
            MODEL,
            tools=[send_report],
            providers=providers_for(fake),
            tracer=tracer,
        )

        async def act() -> None:
            await agent.run("Send both reports.", run_id=RUN_ID)
            await agent.approve(RUN_ID, "call_a")
            await agent.deny(RUN_ID, "call_b", "not now")
            await agent.resume(RUN_ID)
            with pytest.raises(RunNotFound):
                await agent.resume("absent-run")

        asyncio.run(act())

    spans = exporter.get_finished_spans()
    invokes = named(spans, INVOKE_SPAN)
    assert sent == ["a"]
    assert [attributes(span)["hawser_agents.run_id"] for span in invokes] == [
        RUN_ID,
        RUN_ID,
        RUN_ID,
        RUN_ID,
        "absent-run",
    ]
    [execution] = named(spans, "execute_tool send_report")
    assert parent_id(execution) == own_id(invokes[1])
    assert [parent_id(chat) for chat in named(spans, CHAT_SPAN)] == [
        own_id(invokes[0]),
        own_id(invokes[2]),
    ]
    assert "error.type" not in attributes(invokes[3])
    assert attributes(invokes[4])["error.type"] == "RunNotFound"
    assert invokes[4].status.status_code == StatusCode.ERROR


def test_content_absent_by_default() -> None:
    tracer, exporter = recording_tracer()

    run_canary_task(tracer)

    texts = [span_text(span) for span in exporter.get_finished_spans()]
    hits = Counter(
        source
        for text in texts
        for source, canary in CANARIES.items()
        if canary in text
    )
    assert len(texts) == 4
    assert hits == Counter()


def plain(value: object) -> object:
    return json.loads(json.dumps(value))


@pytest.fixture(scope="module")
def captured_spans() -> Sequence[ReadableSpan]:
    tracer, exporter = recording_tracer()
    run_canary_task(tracer, capture_content=True)
    return exporter.get_finished_spans()


CANARY_USER_MESSAGE = {
    "role": "user",
    "parts": [{"type": "text", "content": f"Weather? {CANARIES['input']}"}],
}
CANARY_TOOL_CALL_MESSAGE = {
    "role": "assistant",
    "parts": [
        {
            "type": "tool_call",
            "id": "call_weather",
            "name": "get_weather",
            "arguments": {"city": CANARIES["arguments"]},
        }
    ],
}


def test_captured_messages_are_structured(
    captured_spans: Sequence[ReadableSpan],
) -> None:
    first_chat, last_chat = named(captured_spans, CHAT_SPAN)

    assert plain(attributes(first_chat)["gen_ai.input.messages"]) == [
        CANARY_USER_MESSAGE
    ]
    assert plain(attributes(last_chat)["gen_ai.output.messages"]) == [
        {
            "role": "assistant",
            "parts": [{"type": "text", "content": f"Sunny, {CANARIES['reply']}"}],
        }
    ]


def test_tool_call_parts_round_trip(captured_spans: Sequence[ReadableSpan]) -> None:
    first_chat, last_chat = named(captured_spans, CHAT_SPAN)

    assert plain(attributes(first_chat)["gen_ai.output.messages"]) == [
        CANARY_TOOL_CALL_MESSAGE
    ]
    assert plain(attributes(last_chat)["gen_ai.input.messages"]) == [
        CANARY_USER_MESSAGE,
        CANARY_TOOL_CALL_MESSAGE,
        {
            "role": "tool",
            "parts": [
                {
                    "type": "tool_call_response",
                    "id": "call_weather",
                    "response": (
                        f"18 celsius in {CANARIES['arguments']}, {CANARIES['result']}"
                    ),
                }
            ],
        },
    ]


def test_system_instructions_is_text_part(
    captured_spans: Sequence[ReadableSpan],
) -> None:
    [invoke] = named(captured_spans, INVOKE_SPAN)

    assert plain(attributes(invoke)["gen_ai.system_instructions"]) == [
        {"type": "text", "content": f"Be brief. {CANARIES['instructions']}"}
    ]


def offered_definitions(request: RecordedRequest) -> list[dict[str, object]]:
    return [
        {"type": "function", **declared["function"]}
        for declared in json.loads(request.body)["tools"]
    ]


def test_tool_definitions_on_chat_span() -> None:
    tracer, exporter = recording_tracer()
    mcp_tool = "srv__search"

    async def run_and_close(agent: Agent) -> None:
        try:
            await agent.run("Find it.", run_id=RUN_ID)
        finally:
            await agent.aclose()

    with (
        FakeMcpHttp(Script(tools=[text_tool("search")])) as mcp,
        FakeProvider(
            [
                openai_tool_calls(("call_search", mcp_tool, {"q": "oslo"})),
                openai_text("Done."),
            ]
        ) as fake,
    ):
        agent = Agent(
            AGENT_NAME,
            MODEL,
            tools=[weather_tool()],
            mcp=[McpHttp("srv", mcp.url)],
            permissions=Permissions(allow=(Rule("get_weather"), Rule("srv/*"))),
            providers=providers_for(fake),
            tracer=tracer,
            capture_content=True,
        )
        asyncio.run(run_and_close(agent))

    spans = exporter.get_finished_spans()
    [invoke] = named(spans, INVOKE_SPAN)
    first_chat, _ = named(spans, CHAT_SPAN)
    offered = offered_definitions(fake.requests[0])
    assert plain(attributes(first_chat)["gen_ai.tool.definitions"]) == offered
    assert sorted(str(definition["name"]) for definition in offered) == [
        "get_weather",
        mcp_tool,
    ]
    assert len(named(spans, f"execute_tool {mcp_tool}")) == 1
    assert "gen_ai.tool.definitions" not in attributes(invoke)


@pytest.mark.parametrize(
    "output",
    [{"orders": [{"id": "o-1", "note": None}]}, "two orders", None],
    ids=["mapping_with_nested_null", "string", "null"],
)
def test_tool_arguments_and_result_structured(output: object) -> None:
    tracer, exporter = recording_tracer()

    @tool
    def lookup_orders(customer: str) -> object:
        return output

    with FakeProvider(
        [
            openai_tool_calls(("call_orders", "lookup_orders", {"customer": "c-1"})),
            openai_text("Done."),
        ]
    ) as fake:
        agent = Agent(
            AGENT_NAME,
            MODEL,
            tools=[lookup_orders],
            providers=providers_for(fake),
            tracer=tracer,
            capture_content=True,
        )
        asyncio.run(agent.run("Orders?", run_id=RUN_ID))

    [execution] = named(exporter.get_finished_spans(), "execute_tool lookup_orders")
    recorded = attributes(execution)
    assert plain(recorded["gen_ai.tool.call.arguments"]) == {"customer": "c-1"}
    result = recorded.get("gen_ai.tool.call.result")
    assert ("gen_ai.tool.call.result" in recorded, plain(result)) == (
        output is not None,
        output,
    )


def test_global_tracer_noop_without_sdk() -> None:
    tracer, _ = recording_tracer()

    untraced = run_canary_task(None)
    traced = run_canary_task(tracer, capture_content=True)

    assert asyncio.run(untraced.load(DEFAULT_TENANT, RUN_ID)) == asyncio.run(
        traced.load(DEFAULT_TENANT, RUN_ID)
    )


def failing_then_rejected_run() -> None:
    with FakeProvider(
        [
            Reply(
                SERVER_ERROR_STATUS, body=f'{{"error":"{CANARIES["provider_error"]}"}}'
            ),
            Reply(
                SERVER_ERROR_STATUS, body=f'{{"error":"{CANARIES["provider_error"]}"}}'
            ),
            Reply(401, body_file="anthropic-error-authentication.json"),
        ]
    ) as fake:
        agent = Agent(
            AGENT_NAME,
            MODEL,
            instructions=CANARIES["instructions"],
            fallback=(FALLBACK_MODEL,),
            retry=Retry(max_retries=1),
            providers=providers_for(fake),
        )
        result = asyncio.run(agent.run(CANARIES["input"], run_id=RUN_ID))
    assert (result.status, result.reason) == ("suspended", "provider_rejected")


PAGE_BYTES = 1_500
TRIM_WINDOW = ModelSettings(context_window=2_000, max_output_tokens=1_000)


def trimmed_then_stopped_run() -> None:
    @tool
    def fetch(page: str) -> str:
        return CANARIES["result"] + "x" * PAGE_BYTES

    def fetch_call(index: int) -> Reply:
        arguments = {"page": f"{CANARIES['arguments']}-{index}"}
        return openai_tool_calls((f"call_{index}", "fetch", arguments), usage=None)

    with FakeProvider([fetch_call(1), fetch_call(2), fetch_call(3)]) as fake:
        agent = Agent(
            AGENT_NAME,
            MODEL,
            instructions=CANARIES["instructions"],
            tools=[fetch],
            providers=providers_for(fake),
            budgets=Budgets(steps=3),
            models={MODEL: TRIM_WINDOW},
        )
        result = asyncio.run(agent.run(CANARIES["input"], run_id=RUN_ID))
    assert len(request_messages(fake, 2)) < len(request_messages(fake, 1)) + 2
    assert (result.status, result.reason) == ("stopped", "budget_steps")


def missing_run() -> None:
    agent = Agent(AGENT_NAME, MODEL, instructions=CANARIES["instructions"])
    with pytest.raises(RunNotFound):
        asyncio.run(agent.resume(RUN_ID))


@pytest.fixture(scope="module")
def run_records() -> Sequence[logging.LogRecord]:
    with captured_logs() as records:
        failing_then_rejected_run()
        trimmed_then_stopped_run()
        missing_run()
    return list(records)


def rebuilt(record: logging.LogRecord) -> LogRecord:
    fields = {
        key: value
        for key, value in record.__dict__.items()
        if key in LOG_FIELDS - {"event"}
    }
    return LogRecord(record.levelno, record_event(record), cast(LogFields, fields))


def test_one_log_record_per_event_kind(
    run_records: Sequence[logging.LogRecord],
) -> None:
    by_kind = {record_event(record): record for record in run_records}
    fields = {kind: record.__dict__ for kind, record in by_kind.items()}

    assert Counter(record_event(record) for record in run_records) == dict.fromkeys(
        by_kind, 1
    )
    assert {kind: record.levelno for kind, record in by_kind.items()} == {
        "model_retry": logging.INFO,
        "model_fallback": logging.INFO,
        "history_trimmed": logging.INFO,
        "run_stopped": logging.WARNING,
        "run_suspended": logging.WARNING,
        "sdk_error": logging.DEBUG,
    }
    assert all(
        record.getMessage() == message_text(rebuilt(record)) for record in run_records
    )
    assert (
        by_kind["sdk_error"].getMessage()
        == f"sdk_error run_id={RUN_ID} tenant=default class=RunNotFound"
    )
    assert (fields["model_retry"]["class"], fields["model_retry"]["model"]) == (
        "server_error",
        MODEL,
    )
    assert (fields["model_fallback"]["class"], fields["model_fallback"]["model"]) == (
        "server_error",
        FALLBACK_MODEL,
    )
    assert fields["run_suspended"]["reason"] == "provider_rejected"
    assert fields["run_stopped"]["reason"] == "budget_steps"
    assert fields["sdk_error"]["class"] == "RunNotFound"
    assert all(record.__dict__["run_id"] == RUN_ID for record in run_records)
    assert all(
        set(record.__dict__) - STANDARD_RECORD_ATTRIBUTES <= LOG_FIELDS
        for record in run_records
    )


def test_logs_carry_no_payload(run_records: Sequence[logging.LogRecord]) -> None:
    texts = [log_text(record) for record in run_records]

    hits = Counter(
        source
        for text in texts
        for source, canary in CANARIES.items()
        if canary in text
    )

    assert len(texts) == 6
    assert hits == Counter()


def test_message_text_lists_fields_in_builder_order() -> None:
    error = LogRecord(
        logging.DEBUG,
        "sdk_error",
        {"run_id": "r-1", "tenant": "acme", "class": "RunNotFound"},
    )
    trimmed = LogRecord(logging.INFO, "history_trimmed", {"run_id": "r-1", "seq": 3})

    assert message_text(error) == "sdk_error run_id=r-1 tenant=acme class=RunNotFound"
    assert message_text(trimmed) == "history_trimmed run_id=r-1 seq=3"


@pytest.mark.parametrize(
    "problem",
    [
        "a b",
        'say "hi"',
        "k=v",
        "line\nforged=1",
        "é",
        "\x1b[31m",
        "\x7f",
        "back\\slash",
        "",
    ],
)
def test_message_text_quotes_unsafe_values(problem: str) -> None:
    text = message_text(
        LogRecord(logging.WARNING, "redaction_failed", {"problem": problem})
    )

    assert text == f"redaction_failed problem={json.dumps(problem)}"
    assert not {"\n", "\r", "\x1b"} & set(text)
    assert text.isascii()


def test_disabled_level_builds_no_text(monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[LogRecord] = []

    def counting_message_text(record: LogRecord) -> str:
        built.append(record)
        return message_text(record)

    monkeypatch.setattr(tracing, "message_text", counting_message_text)
    fields: LogFields = {"run_id": RUN_ID, "seq": 1}
    with captured_logs() as records:
        logging.getLogger("hawser_agents").setLevel(logging.WARNING)
        log_event(LogRecord(logging.INFO, "history_trimmed", fields))
        log_event(LogRecord(logging.DEBUG, "sdk_error", fields))
        assert (len(built), len(records)) == (0, 0)
        log_event(LogRecord(logging.WARNING, "run_stopped", fields))

    assert (len(built), len(records)) == (1, 1)


def unknown_run_read() -> None:
    agent = Agent(AGENT_NAME, MODEL, instructions=CANARIES["instructions"])
    with pytest.raises(RunNotFound):
        asyncio.run(agent.get(RUN_ID))


def unknown_call_approved() -> None:
    @tool(requires_approval=True)
    def send_report(summary: str) -> str:
        return "sent"

    reply = openai_tool_calls(("call_a", "send_report", {"summary": "a"}))
    with FakeProvider([reply]) as fake:
        agent = Agent(
            AGENT_NAME, MODEL, tools=[send_report], providers=providers_for(fake)
        )

        async def act() -> None:
            result = await agent.run("Send the report.", run_id=RUN_ID)
            assert result.status == "suspended"
            await agent.approve(RUN_ID, "call_unknown")

        with pytest.raises(ApprovalNotPending):
            asyncio.run(act())


def run_without_api_key() -> None:
    agent = Agent(AGENT_NAME, MODEL, providers=Providers())
    with pytest.raises(MissingApiKey):
        asyncio.run(agent.run(CANARIES["input"], run_id=RUN_ID))


@pytest.mark.parametrize(
    "raise_error", [unknown_run_read, unknown_call_approved, run_without_api_key]
)
def test_unconfigured_process_prints_nothing_for_raised_errors(
    raise_error: Callable[[], None],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    root = logging.getLogger()
    sdk_logger = logging.getLogger("hawser_agents")
    saved = (root.handlers[:], root.level, sdk_logger.level)
    root.handlers.clear()
    root.setLevel(logging.WARNING)
    sdk_logger.setLevel(logging.NOTSET)
    try:
        raise_error()
    finally:
        root.handlers[:] = saved[0]
        root.setLevel(saved[1])
        sdk_logger.setLevel(saved[2])

    assert capsys.readouterr().err == ""


def test_child_agent_spans_nest_under_the_calling_tool_span() -> None:
    tracer, exporter = recording_tracer()
    script = reply_by_instructions(
        {
            "You route.": {
                0: openai_tool_calls(("call_child", "helper", {"input": "Hi"})),
                1: openai_tool_calls(("call_handoff", "handoff__specialist", {})),
            },
            "You help.": {0: openai_text("helped")},
            "You specialise.": {0: openai_text("specialised")},
        }
    )

    with FakeProvider((), reply_to=script) as fake:
        helper = Agent("helper", MODEL, "You help.", providers=providers_for(fake))
        specialist = Agent(
            "specialist", MODEL, "You specialise.", providers=providers_for(fake)
        )
        router = Agent(
            "router",
            MODEL,
            "You route.",
            [helper.as_tool(description="Ask the helper")],
            providers=providers_for(fake),
            handoffs=[specialist],
            permissions=Permissions(
                allow=[Rule("helper"), Rule("handoff__specialist")]
            ),
            tracer=tracer,
        )
        result = asyncio.run(router.run("Hi", run_id=RUN_ID, tenant=TENANT_A))

    spans = exporter.get_finished_spans()
    [root] = named(spans, "invoke_agent router")
    [helper_tool] = named(spans, "execute_tool helper")
    [helper_run] = named(spans, "invoke_agent helper")
    [handoff_tool] = named(spans, "execute_tool handoff__specialist")
    [specialist_run] = named(spans, "invoke_agent specialist")
    assert result.output == "specialised"
    assert parent_id(helper_tool) == own_id(root)
    assert parent_id(helper_run) == own_id(helper_tool)
    assert parent_id(handoff_tool) == own_id(root)
    assert parent_id(specialist_run) == own_id(handoff_tool)
    assert [attributes(span).get(TENANT_ATTRIBUTE) for span in spans] == [
        TENANT_A
    ] * len(spans)


def test_child_call_span_is_named_after_the_tool_the_model_called() -> None:
    tracer, exporter = recording_tracer()
    script = reply_by_instructions(
        {
            "You route.": {
                0: openai_tool_calls(("call_child", "ask_second", {"input": "Hi"})),
                1: openai_text("routed"),
            },
            "You help.": {0: openai_text("helped")},
        }
    )

    with FakeProvider((), reply_to=script) as fake:
        helper = Agent("helper", MODEL, "You help.", providers=providers_for(fake))
        router = Agent(
            "router",
            MODEL,
            "You route.",
            [
                helper.as_tool(name="ask_first", description="Ask the helper"),
                helper.as_tool(name="ask_second", description="Ask the helper"),
            ],
            providers=providers_for(fake),
            permissions=Permissions(allow=[Rule("ask_first"), Rule("ask_second")]),
            tracer=tracer,
        )
        asyncio.run(router.run("Hi", run_id=RUN_ID, tenant=TENANT_A))

    spans = exporter.get_finished_spans()
    assert [span.name for span in spans if span.name.startswith("execute_tool ")] == [
        "execute_tool ask_second"
    ]


def test_closed_child_span_is_named_after_the_tool_the_model_called() -> None:
    tracer, exporter = recording_tracer()
    script = reply_by_instructions(
        {
            "You route.": {
                0: openai_tool_calls(("call_child", "ask_second", {"input": "Hi"}))
            },
            "You help.": {0: openai_tool_calls(("call_pay", "pay", {}))},
        }
    )

    @tool(requires_approval=True)
    def pay() -> str:
        return "paid"

    with FakeProvider((), reply_to=script) as fake:
        helper = Agent(
            "helper", MODEL, "You help.", [pay], providers=providers_for(fake)
        )
        router = Agent(
            "router",
            MODEL,
            "You route.",
            [
                helper.as_tool(name="ask_first", description="Ask the helper"),
                helper.as_tool(name="ask_second", description="Ask the helper"),
            ],
            providers=providers_for(fake),
            store=InMemoryStore(),
            permissions=Permissions(allow=[Rule("ask_first"), Rule("ask_second")]),
            tracer=tracer,
        )
        asyncio.run(router.run("Hi", run_id=RUN_ID))
        exporter.clear()
        asyncio.run(router.close_run(RUN_ID))

    spans = exporter.get_finished_spans()
    assert [span.name for span in spans if span.name.startswith("execute_tool ")] == [
        "execute_tool ask_second"
    ]


def test_handoff_limit_logs_run_stopped_warning_then_info() -> None:
    script = reply_by_instructions(
        {
            "You are A.": defaultdict(
                lambda: openai_tool_calls(("call_b", "handoff__B", {}))
            ),
            "You are B.": defaultdict(
                lambda: openai_tool_calls(("call_a", "handoff__A", {}))
            ),
        }
    )

    with FakeProvider((), reply_to=script) as fake, captured_logs() as records:
        b = Agent(
            "B",
            MODEL,
            "You are B.",
            providers=providers_for(fake),
            handoffs=["A"],
            permissions=Permissions(allow=[Rule("handoff__A")]),
        )
        a = Agent(
            "A",
            MODEL,
            "You are A.",
            providers=providers_for(fake),
            handoffs=[b],
            permissions=Permissions(allow=[Rule("handoff__B")]),
        )
        result = asyncio.run(a.run("Ping", run_id=RUN_ID))

    stops = [
        record
        for record in records
        if record_event(record) in ("handoff_limit", "run_stopped")
    ]
    assert result.reason == "handoff_limit"
    assert [(record_event(record), record.levelno) for record in stops] == [
        ("run_stopped", logging.WARNING),
        ("handoff_limit", logging.INFO),
    ]
    stopped, limited = stops
    assert (stopped.__dict__["reason"], stopped.__dict__["run_id"]) == (
        "handoff_limit",
        result.run_id,
    )
    assert (
        limited.__dict__["run_id"],
        limited.__dict__["tenant"],
        limited.__dict__["seq"],
    ) == (result.run_id, stopped.__dict__["tenant"], stopped.__dict__["seq"])


NON_BOOLEAN_CAPTURE_CONTENT = {"string_false": "false", "integer_one": 1}


@pytest.mark.parametrize(
    "capture_content",
    NON_BOOLEAN_CAPTURE_CONTENT.values(),
    ids=NON_BOOLEAN_CAPTURE_CONTENT.keys(),
)
def test_non_boolean_capture_content_rejected_at_construction(
    capture_content: Any,
) -> None:
    with pytest.raises(TypeError, match="^capture_content must be a bool$"):
        Agent(AGENT_NAME, MODEL, capture_content=capture_content)
