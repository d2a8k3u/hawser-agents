import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable, Mapping, Sequence

import pytest
from fake_provider import (
    FakeProvider,
    Reply,
    openai_tool_call_events,
    sse_fixture,
    sse_fixture_events,
    sse_frame,
    sse_twin,
)
from tracing_harness import DETERMINISTIC_CLOCK

from hawser_agents import (
    Agent,
    CoreDefect,
    Done,
    InMemoryStore,
    ModelSettings,
    ProviderConfig,
    Providers,
    Restart,
    RunEvent,
    RunResult,
    StepEnd,
    StreamEvent,
    TextDelta,
    Tool,
    ToolCallDelta,
    ToolCallEnd,
    ToolCallStart,
    tool,
)
from hawser_agents.agent import STREAM_QUEUE_EVENTS
from hawser_agents.core import CoreRun, Doc, parse_doc
from hawser_agents.run.inputs import CoreInput
from hawser_agents.stores.contract import DEFAULT_TENANT
from hawser_agents.stream import (
    SseEvent,
    StreamBuffer,
    run_events_of,
    stream_batches,
)

RUN_ID = "stream-events"
KEY = "sk-stream-events-key"
LOCAL_MODEL = "local:llama3"
RESPONSES_MODEL = "gpt-6.2-sol"
LOCAL_WINDOWS = {
    LOCAL_MODEL: ModelSettings(context_window=8_192, max_output_tokens=1_024)
}
TOOL_CALL_MODELS = {
    "openai": "gpt-5.5",
    "local": LOCAL_MODEL,
    "anthropic": "claude-haiku-4-5",
    "gemini": "gemini-3.5-flash",
    "openai-responses": RESPONSES_MODEL,
}
WEATHER_CITIES = [{"city": "Oslo"}, {"city": "Rome"}]
CHAT_CALLS = [
    ("call_a", "get_weather", '{"city":"Oslo"}'),
    ("call_b", "get_weather", '{"city":"Rome"}'),
]
EVENT_INTERVAL_S = 0.01
SLOW_READ_S = 0.05
STALL_TIMEOUT_S = 0.3
SCENARIO_LIMIT_S = 10
CANARY = "canary"
REDACTED_CANARY = f"[REDACTED:{CANARY}]"
UNNAMED_REDACTION = "[REDACTED:]"


def all_providers(base_url: str, timeout_s: float = 60) -> Providers:
    keyed = ProviderConfig(base_url=base_url, api_key=KEY, timeout_s=timeout_s)
    return Providers(
        openai=keyed,
        anthropic=keyed,
        gemini=keyed,
        local=ProviderConfig(base_url=base_url),
        clock=DETERMINISTIC_CLOCK,
    )


def recording_tool(calls: list[str]) -> Tool:
    @tool
    def get_weather(city: str) -> str:
        calls.append(city)
        return f"sunny in {city}"

    return get_weather


def lookup_tool() -> Tool:
    @tool
    def lookup(key: str) -> str:
        return "found"

    return lookup


def tool_agent(
    model: str,
    base_url: str,
    *,
    store: InMemoryStore | None = None,
    tools: Sequence[Tool] = (),
    secrets: Mapping[str, str] = {},
    timeout_s: float = 60,
) -> Agent:
    return Agent(
        "assistant",
        model,
        tools=tools or [recording_tool([])],
        store=store if store is not None else InMemoryStore(),
        providers=all_providers(base_url, timeout_s),
        models=LOCAL_WINDOWS,
        secrets=secrets,
    )


async def consume_events(agent: Agent) -> list[RunEvent]:
    return [event async for event in agent.stream_events("Hello?", run_id=RUN_ID)]


async def consume_stream(agent: Agent) -> list[StreamEvent]:
    return [event async for event in agent.stream("Hello?", run_id=RUN_ID)]


def tool_call_replies(provider: str, event_interval_s: float) -> list[Reply]:
    return [
        sse_fixture(f"{provider}-stream-tool-calls", event_interval_s=event_interval_s),
        sse_fixture(f"{provider}-stream-text", event_interval_s=event_interval_s),
    ]


def streamed_calls(events: Sequence[RunEvent]) -> list[tuple[str, str, str]]:
    calls: list[tuple[str, str, str]] = []
    open_calls: dict[int, tuple[ToolCallStart, str]] = {}
    started: list[int] = []
    ended: list[int] = []
    for event in events:
        if isinstance(event, ToolCallStart):
            assert event.index not in started
            started.append(event.index)
            open_calls[event.index] = (event, "")
        elif isinstance(event, ToolCallDelta):
            start, arguments = open_calls[event.index]
            open_calls[event.index] = (start, arguments + event.arguments)
        elif isinstance(event, ToolCallEnd):
            start, arguments = open_calls.pop(event.index)
            ended.append(event.index)
            calls.append((start.call_id, start.name, arguments))
        elif isinstance(event, StepEnd | Restart | Done):
            assert open_calls == {}
            assert ended == started
            started, ended = [], []
    return calls


def result_of(events: Sequence[RunEvent]) -> RunResult:
    done = events[-1]
    assert isinstance(done, Done)
    return done.result


def joined_text(events: Sequence[RunEvent]) -> str:
    return "".join(event.text for event in events if isinstance(event, TextDelta))


def stored_entries(store: InMemoryStore) -> tuple[str, ...]:
    loaded = asyncio.run(store.load(DEFAULT_TENANT, RUN_ID))
    assert loaded is not None
    return loaded.entries


def string_leaves(value: object) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, Mapping):
        return [leaf for item in value.values() for leaf in string_leaves(item)]
    if isinstance(value, list):
        return [leaf for item in value for leaf in string_leaves(item)]
    return []


def test_stream_events_yields_tool_call_events() -> None:
    calls: list[str] = []
    with FakeProvider(tool_call_replies("openai", EVENT_INTERVAL_S)) as fake:
        agent = tool_agent("gpt-5.5", fake.url, tools=[recording_tool(calls)])
        events = asyncio.run(consume_events(agent))

    step_end = events.index(StepEnd())
    assert [event for event in events if isinstance(event, ToolCallStart)] == [
        ToolCallStart(0, "call_a", "get_weather"),
        ToolCallStart(1, "call_b", "get_weather"),
    ]
    assert streamed_calls(events) == CHAT_CALLS
    assert {type(event) for event in events[step_end + 1 :]} == {TextDelta, Done}
    assert joined_text(events) == result_of(events).output != ""
    assert calls == ["Oslo", "Rome"]


@pytest.mark.parametrize("provider", TOOL_CALL_MODELS.keys())
def test_every_start_has_one_end(provider: str) -> None:
    with FakeProvider(tool_call_replies(provider, EVENT_INTERVAL_S)) as fake:
        events = asyncio.run(
            consume_events(tool_agent(TOOL_CALL_MODELS[provider], fake.url))
        )

    calls = streamed_calls(events)
    assert [name for _, name, _ in calls] == ["get_weather", "get_weather"]
    assert [json.loads(arguments) for _, _, arguments in calls] == WEATHER_CITIES
    assert result_of(events).status == "completed"


def test_no_tool_runs_before_its_call_end_is_read() -> None:
    calls: list[str] = []

    async def calls_when_each_end_is_read(agent: Agent) -> list[int]:
        seen: list[int] = []
        async for event in agent.stream_events("Hello?", run_id=RUN_ID):
            if isinstance(event, ToolCallEnd):
                seen.append(len(calls))
            await asyncio.sleep(SLOW_READ_S)
        return seen

    with FakeProvider(tool_call_replies("openai", EVENT_INTERVAL_S)) as fake:
        agent = tool_agent("gpt-5.5", fake.url, tools=[recording_tool(calls)])
        seen = asyncio.run(calls_when_each_end_is_read(agent))

    assert seen == [0, 0]
    assert calls == ["Oslo", "Rome"]


def test_restart_voids_the_attempt_tool_events() -> None:
    store = InMemoryStore()
    cut = Reply(
        events=sse_fixture("openai-stream-tool-calls").events,
        event_interval_s=EVENT_INTERVAL_S,
        cut_after_events=3,
    )
    with FakeProvider([cut, *tool_call_replies("openai", EVENT_INTERVAL_S)]) as fake:
        events = asyncio.run(
            consume_events(tool_agent("gpt-5.5", fake.url, store=store))
        )

    restart_at = events.index(Restart("retry"))
    assert [event for event in events if isinstance(event, Restart)] == [
        Restart("retry")
    ]
    assert events[0] == ToolCallStart(0, "call_a", "get_weather")
    assert events[restart_at - 1] == ToolCallEnd(0)
    assert streamed_calls(events) == [
        ("call_a", "get_weather", '{"city":'),
        *CHAT_CALLS,
    ]
    assert result_of(events).status == "completed"
    assert [
        json.loads(entry)["class"]
        for entry in stored_entries(store)
        if json.loads(entry)["type"] == "model_failed"
    ] == ["connection"]


SECRET_FORMS = {
    "plain": (
        "canary-secret-4b9e7d",
        ['{"key":"canary-sec', 'ret-4b9e7d"}'],
        REDACTED_CANARY,
    ),
    "json_escaped": (
        'canary"secret-4b9e7d',
        ['{"key":"canary\\', '"secret-4b9e7d"}'],
        UNNAMED_REDACTION,
    ),
    "unicode_escape": (
        "canary-secret-4b9e7d",
        ['{"key":"\\u00', '63anary-secret-4b9e7d"}'],
        REDACTED_CANARY,
    ),
    "escaped_slash": (
        "canary/secret-4b9e7d",
        ['{"key":"canary\\/sec', 'ret-4b9e7d"}'],
        REDACTED_CANARY,
    ),
}


@pytest.mark.parametrize(
    ("secret", "fragments", "redacted"),
    SECRET_FORMS.values(),
    ids=SECRET_FORMS.keys(),
)
def test_stream_events_masks_secret_forms(
    secret: str, fragments: list[str], redacted: str
) -> None:
    store = InMemoryStore()
    written = "".join(fragments)
    replies = [
        Reply(
            events=openai_tool_call_events("call_s", "lookup", fragments),
            event_interval_s=EVENT_INTERVAL_S,
        ),
        sse_fixture("openai-stream-text", event_interval_s=EVENT_INTERVAL_S),
    ]
    with FakeProvider(replies) as fake:
        agent = tool_agent(
            "gpt-5.5",
            fake.url,
            store=store,
            tools=[lookup_tool()],
            secrets={CANARY: secret},
        )
        events = asyncio.run(consume_events(agent))

    [(_, _, arguments)] = streamed_calls(events)
    assert json.loads(arguments) == {"key": redacted}
    assert secret not in arguments
    journaled = [
        leaf
        for entry in stored_entries(store)
        for leaf in string_leaves(json.loads(entry))
    ]
    assert not any(secret in leaf or written in leaf for leaf in journaled)


def test_stream_projection_unchanged() -> None:
    with FakeProvider(tool_call_replies("anthropic", EVENT_INTERVAL_S)) as fake:
        run_events = asyncio.run(
            consume_events(tool_agent("claude-haiku-4-5", fake.url))
        )
    with FakeProvider(tool_call_replies("anthropic", EVENT_INTERVAL_S)) as fake:
        stream_events = asyncio.run(
            consume_stream(tool_agent("claude-haiku-4-5", fake.url))
        )

    assert {type(event) for event in stream_events} == {TextDelta, StepEnd, Done}
    assert stream_events == [
        event
        for event in run_events
        if not isinstance(event, ToolCallStart | ToolCallDelta | ToolCallEnd)
    ]


def test_one_model_stream_submit_per_sse_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    batch_sizes: list[int] = []
    submits: list[int] = []
    real_submit = CoreRun.submit

    def counted_batches(events: Sequence[SseEvent]) -> list[list[SseEvent]]:
        split = stream_batches(events)
        batch_sizes.extend(len(batch) for batch in split)
        return split

    def counted_submit(core: CoreRun, input: CoreInput) -> Doc:
        if input.get("type") == "model_stream":
            submits.append(1)
        return real_submit(core, input)

    monkeypatch.setattr("hawser_agents.providers.stream_batches", counted_batches)
    monkeypatch.setattr(CoreRun, "submit", counted_submit)
    one_chunk = b"".join(
        sse_frame(event, data)
        for event, data in sse_fixture_events("openai-stream-tool-calls")
    )
    replies = [Reply(body=one_chunk), sse_fixture("openai-stream-text")]
    with FakeProvider(replies) as fake:
        events = asyncio.run(consume_events(tool_agent("gpt-5.5", fake.url)))

    assert streamed_calls(events) == CHAT_CALLS
    assert len(submits) == len(batch_sizes)
    assert max(batch_sizes) > 1


@pytest.mark.parametrize(
    ("overflowed", "drained"),
    [
        (
            [ToolCallDelta(0, '{"a":'), ToolCallDelta(0, "1}")],
            [ToolCallDelta(0, '{"a":1}')],
        ),
        (
            [ToolCallDelta(0, "{"), ToolCallDelta(1, "}")],
            [ToolCallDelta(0, "{"), ToolCallDelta(1, "}")],
        ),
        (
            [TextDelta("a"), ToolCallDelta(0, "{")],
            [TextDelta("a"), ToolCallDelta(0, "{")],
        ),
    ],
    ids=["same_index", "other_index", "text_then_tool"],
)
def test_overflow_joins_tool_deltas_of_one_index(
    overflowed: list[RunEvent], drained: list[RunEvent]
) -> None:
    async def overflow_then_drain() -> list[RunEvent | None]:
        buffer = StreamBuffer(1, project=run_events_of)
        for event in overflowed:
            buffer.overflow(event)
        buffer.close()
        return [await buffer.get() for _ in range(len(drained) + 1)]

    assert asyncio.run(overflow_then_drain()) == [*drained, None]


MALFORMED_ITEMS = {
    "unknown_type": {"type": "tool_call_pause", "index": 0},
    "index_bool": {"type": "tool_call_end", "index": True},
    "index_negative": {"type": "tool_call_end", "index": -1},
    "missing_name": {"type": "tool_call_start", "index": 0, "call_id": "call_a"},
}


@pytest.mark.parametrize("item", MALFORMED_ITEMS.values(), ids=MALFORMED_ITEMS.keys())
def test_malformed_stream_item_is_core_defect(item: dict[str, object]) -> None:
    doc = {"ok": {"status": "running", "entries": [], "effects": [], "stream": [item]}}

    with pytest.raises(
        CoreDefect, match=r"^core returned a malformed doc: doc\.ok\.stream"
    ):
        parse_doc(json.dumps(doc))


def test_responses_stream_events_equal_body() -> None:
    streamed_store, body_store = InMemoryStore(), InMemoryStore()
    with FakeProvider(tool_call_replies("openai-responses", EVENT_INTERVAL_S)) as fake:
        events = asyncio.run(
            consume_events(tool_agent(RESPONSES_MODEL, fake.url, store=streamed_store))
        )
    twins = [
        sse_twin("openai-responses-stream-tool-calls"),
        sse_twin("openai-responses-stream-text"),
    ]
    with FakeProvider(twins) as body_fake:
        result = asyncio.run(
            tool_agent(RESPONSES_MODEL, body_fake.url, store=body_store).run(
                "Hello?", run_id=RUN_ID
            )
        )

    assert [request.path for request in fake.requests] == ["/responses"] * 2
    assert stored_entries(streamed_store) == stored_entries(body_store)
    assert streamed_calls(events) == CHAT_CALLS
    assert events[-1] == Done(result)
    assert "enc-" not in repr(events)


SLOW_READER_FRAGMENTS = ['{"city":"', *["o"] * 200, '"}']


def test_stream_events_bounded_with_slow_reader(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="hawser_agents")
    replies = [
        Reply(
            events=openai_tool_call_events(
                "call_a", "get_weather", SLOW_READER_FRAGMENTS
            )
        ),
        sse_fixture("openai-stream-text"),
    ]

    async def stall_after_first_event(agent: Agent) -> list[RunEvent]:
        stream = agent.stream_events("Hello?", run_id=RUN_ID)
        first = await anext(stream)
        await asyncio.sleep(2 * STALL_TIMEOUT_S)
        return [first, *[event async for event in stream]]

    with FakeProvider(replies) as fake:
        agent = tool_agent("gpt-5.5", fake.url, timeout_s=STALL_TIMEOUT_S)
        events = asyncio.run(
            asyncio.wait_for(stall_after_first_event(agent), SCENARIO_LIMIT_S)
        )

    stalled = [
        record
        for record in caplog.records
        if record.__dict__.get("event") == "stream_consumer_stalled"
    ]
    deltas = [event for event in events if isinstance(event, ToolCallDelta)]
    assert len(stalled) == 1
    assert streamed_calls(events) == [
        ("call_a", "get_weather", "".join(SLOW_READER_FRAGMENTS))
    ]
    assert len(deltas) <= STREAM_QUEUE_EVENTS + 1
    assert result_of(events).status == "completed"


STREAM_OPENERS: dict[str, Callable[[Agent], AsyncIterator[RunEvent]]] = {
    "stream": lambda agent: agent.stream("Hello?", run_id=RUN_ID),
    "stream_events": lambda agent: agent.stream_events("Hello?", run_id=RUN_ID),
}


@pytest.mark.parametrize(
    "open_stream", STREAM_OPENERS.values(), ids=STREAM_OPENERS.keys()
)
def test_loop_shutdown_closes_a_held_stream_without_loop_errors(
    open_stream: Callable[[Agent], AsyncIterator[RunEvent]],
) -> None:
    loop_errors: list[dict[str, object]] = []
    held: list[AsyncIterator[RunEvent]] = []

    async def break_after_first_event(agent: Agent) -> None:
        asyncio.get_running_loop().set_exception_handler(
            lambda _, context: loop_errors.append(context)
        )
        stream = open_stream(agent)
        held.append(stream)
        async for _ in stream:
            break

    replies = [sse_fixture("openai-stream-text", event_interval_s=EVENT_INTERVAL_S)]
    with FakeProvider(replies) as fake:
        asyncio.run(break_after_first_event(tool_agent("gpt-5.5", fake.url)))

    assert loop_errors == []
