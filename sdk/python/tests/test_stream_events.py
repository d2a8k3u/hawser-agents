import asyncio
import itertools
import json
import logging
from collections.abc import AsyncIterator, Callable, Coroutine, Mapping, Sequence

import pytest
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    Reply,
    ReplyScript,
    instructions_of,
    openai_stream_chunk,
    openai_tool_call_events,
    sse_fixture,
    sse_fixture_events,
    sse_frame,
    sse_twin,
    tool_results_in,
)
from tracing_harness import DETERMINISTIC_CLOCK

from hawser_agents import (
    Agent,
    ChildEvent,
    ChildStreamEvent,
    CoreDefect,
    Done,
    InMemoryStore,
    ModelSettings,
    Permissions,
    ProviderConfig,
    Providers,
    Restart,
    Rule,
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
from hawser_agents.agent import STREAM_QUEUE_EVENTS, AgentTool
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


HALF_ESCAPED_SECRET = 'p"w\\d-77'
HALF_ESCAPED_FRAGMENTS = ['{"key":"p\\"w', '\\d-77"']
HALF_ESCAPED_SHOWN_CLEAR = (HALF_ESCAPED_SECRET, 'p\\"w\\d-77')
UNPARSABLE_ARGUMENTS_REDACTED = f'{{"key":"{REDACTED_CANARY}"'


def test_stream_events_masks_half_escaped_secret_in_unparsable_arguments() -> None:
    store = InMemoryStore()
    replies = [
        Reply(
            events=openai_tool_call_events("call_s", "lookup", HALF_ESCAPED_FRAGMENTS),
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
            secrets={CANARY: HALF_ESCAPED_SECRET},
        )
        events = asyncio.run(consume_events(agent))

    [(_, _, arguments)] = streamed_calls(events)
    assert arguments == UNPARSABLE_ARGUMENTS_REDACTED
    journaled = [
        leaf
        for entry in stored_entries(store)
        for leaf in string_leaves(json.loads(entry))
    ]
    assert UNPARSABLE_ARGUMENTS_REDACTED in journaled
    assert not any(
        clear in leaf for leaf in journaled for clear in HALF_ESCAPED_SHOWN_CLEAR
    )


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


ROOT_INSTRUCTIONS = "You route."
CHILD_INSTRUCTIONS = "You help."
GRANDCHILD_INSTRUCTIONS = "You look up."
AGENT_INPUT = '{"input":"Hi"}'
STREAMED_TEXT = "Hello! How can I help?"
TOOL_CALLS_FIXTURE = "openai-stream-tool-calls"
TEXT_FIXTURE = "openai-stream-text"
WEATHER_REPLIES: dict[int, Reply | str] = {0: TOOL_CALLS_FIXTURE, 2: TEXT_FIXTURE}

AgentReplies = Mapping[int, Reply | str]


def agent_calls(
    tool_name: str, *call_ids: str, text: str = "", arguments: str = AGENT_INPUT
) -> Reply:
    calls = [
        {
            "index": index,
            "id": call_id,
            "type": "function",
            "function": {"name": tool_name, "arguments": arguments},
        }
        for index, call_id in enumerate(call_ids)
    ]
    text_chunks = [("message", openai_stream_chunk({"content": text}, None))]
    return Reply(
        events=[
            *(text_chunks if text else []),
            ("message", openai_stream_chunk({"tool_calls": calls}, None)),
            ("message", openai_stream_chunk({}, "tool_calls")),
            ("message", "[DONE]"),
        ],
        event_interval_s=EVENT_INTERVAL_S,
    )


def asks_to_stream(request: RecordedRequest) -> bool:
    body: dict[str, object] = json.loads(request.body)
    return "stream" in body


def tree_script(replies: Mapping[str, AgentReplies]) -> ReplyScript:
    def reply(request: RecordedRequest) -> Reply:
        scripted = replies[instructions_of(request)][tool_results_in(request)]
        if isinstance(scripted, Reply):
            return scripted
        if asks_to_stream(request):
            return sse_fixture(scripted, event_interval_s=EVENT_INTERVAL_S)
        return sse_twin(scripted)

    return reply


def root_calling_children(*call_ids: str) -> AgentReplies:
    return {0: agent_calls("child", *call_ids), len(call_ids): TEXT_FIXTURE}


def tree_agent(
    base_url: str, *, grandchild: bool = False, root_secrets: Mapping[str, str] = {}
) -> Agent:
    providers = all_providers(base_url)
    child_tools: list[Tool | AgentTool] = [recording_tool([])]
    child_permissions = None
    if grandchild:
        leaf = Agent(
            "grandchild",
            "gpt-5.5",
            GRANDCHILD_INSTRUCTIONS,
            [recording_tool([])],
            providers=providers,
        )
        child_tools = [leaf.as_tool(description="Ask the grandchild")]
        child_permissions = Permissions(allow=[Rule("grandchild")])
    child = Agent(
        "child",
        "gpt-5.5",
        CHILD_INSTRUCTIONS,
        child_tools,
        providers=providers,
        permissions=child_permissions,
    )
    return Agent(
        "root",
        "gpt-5.5",
        ROOT_INSTRUCTIONS,
        [child.as_tool(description="Ask the child")],
        providers=providers,
        permissions=Permissions(allow=[Rule("child")]),
        secrets=root_secrets,
    )


async def consume_tree_events(agent: Agent, *, children: bool) -> list[RunEvent]:
    return [
        event
        async for event in agent.stream_events(
            "Hello?", run_id=RUN_ID, children=children
        )
    ]


def root_events(events: Sequence[RunEvent]) -> list[RunEvent]:
    return [event for event in events if not isinstance(event, ChildEvent)]


def child_events(events: Sequence[RunEvent]) -> list[ChildEvent]:
    return [event for event in events if isinstance(event, ChildEvent)]


def events_of_run(events: Sequence[RunEvent], run_id: str) -> list[ChildStreamEvent]:
    return [event.event for event in child_events(events) if event.run_id == run_id]


def child_run_ids(events: Sequence[RunEvent]) -> list[str]:
    return [child.run_id for child in result_of(events).children]


def child_requests(fake: FakeProvider) -> list[RecordedRequest]:
    return [
        request
        for request in fake.requests
        if instructions_of(request) == CHILD_INSTRUCTIONS
    ]


def test_children_off_keeps_todays_stream() -> None:
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: root_calling_children("call_c"),
            CHILD_INSTRUCTIONS: WEATHER_REPLIES,
        }
    )
    with FakeProvider((), reply_to=script) as fake:
        events = asyncio.run(consume_tree_events(tree_agent(fake.url), children=False))

    assert child_events(events) == []
    assert streamed_calls(events) == [("call_c", "child", AGENT_INPUT)]
    assert [asks_to_stream(request) for request in child_requests(fake)] == [
        False,
        False,
    ]
    assert result_of(events).status == "completed"


def test_children_on_wraps_child_events() -> None:
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: root_calling_children("call_c"),
            CHILD_INSTRUCTIONS: WEATHER_REPLIES,
        }
    )
    with FakeProvider((), reply_to=script) as fake:
        events = asyncio.run(consume_tree_events(tree_agent(fake.url), children=True))

    [child_run_id] = child_run_ids(events)
    wrapped = child_events(events)
    assert {(event.path, event.run_id) for event in wrapped} == {
        (("child",), child_run_id)
    }
    child_stream = events_of_run(events, child_run_id)
    assert streamed_calls(child_stream) == CHAT_CALLS
    assert joined_text(child_stream) == STREAMED_TEXT
    assert streamed_calls(root_events(events)) == [("call_c", "child", AGENT_INPUT)]
    assert [isinstance(event, Done) for event in events].count(True) == 1
    assert isinstance(events[-1], Done)


def test_child_events_mask_a_root_secret() -> None:
    secret, fragments, redacted = SECRET_FORMS["plain"]
    leaking_call = Reply(
        events=openai_tool_call_events("call_a", "get_weather", fragments),
        event_interval_s=EVENT_INTERVAL_S,
    )
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: root_calling_children("call_c"),
            CHILD_INSTRUCTIONS: {0: leaking_call, 1: TEXT_FIXTURE},
        }
    )
    with FakeProvider((), reply_to=script) as fake:
        agent = tree_agent(fake.url, root_secrets={CANARY: secret})
        events = asyncio.run(consume_tree_events(agent, children=True))

    [child_run_id] = child_run_ids(events)
    [(_, _, arguments)] = streamed_calls(events_of_run(events, child_run_id))
    assert json.loads(arguments) == {"key": redacted}
    assert not any(secret in repr(event) for event in child_events(events))


def test_grandchild_path_has_two_names() -> None:
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: root_calling_children("call_c"),
            CHILD_INSTRUCTIONS: {
                0: agent_calls("grandchild", "call_g"),
                1: TEXT_FIXTURE,
            },
            GRANDCHILD_INSTRUCTIONS: WEATHER_REPLIES,
        }
    )
    with FakeProvider((), reply_to=script) as fake:
        agent = tree_agent(fake.url, grandchild=True)
        events = asyncio.run(consume_tree_events(agent, children=True))

    [child_run_id] = child_run_ids(events)
    runs_by_path = {event.path: event.run_id for event in child_events(events)}
    grandchild_run_id = runs_by_path[("child", "grandchild")]
    assert runs_by_path == {
        ("child",): child_run_id,
        ("child", "grandchild"): grandchild_run_id,
    }
    assert grandchild_run_id != child_run_id
    assert streamed_calls(events_of_run(events, child_run_id)) == [
        ("call_g", "grandchild", AGENT_INPUT)
    ]
    assert streamed_calls(events_of_run(events, grandchild_run_id)) == CHAT_CALLS


def test_parallel_children_told_apart_by_run_id() -> None:
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: root_calling_children("call_c1", "call_c2"),
            CHILD_INSTRUCTIONS: WEATHER_REPLIES,
        }
    )
    with FakeProvider((), reply_to=script) as fake:
        events = asyncio.run(consume_tree_events(tree_agent(fake.url), children=True))

    run_ids = child_run_ids(events)
    assert len(set(run_ids)) == 2
    assert {event.run_id for event in child_events(events)} == set(run_ids)
    for run_id in run_ids:
        run_stream = events_of_run(events, run_id)
        starts = [event for event in run_stream if isinstance(event, ToolCallStart)]
        ends = [event for event in run_stream if isinstance(event, ToolCallEnd)]
        assert len(starts) == len(ends) == len(CHAT_CALLS)
        assert streamed_calls(run_stream) == CHAT_CALLS
        assert joined_text(run_stream) == STREAMED_TEXT


def cut_first_child_request(script: ReplyScript) -> ReplyScript:
    child_requests_seen = itertools.count()

    def reply(request: RecordedRequest) -> Reply:
        if (
            instructions_of(request) == CHILD_INSTRUCTIONS
            and next(child_requests_seen) == 0
        ):
            return Reply(
                events=sse_fixture_events(TOOL_CALLS_FIXTURE),
                event_interval_s=EVENT_INTERVAL_S,
                cut_after_events=3,
            )
        return script(request)

    return reply


def test_child_restart_voids_only_that_child() -> None:
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: root_calling_children("call_c1", "call_c2"),
            CHILD_INSTRUCTIONS: WEATHER_REPLIES,
        }
    )
    with FakeProvider((), reply_to=cut_first_child_request(script)) as fake:
        events = asyncio.run(consume_tree_events(tree_agent(fake.url), children=True))

    restarts = {
        run_id: [
            event
            for event in events_of_run(events, run_id)
            if isinstance(event, Restart)
        ]
        for run_id in child_run_ids(events)
    }
    assert sorted(restarts.values(), key=len) == [[], [Restart("retry")]]
    assert not any(isinstance(event, Restart) for event in root_events(events))
    for run_id, run_restarts in restarts.items():
        voided = [("call_a", "get_weather", '{"city":')] if run_restarts else []
        assert streamed_calls(events_of_run(events, run_id)) == [*voided, *CHAT_CALLS]
    assert result_of(events).status == "completed"


CHILD_A = ("child",)
OTHER_CHILD = ("other",)


@pytest.mark.parametrize(
    ("overflowed", "drained"),
    [
        (
            [
                ChildEvent(CHILD_A, "run-a", ToolCallDelta(0, '{"a":')),
                ChildEvent(CHILD_A, "run-a", ToolCallDelta(0, "1}")),
            ],
            [ChildEvent(CHILD_A, "run-a", ToolCallDelta(0, '{"a":1}'))],
        ),
        (
            [
                ChildEvent(CHILD_A, "run-a", TextDelta("a")),
                ChildEvent(CHILD_A, "run-a", TextDelta("b")),
            ],
            [ChildEvent(CHILD_A, "run-a", TextDelta("ab"))],
        ),
        (
            [
                ChildEvent(CHILD_A, "run-a", ToolCallDelta(0, "{")),
                ChildEvent(CHILD_A, "run-b", ToolCallDelta(0, "}")),
            ],
            [
                ChildEvent(CHILD_A, "run-a", ToolCallDelta(0, "{")),
                ChildEvent(CHILD_A, "run-b", ToolCallDelta(0, "}")),
            ],
        ),
        (
            [
                ChildEvent(CHILD_A, "run-a", TextDelta("a")),
                ChildEvent(OTHER_CHILD, "run-a", TextDelta("b")),
            ],
            [
                ChildEvent(CHILD_A, "run-a", TextDelta("a")),
                ChildEvent(OTHER_CHILD, "run-a", TextDelta("b")),
            ],
        ),
    ],
    ids=["same_run_tool", "same_run_text", "other_run", "other_path"],
)
def test_child_deltas_never_merged_across_runs(
    overflowed: list[RunEvent], drained: list[RunEvent]
) -> None:
    async def overflow_then_drain() -> list[RunEvent | None]:
        buffer = StreamBuffer(1, project=run_events_of)
        for event in overflowed:
            buffer.overflow(event)
        buffer.close()
        return [await buffer.get() for _ in range(len(drained) + 1)]

    assert asyncio.run(overflow_then_drain()) == [*drained, None]


CHILD_PAUSE_S = 0.3


class PeakBuffer(StreamBuffer[RunEvent]):
    peak = 0

    def _append(self, event: RunEvent) -> None:
        super()._append(event)
        self.peak = max(self.peak, len(self._events))


def test_children_share_the_root_buffer(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="hawser_agents")
    buffers: list[PeakBuffer] = []

    def peak_buffer(
        capacity: int, *, project: Callable[[Doc], Sequence[RunEvent]]
    ) -> PeakBuffer:
        buffer = PeakBuffer(capacity, project=project)
        buffers.append(buffer)
        return buffer

    monkeypatch.setattr("hawser_agents.agent.StreamBuffer", peak_buffer)
    long_call = Reply(
        events=openai_tool_call_events("call_a", "get_weather", SLOW_READER_FRAGMENTS)
    )
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: root_calling_children("call_c1", "call_c2"),
            CHILD_INSTRUCTIONS: {0: long_call, 1: TEXT_FIXTURE},
        }
    )

    async def pause_at_first_child_event(agent: Agent) -> list[RunEvent]:
        events: list[RunEvent] = []
        async for event in agent.stream_events("Hello?", run_id=RUN_ID, children=True):
            if isinstance(event, ChildEvent) and not child_events(events):
                await asyncio.sleep(CHILD_PAUSE_S)
            events.append(event)
        return events

    with FakeProvider((), reply_to=script) as fake:
        events = asyncio.run(
            asyncio.wait_for(
                pause_at_first_child_event(tree_agent(fake.url)), SCENARIO_LIMIT_S
            )
        )

    run_ids = child_run_ids(events)
    assert len(set(run_ids)) == 2
    for run_id in run_ids:
        run_stream = events_of_run(events, run_id)
        assert streamed_calls(run_stream) == [
            ("call_a", "get_weather", "".join(SLOW_READER_FRAGMENTS))
        ]
        assert joined_text(run_stream) == STREAMED_TEXT
    [buffer] = buffers
    assert buffer.peak == STREAM_QUEUE_EVENTS
    assert [
        record
        for record in caplog.records
        if record.__dict__.get("event") == "stream_consumer_stalled"
    ] == []


def test_stream_of_a_tree_unchanged() -> None:
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: root_calling_children("call_c"),
            CHILD_INSTRUCTIONS: WEATHER_REPLIES,
        }
    )
    with FakeProvider((), reply_to=script) as fake:
        events = asyncio.run(consume_stream(tree_agent(fake.url)))

    assert {type(event) for event in events} <= {TextDelta, StepEnd, Done}
    assert joined_text(events) == result_of(events).output == STREAMED_TEXT
    assert [asks_to_stream(request) for request in child_requests(fake)] == [
        False,
        False,
    ]


FIRST_STEP_TEXT = "First step. "
HANDOFF_TOOL = "handoff__child"


def texts_around_step_end(events: Sequence[RunEvent]) -> tuple[str, str]:
    [step_end] = [
        index for index, event in enumerate(events) if isinstance(event, StepEnd)
    ]
    return joined_text(events[:step_end]), joined_text(events[step_end:])


@pytest.mark.parametrize(
    "consume", [consume_stream, consume_events], ids=["stream", "stream_events"]
)
def test_agent_tool_reply_ends_its_step(
    consume: Callable[[Agent], Coroutine[object, object, Sequence[RunEvent]]],
) -> None:
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: {
                0: agent_calls("child", "call_c", text=FIRST_STEP_TEXT),
                1: TEXT_FIXTURE,
            },
            CHILD_INSTRUCTIONS: WEATHER_REPLIES,
        }
    )
    with FakeProvider((), reply_to=script) as fake:
        events = asyncio.run(consume(tree_agent(fake.url)))

    assert texts_around_step_end(events) == (
        FIRST_STEP_TEXT,
        result_of(events).output,
    )


def test_child_agent_tool_reply_ends_its_step() -> None:
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: root_calling_children("call_c"),
            CHILD_INSTRUCTIONS: {
                0: agent_calls("grandchild", "call_g", text=FIRST_STEP_TEXT),
                1: TEXT_FIXTURE,
            },
            GRANDCHILD_INSTRUCTIONS: WEATHER_REPLIES,
        }
    )
    with FakeProvider((), reply_to=script) as fake:
        agent = tree_agent(fake.url, grandchild=True)
        events = asyncio.run(consume_tree_events(agent, children=True))

    [child_run_id] = child_run_ids(events)
    assert texts_around_step_end(events_of_run(events, child_run_id)) == (
        FIRST_STEP_TEXT,
        STREAMED_TEXT,
    )


def handoff_agent(base_url: str) -> Agent:
    providers = all_providers(base_url)
    child = Agent("child", "gpt-5.5", CHILD_INSTRUCTIONS, providers=providers)
    return Agent(
        "root",
        "gpt-5.5",
        ROOT_INSTRUCTIONS,
        handoffs=[child],
        providers=providers,
        permissions=Permissions(allow=[Rule(HANDOFF_TOOL)]),
    )


def test_handoff_reply_ends_its_step_before_child_events() -> None:
    script = tree_script(
        {
            ROOT_INSTRUCTIONS: {
                0: agent_calls(
                    HANDOFF_TOOL, "call_h", text=FIRST_STEP_TEXT, arguments="{}"
                )
            },
            CHILD_INSTRUCTIONS: {0: TEXT_FIXTURE},
        }
    )
    with FakeProvider((), reply_to=script) as fake:
        events = asyncio.run(
            consume_tree_events(handoff_agent(fake.url), children=True)
        )

    first_child_event = next(
        index for index, event in enumerate(events) if isinstance(event, ChildEvent)
    )
    assert texts_around_step_end(root_events(events)) == (FIRST_STEP_TEXT, "")
    assert events.index(StepEnd()) < first_child_event
    assert result_of(events).status == "completed"
