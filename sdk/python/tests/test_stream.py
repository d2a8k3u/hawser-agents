import asyncio
import json
import logging
from collections.abc import Mapping, Sequence
from typing import Any

import pytest
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    Reply,
    ReplyScript,
    openai_text,
    sse_fixture,
    sse_twin,
    tool_results_in,
)
from tracing_harness import DETERMINISTIC_CLOCK, recording_tracer

from hawser_agents import (
    Agent,
    Done,
    InMemoryStore,
    ModelSettings,
    ProviderConfig,
    Providers,
    Restart,
    RunResult,
    StartError,
    StepEnd,
    StreamEvent,
    TextDelta,
    tool,
)
from hawser_agents.agent import STREAM_QUEUE_EVENTS
from hawser_agents.stores.contract import DEFAULT_TENANT
from hawser_agents.stream import (
    MAX_SSE_EVENT_BYTES,
    MAX_STREAM_BATCH_EVENTS,
    ReadPause,
    SseEvent,
    SseFramer,
    SseTooLarge,
    StreamBuffer,
    doc_stream_events,
    stream_batches,
)
from hawser_agents.tools import Tool

RUN_ID = "stream"
KEY = "sk-stream-test-key"
LOCAL_MODEL = "local:llama3"
STREAM_MODELS = {
    "openai": "gpt-5.5",
    "anthropic": "claude-haiku-4-5",
    "gemini": "gemini-3.5-flash",
    "local": LOCAL_MODEL,
}
STREAM_PATHS = {
    "openai": "/chat/completions",
    "anthropic": "/v1/messages",
    "gemini": "/v1beta/models/gemini-3.5-flash:streamGenerateContent?alt=sse",
    "local": "/chat/completions",
}
LOCAL_WINDOWS = {
    LOCAL_MODEL: ModelSettings(context_window=8_192, max_output_tokens=1_024)
}


def all_providers(base_url: str) -> Providers:
    keyed = ProviderConfig(base_url=base_url, api_key=KEY)
    return Providers(
        openai=keyed,
        anthropic=keyed,
        gemini=keyed,
        local=ProviderConfig(base_url=base_url),
        clock=DETERMINISTIC_CLOCK,
    )


def streaming_agent(
    model: str,
    store: InMemoryStore,
    base_url: str,
    tools: Sequence[Tool] = (),
    secrets: Mapping[str, str] = {},
) -> Agent:
    return Agent(
        "assistant",
        model,
        tools=tools,
        store=store,
        providers=all_providers(base_url),
        models=LOCAL_WINDOWS,
        secrets=secrets,
    )


async def consume(agent: Agent, run_id: str = RUN_ID) -> list[StreamEvent]:
    return [event async for event in agent.stream("Hello?", run_id=run_id)]


def stored_entries(store: InMemoryStore) -> tuple[str, ...]:
    loaded = asyncio.run(store.load(DEFAULT_TENANT, RUN_ID))
    assert loaded is not None
    return loaded.entries


def joined_text(events: Sequence[StreamEvent]) -> str:
    return "".join(event.text for event in events if isinstance(event, TextDelta))


def result_of(events: Sequence[StreamEvent]) -> RunResult:
    done = events[-1]
    assert isinstance(done, Done)
    return done.result


def entries_of_type(store: InMemoryStore, entry_type: str) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = [
        json.loads(entry) for entry in stored_entries(store)
    ]
    return [entry for entry in entries if entry["type"] == entry_type]


def openai_chunk(delta: Mapping[str, object], finish_reason: str | None) -> str:
    return json.dumps(
        {
            "id": "chatcmpl-test",
            "object": "chat.completion.chunk",
            "choices": [
                {"index": 0, "delta": dict(delta), "finish_reason": finish_reason}
            ],
        }
    )


def openai_text_stream(*pieces: str, usage: bool = True) -> list[tuple[str, str]]:
    events = [("message", openai_chunk({"content": piece}, None)) for piece in pieces]
    events.append(("message", openai_chunk({}, "stop")))
    if usage:
        usage_chunk = {
            "id": "chatcmpl-test",
            "object": "chat.completion.chunk",
            "choices": [],
            "usage": {"prompt_tokens": 12, "completion_tokens": 7},
        }
        events.append(("message", json.dumps(usage_chunk)))
    events.append(("message", "[DONE]"))
    return events


def stream_reply(
    events: list[tuple[str, str]], *, cut_after_events: int | None = None
) -> Reply:
    return Reply(
        events=events, event_interval_s=0.01, cut_after_events=cut_after_events
    )


@pytest.mark.parametrize("provider", STREAM_MODELS.keys())
def test_stream_journal_equals_run(provider: str) -> None:
    model = STREAM_MODELS[provider]
    fixture = f"{provider}-stream-text"
    streamed_store, run_store = InMemoryStore(), InMemoryStore()

    with FakeProvider([sse_fixture(fixture, event_interval_s=0.01)]) as fake:
        events = asyncio.run(consume(streaming_agent(model, streamed_store, fake.url)))
    with FakeProvider([sse_twin(fixture)]) as twin_fake:
        result = asyncio.run(
            streaming_agent(model, run_store, twin_fake.url).run(
                "Hello?", run_id=RUN_ID
            )
        )

    [streamed_request] = fake.requests
    assert streamed_request.path == STREAM_PATHS[provider]
    if provider != "gemini":
        assert json.loads(streamed_request.body)["stream"] is True
    assert stored_entries(streamed_store) == stored_entries(run_store)
    assert events[-1] == Done(result)
    assert result.status == "completed"
    assert joined_text(events) == result.output


def framed(*chunks: bytes) -> list[SseEvent]:
    framer = SseFramer()
    return [event for chunk in chunks for event in framer.feed(chunk)]


@pytest.mark.parametrize(
    ("chunks", "events"),
    [
        ((b"data: a\n\n",), [SseEvent("message", "a")]),
        ((b"event: x\ndata: 1\n", b"data: 2\n\n"), [SseEvent("x", "1\n2")]),
        ((b"data: a\r", b"\ndata: b\r\n\r\n"), [SseEvent("message", "a\nb")]),
        ((b"data: a\rdata: b\r\r",), [SseEvent("message", "a\nb")]),
        ((b": ping\n\ndata:x\n\n",), [SseEvent("message", "x")]),
        ((b"data: \xc3", b"\xa9\n\n"), [SseEvent("message", "é")]),
        ((b"event: ping\n\n", b"data:\n\n"), [SseEvent("message", "")]),
        ((b"data: cut",), []),
    ],
    ids=[
        "lf",
        "split_event",
        "crlf_split",
        "cr",
        "comment_no_space",
        "utf8_split",
        "no_data",
        "eof_mid_event",
    ],
)
def test_sse_framer_frames_events(
    chunks: tuple[bytes, ...], events: list[SseEvent]
) -> None:
    assert framed(*chunks) == events


def test_sse_framer_rejects_event_over_cap() -> None:
    framer = SseFramer()
    framer.feed(b"data: " + b"x" * (MAX_SSE_EVENT_BYTES - 6) + b"\n")

    with pytest.raises(SseTooLarge):
        framer.feed(b"data: x\n")


def test_sse_framer_rejects_line_over_cap_before_its_end() -> None:
    with pytest.raises(SseTooLarge):
        SseFramer().feed(b"x" * (MAX_SSE_EVENT_BYTES + 1))


def test_stream_batches_bound_count_and_bytes() -> None:
    small = [SseEvent("message", "a")] * (MAX_STREAM_BATCH_EVENTS + 1)
    large = [SseEvent("message", "x" * (MAX_SSE_EVENT_BYTES // 2 + 1))] * 2

    assert [len(batch) for batch in stream_batches(small)] == [
        MAX_STREAM_BATCH_EVENTS,
        1,
    ]
    assert [len(batch) for batch in stream_batches(large)] == [1, 1]


@pytest.mark.parametrize(
    ("events", "stream_events"),
    [
        (
            [
                {"type": "model_failed", "seq": 3},
                {"type": "model_called", "seq": 4, "attempt": 0},
            ],
            [Restart("fallback")],
        ),
        (
            [
                {"type": "model_responded", "seq": 3},
                {"type": "run_completed", "seq": 4},
            ],
            [],
        ),
        (
            [
                {"type": "model_responded", "seq": 3},
                {"type": "model_called", "seq": 4, "attempt": 0},
            ],
            [StepEnd()],
        ),
        (
            [
                {"type": "model_responded", "seq": 3},
                {"type": "child_started", "seq": 4},
                {"type": "child_started", "seq": 5},
            ],
            [StepEnd()],
        ),
    ],
    ids=["fallback", "final_reply", "rejected_tool_calls", "agent_tool_or_handoff"],
)
def test_doc_stream_events(
    events: list[dict[str, object]], stream_events: list[StreamEvent]
) -> None:
    assert doc_stream_events(None, events) == stream_events


def test_stream_raises_start_error_to_consumer() -> None:
    store = InMemoryStore()
    agent = Agent(
        "assistant",
        LOCAL_MODEL,
        store=store,
        providers=Providers(local=ProviderConfig()),
        models=LOCAL_WINDOWS,
    )

    async def consume_within_bound() -> list[StreamEvent]:
        async with asyncio.timeout(5):
            return await consume(agent)

    with pytest.raises(StartError, match="^providers.local.base_url: "):
        asyncio.run(consume_within_bound())
    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None


def test_streamed_model_span_marked() -> None:
    tracer, exporter = recording_tracer()
    with FakeProvider(
        [stream_reply(openai_text_stream("Hi.")), openai_text("Hi.")]
    ) as fake:
        agent = Agent(
            "assistant",
            "gpt-5.5",
            providers=all_providers(fake.url),
            tracer=tracer,
        )

        async def stream_then_run() -> None:
            await consume(agent, run_id="streamed")
            await agent.run("Hello?", run_id="not-streamed")

        asyncio.run(stream_then_run())

    chat_spans = [
        span for span in exporter.get_finished_spans() if span.name == "chat gpt-5.5"
    ]
    assert [
        (span.attributes or {}).get("hawser_agents.stream") for span in chat_spans
    ] == [True, None]


BACKPRESSURE_EVENTS = 900
BACKPRESSURE_PIECE = "x" * 16_384
STALL_S = 0.3


async def stall_after_first_delta(
    agent: Agent, fake: FakeProvider
) -> tuple[int, int, list[StreamEvent]]:
    stream = agent.stream("Hello?", run_id=RUN_ID)
    first = await anext(stream)
    await asyncio.sleep(STALL_S)
    sent_during_stall = fake.events_sent
    await asyncio.sleep(STALL_S)
    sent_after_stall = fake.events_sent
    rest = [event async for event in stream]
    return sent_during_stall, sent_after_stall, [first, *rest]


def test_stream_backpressure() -> None:
    pieces = [BACKPRESSURE_PIECE] * BACKPRESSURE_EVENTS
    sse_events = openai_text_stream(*pieces)
    with FakeProvider([Reply(events=sse_events)]) as fake:
        agent = streaming_agent("gpt-5.5", InMemoryStore(), fake.url)
        during, after, events = asyncio.run(stall_after_first_delta(agent, fake))
        total_sent = fake.events_sent

    assert during == after < BACKPRESSURE_EVENTS
    assert total_sent == len(sse_events)
    assert joined_text(events) == "".join(pieces) == result_of(events).output


STALLED_TIMEOUT_S = 0.3
STALLED_PIECES = [f"{index};" for index in range(200)]
OTHER_RUN_ID = "other"
SCENARIO_LIMIT_S = 10


def stall_script(streamed: Reply) -> ReplyScript:
    def reply_to(request: RecordedRequest) -> Reply:
        if json.loads(request.body).get("stream"):
            return streamed
        return openai_text("Other reply.")

    return reply_to


def single_slot_agent(store: InMemoryStore, base_url: str) -> Agent:
    return Agent(
        "assistant",
        "gpt-5.5",
        store=store,
        providers=Providers(
            openai=ProviderConfig(
                base_url=base_url, api_key=KEY, timeout_s=STALLED_TIMEOUT_S
            ),
            max_in_flight=1,
            clock=DETERMINISTIC_CLOCK,
        ),
    )


async def stall_through_other_run(
    agent: Agent,
) -> tuple[list[StreamEvent], float, RunResult]:
    loop = asyncio.get_running_loop()
    stream = agent.stream("Hello?", run_id=RUN_ID)
    first = await anext(stream)
    started = loop.time()
    other = await agent.run("Hi", run_id=OTHER_RUN_ID)
    other_waited_s = loop.time() - started
    rest = [event async for event in stream]
    return [first, *rest], other_waited_s, other


def stalled_consumer_records(
    caplog: pytest.LogCaptureFixture,
) -> list[tuple[str, str, str]]:
    return [
        (record.__dict__["run_id"], record.__dict__["tenant"], record.__dict__["model"])
        for record in caplog.records
        if record.__dict__.get("event") == "stream_consumer_stalled"
    ]


def test_stalled_consumer_frees_provider_slot_without_losing_events(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sse_events = openai_text_stream(*STALLED_PIECES)
    stalled_store, drained_store = InMemoryStore(), InMemoryStore()
    caplog.set_level(logging.WARNING, logger="hawser_agents")

    with FakeProvider([], reply_to=stall_script(Reply(events=sse_events))) as fake:
        events, other_waited_s, other = asyncio.run(
            asyncio.wait_for(
                stall_through_other_run(single_slot_agent(stalled_store, fake.url)),
                SCENARIO_LIMIT_S,
            )
        )
        stalled_records = stalled_consumer_records(caplog)
        sent = fake.events_sent
    with FakeProvider([Reply(events=sse_events)]) as drained_fake:
        asyncio.run(consume(single_slot_agent(drained_store, drained_fake.url)))

    deltas = [event for event in events if isinstance(event, TextDelta)]
    assert other_waited_s < 2 * STALLED_TIMEOUT_S
    assert other.status == "completed"
    assert sent == len(sse_events)
    assert stalled_records == [(RUN_ID, DEFAULT_TENANT, "gpt-5.5")]
    assert len(deltas) <= STREAM_QUEUE_EVENTS + 1
    assert joined_text(events) == "".join(STALLED_PIECES) == result_of(events).output
    assert result_of(events).status == "completed"
    assert entries_of_type(stalled_store, "model_failed") == []
    assert stored_entries(stalled_store) == stored_entries(drained_store)


def test_stream_overflow_joins_only_adjacent_deltas() -> None:
    async def overflow_then_drain() -> list[StreamEvent | None]:
        buffer = StreamBuffer(1)
        await buffer.put(TextDelta("before "))
        buffer.overflow(StepEnd())
        buffer.overflow(TextDelta("a"))
        buffer.overflow(TextDelta("b"))
        buffer.close()
        return [await buffer.get() for _ in range(4)]

    assert asyncio.run(overflow_then_drain()) == [
        TextDelta("before "),
        StepEnd(),
        TextDelta("ab"),
        None,
    ]


def test_step_boundary_put_waits_until_every_earlier_event_is_taken() -> None:
    async def boundary_behind_one_unread_delta() -> tuple[bool, StreamEvent | None]:
        buffer = StreamBuffer(STREAM_QUEUE_EVENTS)
        buffer.put_now(TextDelta("unread"))
        boundary = asyncio.create_task(buffer.put(StepEnd()))
        await asyncio.sleep(0)
        queued_before_read = boundary.done()
        await buffer.get()
        await boundary
        return queued_before_read, await buffer.get()

    assert asyncio.run(boundary_behind_one_unread_delta()) == (False, StepEnd())


READ_LEFT_S = 0.1
PAUSE_BOUND_S = 1.0
PAUSE_S = 0.3
WITHIN_READ_LEFT_S = 0.05
DEADLINE_TOLERANCE_S = 0.02


def test_read_pause_keeps_provider_time_left() -> None:
    async def pause_then_spend_provider_time() -> list[str]:
        reached: list[str] = []
        loop = asyncio.get_running_loop()
        with pytest.raises(TimeoutError):
            async with asyncio.timeout_at(loop.time() + READ_LEFT_S) as scope:
                async with ReadPause(scope).holding(PAUSE_BOUND_S):
                    await asyncio.sleep(PAUSE_S)
                await asyncio.sleep(WITHIN_READ_LEFT_S)
                reached.append("within provider time")
                await asyncio.sleep(READ_LEFT_S)
                reached.append("past provider time")
        return reached

    assert asyncio.run(pause_then_spend_provider_time()) == ["within provider time"]


def test_read_pause_restores_deadline_when_pause_raises() -> None:
    async def raise_inside_pause() -> float:
        loop = asyncio.get_running_loop()
        async with asyncio.timeout_at(loop.time() + READ_LEFT_S) as scope:
            with pytest.raises(ValueError, match="^inside the pause$"):
                async with ReadPause(scope).holding(PAUSE_BOUND_S):
                    await asyncio.sleep(PAUSE_S)
                    raise ValueError("inside the pause")
            restored_at = scope.when()
            assert restored_at is not None
            return restored_at - loop.time()

    assert asyncio.run(raise_inside_pause()) == pytest.approx(
        READ_LEFT_S, abs=DEADLINE_TOLERANCE_S
    )


def test_read_pause_entered_past_the_deadline_times_the_read_out() -> None:
    async def pause_after_provider_time_ran_out() -> None:
        loop = asyncio.get_running_loop()
        async with asyncio.timeout_at(loop.time()) as scope:
            async with ReadPause(scope).holding(WITHIN_READ_LEFT_S):
                await asyncio.sleep(PAUSE_BOUND_S)

    with pytest.raises(TimeoutError):
        asyncio.run(pause_after_provider_time_ran_out())


PACER_BUDGET_S = 0.3
CONSUMER_STALL_S = 0.2


def test_pacer_with_room_spends_no_budget() -> None:
    spent: list[bool] = []

    async def emit_into_room() -> list[StreamEvent | None]:
        buffer = StreamBuffer(2)
        pacer = buffer.pacer(budget_s=0.0, on_spent=lambda: spent.append(True))
        async with asyncio.timeout(READ_LEFT_S) as scope:
            pause = ReadPause(scope)
            await pacer.emit(TextDelta("a"), pause)
            await pacer.emit(TextDelta("b"), pause)
        buffer.close()
        return [await buffer.get() for _ in range(3)]

    assert asyncio.run(emit_into_room()) == [TextDelta("a"), TextDelta("b"), None]
    assert spent == []


def test_pacer_pause_holds_provider_deadline() -> None:
    spent: list[bool] = []

    async def emit_into_full_buffer() -> tuple[bool, float, list[StreamEvent | None]]:
        buffer = StreamBuffer(1)
        buffer.put_now(TextDelta("unread"))
        pacer = buffer.pacer(
            budget_s=PACER_BUDGET_S, on_spent=lambda: spent.append(True)
        )

        async def take_late() -> StreamEvent | None:
            await asyncio.sleep(CONSUMER_STALL_S)
            return await buffer.get()

        taker = asyncio.create_task(take_late())
        loop = asyncio.get_running_loop()
        async with asyncio.timeout_at(loop.time() + WITHIN_READ_LEFT_S) as scope:
            await pacer.emit(TextDelta("paced"), ReadPause(scope))
            consumer_took_first = taker.done()
            deadline_at = scope.when()
            assert deadline_at is not None
            provider_left_s = deadline_at - loop.time()
        taken = await taker
        buffer.close()
        events = [taken, await buffer.get(), await buffer.get()]
        return consumer_took_first, provider_left_s, events

    consumer_took_first, provider_left_s, events = asyncio.run(emit_into_full_buffer())

    assert consumer_took_first
    assert events == [TextDelta("unread"), TextDelta("paced"), None]
    assert provider_left_s == pytest.approx(
        WITHIN_READ_LEFT_S, abs=DEADLINE_TOLERANCE_S
    )
    assert spent == []


PACED_STEPS = 6
PACED_TIMEOUT_S = 0.15
PACED_STALL_S = 0.25
PACED_READ_S = 0.002
PACED_PIECES = [f"{index};" for index in range(100)]


PACED_CALLS = {
    "known_tool": ("get_weather", '{"city":"Oslo"}'),
    "unknown_tool": ("no_such_tool", '{"city":"Oslo"}'),
    "arguments_not_an_object": ("get_weather", "[1]"),
}


def paced_tool_step(
    step: int,
    tool_name: str,
    arguments: str,
    pieces: Sequence[str] = PACED_PIECES,
    event_interval_s: float = 0,
) -> Reply:
    call = {
        "tool_calls": [
            {
                "index": 0,
                "id": f"call_{step}",
                "type": "function",
                "function": {"name": tool_name, "arguments": arguments},
            }
        ]
    }
    text = [("message", openai_chunk({"content": piece}, None)) for piece in pieces]
    return Reply(
        events=[
            *text,
            ("message", openai_chunk(call, None)),
            ("message", openai_chunk({}, "tool_calls")),
            ("message", "[DONE]"),
        ],
        event_interval_s=event_interval_s,
    )


def paced_steps(tool_name: str, arguments: str) -> ReplyScript:
    def reply_to(request: RecordedRequest) -> Reply:
        step = tool_results_in(request)
        if step < PACED_STEPS:
            return paced_tool_step(step, tool_name, arguments)
        return Reply(events=openai_text_stream("Done."))

    return reply_to


def paced_agent(url: str, timeout_s: float) -> Agent:
    @tool
    def get_weather(city: str) -> str:
        return f"sunny in {city}"

    return Agent(
        "assistant",
        "gpt-5.5",
        tools=[get_weather],
        store=InMemoryStore(),
        providers=Providers(
            openai=ProviderConfig(base_url=url, api_key=KEY, timeout_s=timeout_s),
            clock=DETERMINISTIC_CLOCK,
        ),
    )


def last_step_end(events: Sequence[StreamEvent]) -> int:
    return max(
        index for index, event in enumerate(events) if isinstance(event, StepEnd)
    )


async def read_paced(
    agent: Agent, fake: FakeProvider
) -> tuple[list[StreamEvent], list[int]]:
    events: list[StreamEvent] = []
    requests_at_reply_end: list[int] = []
    requests_at_last_text = 0
    stalled_steps: set[int] = set()
    async for event in agent.stream("Hello?", run_id=RUN_ID):
        events.append(event)
        step = sum(isinstance(seen, StepEnd) for seen in events)
        if isinstance(event, TextDelta):
            requests_at_last_text = len(fake.requests)
        if isinstance(event, StepEnd):
            requests_at_reply_end.append(requests_at_last_text)
        if step not in stalled_steps and step < PACED_STEPS:
            stalled_steps.add(step)
            await asyncio.sleep(PACED_STALL_S)
        else:
            await asyncio.sleep(PACED_READ_S)
    return events, requests_at_reply_end


@pytest.mark.parametrize(
    ("tool_name", "arguments"), PACED_CALLS.values(), ids=PACED_CALLS.keys()
)
def test_stalled_reader_reads_overflowed_reply_before_next_step_is_requested(
    tool_name: str, arguments: str
) -> None:
    with FakeProvider([], reply_to=paced_steps(tool_name, arguments)) as fake:
        events, requests_at_reply_end = asyncio.run(
            asyncio.wait_for(
                read_paced(paced_agent(fake.url, PACED_TIMEOUT_S), fake),
                SCENARIO_LIMIT_S,
            )
        )

    assert requests_at_reply_end == list(range(1, PACED_STEPS + 1))
    assert joined_text(events) == "".join(PACED_PIECES) * PACED_STEPS + "Done."
    assert joined_text(events[last_step_end(events) :]) == result_of(events).output
    assert result_of(events).status == "completed"


BOUNDARY_STEPS = 3
BOUNDARY_TIMEOUT_S = 10
BOUNDARY_READ_S = 0.002
BOUNDARY_STEP_READ_S = 0.03
BOUNDARY_EVENT_INTERVAL_S = 0.001
MAX_REPLIES_REQUESTED_AHEAD = 1
LAST_PIECE_MARK = ":last>"
BOUNDARY_REPLY_PIECES = {
    "reply_under_queue": 1,
    "reply_over_queue": STREAM_QUEUE_EVENTS + 6,
}


def marked_pieces(step: int, count: int) -> list[str]:
    return [f"<{step}>"] * (count - 1) + [f"<{step}{LAST_PIECE_MARK}"]


def boundary_steps(tool_name: str, arguments: str, pieces: int) -> ReplyScript:
    def reply_to(request: RecordedRequest) -> Reply:
        step = tool_results_in(request)
        if step < BOUNDARY_STEPS:
            return paced_tool_step(
                step,
                tool_name,
                arguments,
                marked_pieces(step, pieces),
                BOUNDARY_EVENT_INTERVAL_S,
            )
        return Reply(events=openai_text_stream("Done."))

    return reply_to


async def read_steadily(
    agent: Agent, fake: FakeProvider
) -> tuple[list[StreamEvent], list[int]]:
    events: list[StreamEvent] = []
    replies_requested_ahead: list[int] = []
    replies_read = 0
    async for event in agent.stream("Hello?", run_id=RUN_ID):
        events.append(event)
        replies_requested_ahead.append(len(fake.requests) - replies_read)
        if isinstance(event, TextDelta):
            replies_read += event.text.count(LAST_PIECE_MARK)
        await asyncio.sleep(
            BOUNDARY_STEP_READ_S if isinstance(event, StepEnd) else BOUNDARY_READ_S
        )
    return events, replies_requested_ahead


def text_per_tool_step(events: Sequence[StreamEvent]) -> list[str]:
    texts = [""]
    for event in events[: last_step_end(events)]:
        if isinstance(event, StepEnd):
            texts.append("")
        elif isinstance(event, TextDelta):
            texts[-1] += event.text
    return texts


@pytest.mark.parametrize(
    "pieces", BOUNDARY_REPLY_PIECES.values(), ids=BOUNDARY_REPLY_PIECES.keys()
)
@pytest.mark.parametrize(
    ("tool_name", "arguments"), PACED_CALLS.values(), ids=PACED_CALLS.keys()
)
def test_steady_reader_is_never_more_than_one_reply_behind_the_run(
    tool_name: str, arguments: str, pieces: int
) -> None:
    with FakeProvider(
        [], reply_to=boundary_steps(tool_name, arguments, pieces)
    ) as fake:
        events, replies_requested_ahead = asyncio.run(
            asyncio.wait_for(
                read_steadily(paced_agent(fake.url, BOUNDARY_TIMEOUT_S), fake),
                SCENARIO_LIMIT_S,
            )
        )

    assert max(replies_requested_ahead) == MAX_REPLIES_REQUESTED_AHEAD
    assert text_per_tool_step(events) == [
        "".join(marked_pieces(step, pieces)) for step in range(BOUNDARY_STEPS)
    ]
    assert sum(isinstance(event, StepEnd) for event in events) == BOUNDARY_STEPS
    assert joined_text(events[last_step_end(events) :]) == result_of(events).output
    assert result_of(events).status == "completed"


def test_stream_drop_restart() -> None:
    store = InMemoryStore()
    dropped = openai_text_stream("Lost-", "partial-", "attempt-", "unsent")
    with FakeProvider(
        [
            stream_reply(dropped, cut_after_events=3),
            stream_reply(openai_text_stream("Hello ", "again.")),
        ]
    ) as fake:
        events = asyncio.run(consume(streaming_agent("gpt-5.5", store, fake.url)))

    restart_at = events.index(Restart("retry"))
    assert [event for event in events if isinstance(event, Restart)] == [
        Restart("retry")
    ]
    assert joined_text(events[:restart_at]) == "Lost-partial-attempt-"
    assert joined_text(events[restart_at:]) == "Hello again."
    assert result_of(events).output == "Hello again."
    assert "partial" not in "".join(stored_entries(store))
    assert [entry["class"] for entry in entries_of_type(store, "model_failed")] == [
        "connection"
    ]


def test_stream_tool_calls_and_no_usage() -> None:
    store = InMemoryStore()

    @tool
    def get_weather(city: str) -> str:
        return f"sunny in {city}"

    with FakeProvider(
        [
            sse_fixture("openai-stream-tool-calls", event_interval_s=0.01),
            stream_reply(openai_text_stream("Sunny ", "in both.", usage=False)),
        ]
    ) as fake:
        events = asyncio.run(
            consume(streaming_agent("gpt-5.5", store, fake.url, tools=[get_weather]))
        )

    assert [type(event) for event in events if not isinstance(event, TextDelta)] == [
        StepEnd,
        Done,
    ]
    assert joined_text(events) == "Sunny in both." == result_of(events).output
    responded = entries_of_type(store, "model_responded")
    assert [
        entry["response"]["usage"].get("estimated", False) for entry in responded
    ] == [False, True]
    assert len(entries_of_type(store, "tool_returned")) == 2


def test_stream_canary_split_redacted() -> None:
    canary = "canary-secret-4b9e7d"
    reply = stream_reply(openai_text_stream("Key is canary-sec", "ret-4b9e7d, done."))
    with FakeProvider([reply]) as fake:
        events = asyncio.run(
            consume(
                streaming_agent(
                    "gpt-5.5", InMemoryStore(), fake.url, secrets={"canary": canary}
                )
            )
        )

    deltas = [event.text for event in events if isinstance(event, TextDelta)]
    assert len(deltas) >= 2
    assert not any(canary[:-1] in delta for delta in deltas)
    assert "".join(deltas) == "Key is [REDACTED:canary], done."
    assert "".join(deltas) == result_of(events).output
