import asyncio
import json
import time

import pytest
from agent_harness import journal
from fake_provider import FakeProvider, Reply, openai_text
from opentelemetry.trace import StatusCode
from tracing_harness import captured_logs, recording_tracer

from hawser_agents import Agent, InMemoryStore, ProviderConfig, Providers, TextDelta

RUN_ID = "cancel"
KEY = "sk-cancel-test-key"
CLOSE_BOUND_S = 1.0
CLOSE_WAIT_S = 3.0
POLL_S = 0.01
LONG_STREAM_EVENTS = 200
EVENT_INTERVAL_S = 0.05


def long_text_stream() -> Reply:
    chunk = json.dumps(
        {
            "id": "chatcmpl-cancel",
            "object": "chat.completion.chunk",
            "choices": [
                {"index": 0, "delta": {"content": "word "}, "finish_reason": None}
            ],
        }
    )
    return Reply(
        events=[("message", chunk)] * LONG_STREAM_EVENTS,
        event_interval_s=EVENT_INTERVAL_S,
    )


def agent_at(base_url: str, store: InMemoryStore) -> Agent:
    config = ProviderConfig(base_url=base_url, api_key=KEY)
    return Agent(
        "assistant", "gpt-5.5", store=store, providers=Providers(openai=config)
    )


async def peer_closed_at(fake: FakeProvider) -> float:
    waited_until = time.monotonic() + CLOSE_WAIT_S
    while fake.peer_closed_at is None and time.monotonic() < waited_until:
        await asyncio.sleep(POLL_S)
    assert fake.peer_closed_at is not None
    return fake.peer_closed_at


def resumed_status(store: InMemoryStore) -> str:
    with FakeProvider([openai_text("Resumed.")]) as fake:
        result = asyncio.run(agent_at(fake.url, store).resume(RUN_ID))
    return result.status


def test_cancel_closes_connection_within_1s() -> None:
    store = InMemoryStore()

    async def cancel_mid_stream(fake: FakeProvider) -> float:
        first_delta = asyncio.Event()

        async def consume() -> None:
            async for event in agent_at(fake.url, store).stream("Hi", run_id=RUN_ID):
                if isinstance(event, TextDelta):
                    first_delta.set()

        consumer = asyncio.create_task(consume())
        await first_delta.wait()
        consumer.cancel()
        cancelled_at = time.monotonic()
        with pytest.raises(asyncio.CancelledError):
            await consumer
        return await peer_closed_at(fake) - cancelled_at

    with FakeProvider([long_text_stream()]) as fake:
        close_delay_s = asyncio.run(cancel_mid_stream(fake))

    assert close_delay_s <= CLOSE_BOUND_S
    assert journal(store, RUN_ID)[-1]["type"] == "model_called"
    assert resumed_status(store) == "completed"


def test_cancelled_run_ends_its_span_as_run_cancelled() -> None:
    tracer, exporter = recording_tracer()

    async def cancel_mid_stream(fake: FakeProvider) -> None:
        first_delta = asyncio.Event()
        agent = Agent(
            "assistant",
            "gpt-5.5",
            store=InMemoryStore(),
            providers=Providers(openai=ProviderConfig(base_url=fake.url, api_key=KEY)),
            tracer=tracer,
        )

        async def consume() -> None:
            async for event in agent.stream("Hi", run_id=RUN_ID):
                if isinstance(event, TextDelta):
                    first_delta.set()

        consumer = asyncio.create_task(consume())
        await first_delta.wait()
        consumer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer

    with FakeProvider([long_text_stream()]) as fake, captured_logs() as records:
        asyncio.run(cancel_mid_stream(fake))

    [invoke] = [
        span for span in exporter.get_finished_spans() if span.name.startswith("invoke")
    ]
    assert (invoke.attributes or {})["error.type"] == "RunCancelled"
    assert invoke.status.status_code == StatusCode.ERROR
    [failure] = [r for r in records if r.__dict__.get("event") == "sdk_error"]
    assert failure.__dict__["class"] == "RunCancelled"


def test_break_out_of_stream_is_cancel() -> None:
    store = InMemoryStore()

    async def break_on_first_delta(fake: FakeProvider) -> float:
        async for event in agent_at(fake.url, store).stream("Hi", run_id=RUN_ID):
            if isinstance(event, TextDelta):
                break
        left_at = time.monotonic()
        return await peer_closed_at(fake) - left_at

    with FakeProvider([long_text_stream()]) as fake:
        close_delay_s = asyncio.run(break_on_first_delta(fake))

    assert close_delay_s <= CLOSE_BOUND_S
    assert journal(store, RUN_ID)[-1]["type"] == "model_called"
    assert resumed_status(store) == "completed"
