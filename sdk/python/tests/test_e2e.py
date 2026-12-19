import asyncio
import json
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import pytest
from crash_child import (
    Child,
    StoreLocation,
    await_parked,
    kill,
    open_store,
    spawned_children,
)
from e2e_child import (
    CANARY,
    LOOKUP_TOOL,
    SECRET_NAME,
    TENANT,
    USER_INPUT,
    ChildCommand,
    EventDoc,
    build_agent,
    event_doc,
)
from fake_mcp import FakeMcpHttp, Script, text_tool
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    Reply,
    governance_reply,
)
from opentelemetry.trace import Tracer
from store_harness import JOURNAL_TABLES, in_fresh_postgres_schema, query_postgres
from tracing_harness import captured_logs, log_text, recording_tracer, span_text

from hawser_agents import RunNotFound, RunResult

Spawn = Callable[[ChildCommand], Child]

CHILD_SCRIPT = Path(__file__).with_name("e2e_child.py")
OTHER_TENANT = "b"
ACTOR = "ops-1"
FALLBACK_MODEL = "claude-haiku-4-5"
GEMINI_PATH_PREFIX = "/v1beta/models/gemini-3.5-flash:"
LOOKUP_CALL_ID = "toolu_lookup"
NOTES_CALL_ID = "toolu_notes"
STREAMED_TEXT_PIECES = ("Checking ", "order 7.")
FINAL_OUTPUT = "Order 7 ships on Monday."
PLACEHOLDER = f"[REDACTED:{SECRET_NAME}]"
LOOKUP_ARGS = {"q": "order 7"}
LOOKUP_RESULT = f"order 7 ships with key {CANARY}"
RATE_LIMITED = governance_reply("gemini-error-rate-limit.json", 429)


def anthropic_events(payloads: Sequence[Mapping[str, object]]) -> Reply:
    return Reply(
        events=[(str(payload["type"]), json.dumps(payload)) for payload in payloads]
    )


def tool_use_events(
    index: int, call_id: str, name: str, arguments: Mapping[str, object]
) -> list[dict[str, object]]:
    block = {"type": "tool_use", "id": call_id, "name": name, "input": {}}
    partial = {"type": "input_json_delta", "partial_json": json.dumps(arguments)}
    return [
        {"type": "content_block_start", "index": index, "content_block": block},
        {"type": "content_block_delta", "index": index, "delta": partial},
        {"type": "content_block_stop", "index": index},
    ]


def lookup_and_notes_stream() -> Reply:
    message: dict[str, object] = {
        "id": "msg_lookup",
        "type": "message",
        "role": "assistant",
        "model": FALLBACK_MODEL,
        "content": [],
        "stop_reason": None,
        "stop_sequence": None,
        "usage": {"input_tokens": 40, "output_tokens": 1},
    }
    text_block = {"type": "text", "text": ""}
    return anthropic_events(
        [
            {"type": "message_start", "message": message},
            {"type": "content_block_start", "index": 0, "content_block": text_block},
            *(
                {
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "text_delta", "text": piece},
                }
                for piece in STREAMED_TEXT_PIECES
            ),
            {"type": "content_block_stop", "index": 0},
            *tool_use_events(1, LOOKUP_CALL_ID, f"srv__{LOOKUP_TOOL}", LOOKUP_ARGS),
            *tool_use_events(2, NOTES_CALL_ID, "notes", {"text": "order 7"}),
            {
                "type": "message_delta",
                "delta": {"stop_reason": "tool_use", "stop_sequence": None},
                "usage": {"output_tokens": 30},
            },
            {"type": "message_stop"},
        ]
    )


def anthropic_final_text() -> Reply:
    message = {
        "id": "msg_final",
        "type": "message",
        "role": "assistant",
        "model": FALLBACK_MODEL,
        "content": [{"type": "text", "text": FINAL_OUTPUT}],
        "stop_reason": "end_turn",
        "stop_sequence": None,
        "usage": {"input_tokens": 60, "output_tokens": 8},
    }
    return Reply(body=json.dumps(message))


def order_desk_reply(request: RecordedRequest) -> Reply:
    if request.path.startswith(GEMINI_PATH_PREFIX):
        return RATE_LIMITED
    if b"tool_result" in request.body:
        return anthropic_final_text()
    return lookup_and_notes_stream()


@contextmanager
def order_desk() -> Iterator[tuple[FakeProvider, FakeMcpHttp]]:
    with (
        FakeProvider((), reply_to=order_desk_reply) as provider,
        FakeMcpHttp(
            Script(tools=[text_tool(LOOKUP_TOOL)], texts={LOOKUP_TOOL: LOOKUP_RESULT})
        ) as mcp,
    ):
        yield provider, mcp


@dataclass(frozen=True)
class Reference:
    entries: tuple[str, ...]
    events: list[EventDoc]
    result: RunResult


async def _stream_then_approve(
    dsn: str, run_id: str, provider_url: str, mcp_url: str
) -> Reference:
    async with open_store(StoreLocation("postgres", dsn)) as store:
        agent = build_agent(store, provider_url, mcp_url)
        try:
            events = [
                event_doc(event)
                async for event in agent.stream(
                    USER_INPUT, run_id=run_id, tenant=TENANT
                )
            ]
            result = await agent.approve(
                run_id, LOOKUP_CALL_ID, tenant=TENANT, actor=ACTOR
            )
            journal = await store.load(TENANT, run_id)
        finally:
            await agent.aclose()
    assert journal is not None
    return Reference(journal.entries, events, result)


def uninterrupted(server_dsn: str, run_id: str) -> Reference:
    dsn = asyncio.run(in_fresh_postgres_schema(server_dsn))
    with order_desk() as (provider, mcp):
        return asyncio.run(_stream_then_approve(dsn, run_id, provider.url, mcp.url))


@dataclass(frozen=True)
class Approved:
    other_tenant_error: RunNotFound
    result: RunResult
    entries: tuple[str, ...]


async def _approve_in_new_process(
    dsn: str, run_id: str, provider_url: str, mcp_url: str, tracer: Tracer
) -> Approved:
    async with open_store(StoreLocation("postgres", dsn)) as store:
        agent = build_agent(store, provider_url, mcp_url, tracer)
        try:
            with pytest.raises(RunNotFound) as other_tenant:
                await agent.approve(
                    run_id, LOOKUP_CALL_ID, tenant=OTHER_TENANT, actor=ACTOR
                )
            result = await agent.approve(
                run_id, LOOKUP_CALL_ID, tenant=TENANT, actor=ACTOR
            )
            journal = await store.load(TENANT, run_id)
        finally:
            await agent.aclose()
    assert journal is not None
    return Approved(other_tenant.value, result, journal.entries)


async def stored_rows(dsn: str) -> list[str]:
    return [
        str(row[0])
        for table in JOURNAL_TABLES
        for row in await query_postgres(dsn, f"SELECT t::text FROM {table} t")
    ]


def read_lines(path: Path) -> list[str]:
    return path.read_text(encoding="utf-8").splitlines()


def entries_of_type(entries: Sequence[str], entry_type: str) -> list[dict[str, object]]:
    parsed: list[dict[str, object]] = [json.loads(entry) for entry in entries]
    return [entry for entry in parsed if entry["type"] == entry_type]


def replied_texts(entries: Sequence[str]) -> list[str]:
    parsed = [json.loads(entry) for entry in entries]
    return [
        "".join(
            block["text"]
            for block in reply["response"]["content"]
            if block["type"] == "text"
        )
        for reply in parsed
        if reply["type"] == "model_responded"
    ]


def with_joined_deltas(events: Sequence[EventDoc]) -> list[EventDoc]:
    joined: list[EventDoc] = []
    for event in events:
        if "delta" in event and joined and "delta" in joined[-1]:
            joined[-1] = {"delta": f"{joined[-1]['delta']}{event['delta']}"}
        else:
            joined.append(event)
    return joined


def text_after_last_restart(events: Sequence[EventDoc]) -> str:
    restarts = [index for index, event in enumerate(events) if "restart" in event]
    start = restarts[-1] + 1 if restarts else 0
    return "".join(str(event["delta"]) for event in events[start:] if "delta" in event)


@pytest.fixture
def spawn() -> Iterator[Spawn]:
    with spawned_children(CHILD_SCRIPT) as spawn_child:
        yield spawn_child


def test_e2e_success_8(
    postgres_dsn: str, run_id: str, tmp_path: Path, spawn: Spawn
) -> None:
    reference = uninterrupted(postgres_dsn, run_id)
    dsn = asyncio.run(in_fresh_postgres_schema(postgres_dsn))
    tracer, exporter = recording_tracer()
    events_path, spans_path, logs_path = (
        tmp_path / f"{sink}.jsonl" for sink in ("events", "spans", "logs")
    )

    with order_desk() as (provider, mcp), captured_logs() as records:
        streaming = spawn(
            ChildCommand(
                dsn=dsn,
                provider_url=provider.url,
                mcp_url=mcp.url,
                run_id=run_id,
                events_path=str(events_path),
                spans_path=str(spans_path),
                logs_path=str(logs_path),
            )
        )
        await_parked(streaming)
        kill(streaming)
        approved = asyncio.run(
            _approve_in_new_process(dsn, run_id, provider.url, mcp.url, tracer)
        )
        lookup_calls = [
            record for record in mcp.records if record.get("method") == "tools/call"
        ]
        provider_requests = list(provider.requests)

    events: list[EventDoc] = [json.loads(line) for line in read_lines(events_path)]
    sinks = {
        "store": asyncio.run(stored_rows(dsn)),
        "spans": [
            *read_lines(spans_path),
            *(span_text(span) for span in exporter.get_finished_spans()),
        ],
        "logs": [*read_lines(logs_path), *(log_text(record) for record in records)],
        "output": [str(approved.result.output)],
        "deltas": [json.dumps(event) for event in events],
        "errors": [str(approved.other_tenant_error)],
        "provider_bodies": [request.body.decode() for request in provider_requests],
    }
    gemini_requests = [
        request
        for request in provider_requests
        if request.path.startswith(GEMINI_PATH_PREFIX)
    ]
    [rate_limited] = entries_of_type(approved.entries, "model_failed")
    [denied] = entries_of_type(approved.entries, "tool_denied")
    [returned] = entries_of_type(approved.entries, "tool_returned")
    assert approved.result.status == "completed"
    assert approved.entries == reference.entries
    assert (len(gemini_requests), rate_limited["status"]) == (1, RATE_LIMITED.status)
    assert denied["call_id"] == NOTES_CALL_ID
    assert [call["params"] for call in lookup_calls] == [
        {"name": LOOKUP_TOOL, "arguments": LOOKUP_ARGS}
    ]
    assert returned["output"] == LOOKUP_RESULT.replace(CANARY, PLACEHOLDER)
    assert all(texts for texts in sinks.values())
    assert {
        sink: sum(CANARY in text for text in texts) for sink, texts in sinks.items()
    } == dict.fromkeys(sinks, 0)
    assert [text_after_last_restart(events)] == replied_texts(approved.entries)[:1]
    assert approved.result.output == reference.result.output == FINAL_OUTPUT


def test_e2e_reference_is_deterministic(postgres_dsn: str, run_id: str) -> None:
    first, second = (uninterrupted(postgres_dsn, run_id) for _ in range(2))

    assert first.entries == second.entries
    assert with_joined_deltas(first.events) == with_joined_deltas(second.events)
