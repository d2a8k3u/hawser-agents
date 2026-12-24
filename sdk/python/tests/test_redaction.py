import asyncio
import base64
import json
import logging
import uuid
from collections.abc import Awaitable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pytest
from agent_harness import fake_providers, journal, of_type, request_messages
from fake_provider import (
    BAD_REQUEST_STATUS,
    FakeProvider,
    Reply,
    openai_text,
    openai_tool_calls,
    reply_by_tool_results,
)
from opentelemetry.sdk.trace import ReadableSpan
from store_harness import DurableBackend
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
    HawserAgentsError,
    InMemoryStore,
    ProviderConfig,
    Providers,
    RunConflict,
    RunResult,
    StartError,
    tool,
)
from hawser_agents.stores import Journal, Parent, Store
from hawser_agents.stores.contract import DEFAULT_TENANT

MODEL = "gpt-5.5"
RESPONSES_MODEL = "gpt-6.2-sol"
REASONING_CIPHER = "enc-cipher-7f2a"
ENCRYPTED_VALUE = '"[encrypted]"'
SECRET_NAME = "canary"
SECRET = 'cnry"qx7z\\kwvt'
SECRET_FRAGMENTS = ("cnry", "qx7z", "kwvt")
PLACEHOLDER = f"[REDACTED:{SECRET_NAME}]"
SHORT_SECRET = "7-bytes"
MARKED_VALUE = "000-12-3456"
RESUMES = 3
SLOW_SIBLING_S = 30
ESCAPED_MARKER = "ESCAPED_MARKER"
LONG_SECRET_BYTES = 1229
SECRET_EDGE_CHARS = 64
LONG_SECRET = (
    "eyJhbGciOiJIUzI1NiJ9." + base64.urlsafe_b64encode(bytes(range(256)) * 4).decode()
)[:LONG_SECRET_BYTES]
ONE_LOOKUP_TASK = reply_by_tool_results(
    {
        0: openai_tool_calls(("call_orders", "lookup_orders", {"customer": "c-1"})),
        1: openai_text("Two orders."),
    }
)
VALID_ENV_KEY = "sk-env-key-for-resume"
OPENAI_KEY_VARIABLE = "OPENAI_API_KEY"
UNUSED_KEY_VARIABLE = "ANTHROPIC_API_KEY"
SECRET_VALUE_RULE = "must be a string of 8 to 8192 bytes"


async def raised_by(
    call: Awaitable[object], expected: type[HawserAgentsError]
) -> HawserAgentsError:
    with pytest.raises(expected) as caught:
        await call
    return caught.value


@pytest.mark.parametrize(
    ("secrets", "env_key", "resumed", "problem"),
    [
        ({"k": SHORT_SECRET}, None, False, f"secrets.k: {SECRET_VALUE_RULE}"),
        (
            {},
            SHORT_SECRET,
            False,
            f"providers.openai.api_key: {SECRET_VALUE_RULE}",
        ),
        (
            {},
            SHORT_SECRET,
            True,
            f"providers.openai.api_key: {SECRET_VALUE_RULE}",
        ),
    ],
    ids=["user_secret_on_start", "env_key_on_start", "env_key_on_resume"],
)
def test_session_errors_name_source(
    secrets: dict[str, str],
    env_key: str | None,
    resumed: bool,
    problem: str,
    run_id: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(UNUSED_KEY_VARIABLE, raising=False)
    store = InMemoryStore()

    async def exercise(fake: FakeProvider) -> tuple[StartError, Journal | None]:
        providers = (
            fake_providers(fake)
            if env_key is None
            else Providers(openai=ProviderConfig(base_url=fake.url))
        )
        agent = Agent(
            "assistant", MODEL, store=store, providers=providers, secrets=secrets
        )
        if resumed:
            monkeypatch.setenv(OPENAI_KEY_VARIABLE, VALID_ENV_KEY)
            assert (await agent.run("Hi", run_id=run_id)).status == "completed"
        if env_key is not None:
            monkeypatch.setenv(OPENAI_KEY_VARIABLE, env_key)
        stored_before = await store.load(DEFAULT_TENANT, run_id)
        with pytest.raises(StartError) as raised:
            if resumed:
                await agent.resume(run_id)
            else:
                await agent.run("Hi", run_id=run_id)
        assert await store.load(DEFAULT_TENANT, run_id) == stored_before
        return raised.value, stored_before

    with FakeProvider([openai_text("Hello.")]) as fake:
        error, stored_before = asyncio.run(exercise(fake))

    assert str(error) == problem
    assert SHORT_SECRET not in repr(error.args)
    assert (stored_before is not None) == resumed


def test_marked_fields_redacted(run_id: str) -> None:
    @tool(redact=("/ssn", "/cards/*/number"))
    def lookup_customer(customer: str) -> dict[str, object]:
        return {
            "ssn": MARKED_VALUE,
            "cards": [{"number": MARKED_VALUE, "brand": "visa"}],
        }

    store = InMemoryStore()
    with FakeProvider(
        [
            openai_tool_calls(("call_lookup", "lookup_customer", {"customer": "c-1"})),
            openai_text("Found."),
        ]
    ) as fake:
        agent = Agent(
            "assistant",
            MODEL,
            tools=[lookup_customer],
            store=store,
            providers=fake_providers(fake),
        )
        result = asyncio.run(agent.run("Look up c-1", run_id=run_id))

    redacted = {
        "ssn": "[REDACTED:/ssn]",
        "cards": [{"number": "[REDACTED:/cards/*/number]", "brand": "visa"}],
    }
    [returned] = of_type(journal(store, run_id), "tool_returned")
    [tool_message] = [
        message for message in request_messages(fake, 1) if message["role"] == "tool"
    ]
    assert result.status == "completed"
    assert returned["output"] == redacted
    assert json.loads(str(tool_message["content"])) == redacted
    assert MARKED_VALUE not in fake.requests[1].body.decode()


def test_redact_rejects_a_bare_pointer_string() -> None:
    with pytest.raises(TypeError, match="redact must be a sequence of JSON Pointers"):
        tool(redact="/ssn")


def test_mark_failure_stops_run(run_id: str) -> None:
    dispatched: list[str] = []

    @tool(redact=("/ssn",))
    def lookup_customer(customer: str) -> str:
        dispatched.append(customer)
        return f"ssn {MARKED_VALUE}"

    store = InMemoryStore(tenant_run_cap=1)
    with (
        FakeProvider(
            [
                openai_tool_calls(
                    ("call_lookup", "lookup_customer", {"customer": "c-1"})
                ),
                openai_text("Next run done."),
            ]
        ) as fake,
        captured_logs() as records,
    ):
        agent = Agent(
            "assistant",
            MODEL,
            tools=[lookup_customer],
            store=store,
            providers=fake_providers(fake),
        )

        async def exercise() -> tuple[list[RunResult], RunResult]:
            stopped = [await agent.run("Look up c-1", run_id=run_id)]
            for _ in range(RESUMES):
                stopped.append(await agent.resume(run_id))
            return stopped, await agent.run("Next")

        stopped, next_run = asyncio.run(exercise())

    entries = journal(store, run_id)
    failure_logs = [
        (record.levelno, record.__dict__.get("tool"), record.__dict__.get("pointer"))
        for record in records
        if record_event(record) == "redaction_failed"
    ]
    assert [(result.status, result.reason) for result in stopped] == [
        ("stopped", "redaction_failed")
    ] * (RESUMES + 1)
    assert [(entry["type"], "output" in entry) for entry in entries[-2:]] == [
        ("redaction_failed", False),
        ("run_stopped", False),
    ]
    assert entries[-2]["pointer"] == "/ssn"
    assert MARKED_VALUE not in json.dumps(entries)
    assert dispatched == ["c-1"]
    assert next_run.status == "completed"
    assert failure_logs == [(logging.WARNING, "lookup_customer", "/ssn")]
    assert all(MARKED_VALUE not in log_text(record) for record in records)


def test_mark_failure_parallel_sibling(run_id: str) -> None:
    started: list[str] = []
    cancelled: list[str] = []

    @tool(redact=("/ssn",))
    def lookup_customer(customer: str) -> str:
        return f"ssn {MARKED_VALUE}"

    @tool
    async def lookup_orders(customer: str) -> str:
        started.append(customer)
        try:
            await asyncio.sleep(SLOW_SIBLING_S)
        except asyncio.CancelledError:
            cancelled.append(customer)
            raise
        return "no orders"

    with FakeProvider(
        [
            openai_tool_calls(
                ("call_customer", "lookup_customer", {"customer": "c-1"}),
                ("call_orders", "lookup_orders", {"customer": "c-1"}),
            )
        ]
    ) as fake:
        agent = Agent(
            "assistant",
            MODEL,
            tools=[lookup_customer, lookup_orders],
            providers=fake_providers(fake),
        )

        async def exercise() -> tuple[RunResult, RunResult]:
            stopped = await agent.run("Look up c-1", run_id=run_id)
            return stopped, await agent.resume(run_id)

        stopped, resumed = asyncio.run(exercise())

    assert [(result.status, result.reason) for result in (stopped, resumed)] == [
        ("stopped", "redaction_failed")
    ] * 2
    assert started == ["c-1"]
    assert cancelled == ["c-1"]


def leaks(text: str) -> bool:
    return any(fragment in text for fragment in SECRET_FRAGMENTS)


def test_capture_content_redacted(run_id: str) -> None:
    tracer, exporter = recording_tracer()

    @tool
    def lookup_orders(customer: str) -> str:
        return f"orders of {SECRET}"

    with FakeProvider(
        [
            openai_tool_calls(("call_orders", "lookup_orders", {"customer": SECRET})),
            openai_text(f"Done {SECRET}"),
        ]
    ) as fake:
        agent = Agent(
            "assistant",
            MODEL,
            instructions=f"Be brief {SECRET}",
            tools=[replace(lookup_orders, description=f"Orders {SECRET}")],
            providers=fake_providers(fake),
            tracer=tracer,
            capture_content=True,
            secrets={SECRET_NAME: SECRET},
        )
        result = asyncio.run(agent.run(f"Orders? {SECRET}", run_id=run_id))

    spans = exporter.get_finished_spans()
    [invoke] = [span for span in spans if span.name.startswith("invoke_agent")]
    first_chat, last_chat = [span for span in spans if span.name.startswith("chat")]
    [execution] = [span for span in spans if span.name.startswith("execute_tool")]
    carriers = {
        "gen_ai.system_instructions": invoke,
        "gen_ai.tool.definitions": invoke,
        "gen_ai.input.messages": first_chat,
        "gen_ai.output.messages": last_chat,
        "gen_ai.tool.call.arguments": execution,
        "gen_ai.tool.call.result": execution,
    }
    assert result.status == "completed"
    assert {
        attribute: PLACEHOLDER in str((span.attributes or {}).get(attribute))
        for attribute, span in carriers.items()
    } == dict.fromkeys(carriers, True)
    assert [span.name for span in spans if leaks(span_text(span))] == []


def responses_reply(*output: Mapping[str, object]) -> Reply:
    body = {
        "id": "resp_capture",
        "object": "response",
        "status": "completed",
        "model": RESPONSES_MODEL,
        "output": list(output),
        "usage": {"input_tokens": 10, "output_tokens": 5},
    }
    return Reply(body=json.dumps(body))


REASONING_TOOL_TASK = (
    responses_reply(
        {
            "id": "rs_capture",
            "type": "reasoning",
            "summary": [],
            "encrypted_content": REASONING_CIPHER,
        },
        {
            "id": "fc_capture",
            "type": "function_call",
            "status": "completed",
            "arguments": json.dumps({"customer": "c-1"}),
            "call_id": "call_orders",
            "name": "lookup_orders",
        },
    ),
    responses_reply(
        {
            "id": "msg_capture",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "Two.", "annotations": []}],
        }
    ),
)
CHAT_TOOL_TASK = (
    openai_tool_calls(("call_orders", "lookup_orders", {"customer": "c-1"})),
    openai_text("Two."),
)


@dataclass(frozen=True)
class TracedRun:
    spans: Sequence[ReadableSpan]
    request_bodies: Sequence[str]
    entries: Sequence[dict[str, Any]]

    def chats(self) -> list[dict[str, object]]:
        return [
            dict(span.attributes or {})
            for span in self.spans
            if span.name.startswith("chat")
        ]


def traced_run(
    model: str, replies: Sequence[Reply], run_id: str, *, capture_content: bool
) -> TracedRun:
    tracer, exporter = recording_tracer()
    store = InMemoryStore()

    @tool
    def lookup_orders(customer: str) -> str:
        return "two orders"

    with FakeProvider(replies) as fake:
        agent = Agent(
            "assistant",
            model,
            tools=[lookup_orders],
            store=store,
            providers=fake_providers(fake),
            tracer=tracer,
            capture_content=capture_content,
        )
        result = asyncio.run(agent.run("Orders?", run_id=run_id))

    assert result.status == "completed"
    return TracedRun(
        exporter.get_finished_spans(),
        [request.body.decode() for request in fake.requests],
        journal(store, run_id),
    )


def test_capture_masks_reasoning_ciphertext(run_id: str) -> None:
    run = traced_run(RESPONSES_MODEL, REASONING_TOOL_TASK, run_id, capture_content=True)

    first_chat, second_chat = run.chats()
    masked = [
        str(first_chat["gen_ai.output.messages"]),
        str(second_chat["gen_ai.input.messages"]),
    ]
    assert [s.name for s in run.spans if REASONING_CIPHER in span_text(s)] == []
    assert [ENCRYPTED_VALUE in text for text in masked] == [True, True]
    assert REASONING_CIPHER in run.request_bodies[1]


def test_capture_without_reasoning_unchanged(run_id: str) -> None:
    run = traced_run(MODEL, CHAT_TOOL_TASK, run_id, capture_content=True)

    replies = of_type(run.entries, "model_responded")
    assert [
        (chat["gen_ai.input.messages"], chat["gen_ai.output.messages"])
        for chat in run.chats()
    ] == [
        (body, json.dumps(reply["response"]["content"], ensure_ascii=False))
        for body, reply in zip(run.request_bodies, replies, strict=True)
    ]


def test_capture_off_records_no_reasoning(run_id: str) -> None:
    run = traced_run(
        RESPONSES_MODEL, REASONING_TOOL_TASK, run_id, capture_content=False
    )

    captured = {"gen_ai.input.messages", "gen_ai.output.messages"}
    assert [captured & chat.keys() for chat in run.chats()] == [set(), set()]


def test_long_secret_redacted(run_id: str) -> None:
    tracer, exporter = recording_tracer()
    store = InMemoryStore()
    with FakeProvider([openai_text(f"Echo {LONG_SECRET}")]) as fake:
        agent = Agent(
            "assistant",
            MODEL,
            store=store,
            providers=fake_providers(fake),
            tracer=tracer,
            capture_content=True,
            secrets={"token": LONG_SECRET},
        )
        result = asyncio.run(agent.run(f"Token {LONG_SECRET}", run_id=run_id))

    texts = [
        json.dumps(journal(store, run_id)),
        fake.requests[0].body.decode(),
        repr(result),
        *(span_text(span) for span in exporter.get_finished_spans()),
    ]
    fragments = (LONG_SECRET[:SECRET_EDGE_CHARS], LONG_SECRET[-SECRET_EDGE_CHARS:])
    assert len(LONG_SECRET.encode()) == LONG_SECRET_BYTES
    assert result.output == "Echo [REDACTED:token]"
    assert [text for text in texts if any(part in text for part in fragments)] == []


class ProcessKilled(Exception):
    pass


class KilledBeforeToolResultStore:
    def __init__(self, store: Store) -> None:
        self._store = store

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        return await self._store.create(
            tenant, run_id, entries, journal_version, closes, parent
        )

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        return await self._store.load(tenant, run_id)

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        return await self._store.claim(tenant, run_id, epoch, length)

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        if any(json.loads(entry)["type"] == "tool_returned" for entry in entries):
            raise ProcessKilled
        await self._store.append(tenant, run_id, epoch, seq, entries, closes)


def test_live_journal_equals_resumed(run_id: str) -> None:
    @tool
    def lookup_orders(customer: str) -> str:
        return f"orders of {SECRET}"

    live_store, killed_store = InMemoryStore(), InMemoryStore()

    def agent(store: Store, fake: FakeProvider) -> Agent:
        return Agent(
            "assistant",
            MODEL,
            tools=[lookup_orders],
            store=store,
            providers=fake_providers(fake, DETERMINISTIC_CLOCK),
            secrets={SECRET_NAME: SECRET},
        )

    async def exercise(fake: FakeProvider) -> list[RunResult]:
        live = await agent(live_store, fake).run(f"Orders? {SECRET}", run_id=run_id)
        killed = agent(KilledBeforeToolResultStore(killed_store), fake)
        with pytest.raises(ProcessKilled):
            await killed.run(f"Orders? {SECRET}", run_id=run_id)
        return [live, await agent(killed_store, fake).resume(run_id)]

    with FakeProvider([], reply_to=ONE_LOOKUP_TASK) as fake:
        results = asyncio.run(exercise(fake))

    resumed_journal = journal(killed_store, run_id)
    assert [result.status for result in results] == ["completed", "completed"]
    assert resumed_journal == journal(live_store, run_id)
    assert of_type(resumed_journal, "tool_returned")[0]["output"] == (
        f"orders of {PLACEHOLDER}"
    )


def unicode_escaped(text: str) -> str:
    return "".join(f"\\u{ord(char):04x}" for char in text)


def escaped_secret_reply() -> Reply:
    text = openai_text(f"Done {ESCAPED_MARKER}").payload().decode()
    return Reply(body=text.replace(ESCAPED_MARKER, unicode_escaped(SECRET)))


def provider_error_reply() -> Reply:
    error = {
        "error": {
            "message": f"rejected {SECRET}",
            "type": "invalid_request_error",
            "code": SECRET,
        }
    }
    return Reply(BAD_REQUEST_STATUS, body=json.dumps(error))


async def stored_texts(durable: DurableBackend) -> list[str]:
    if durable.location.kind == "postgres":
        rows = await durable.query(
            "SELECT e::text FROM hawser_agents_entries e "
            "UNION ALL SELECT r::text FROM hawser_agents_runs r"
        )
        return [str(row[0]) for row in rows]
    database = Path(durable.location.address)
    return [
        file.read_bytes().decode("latin-1")
        for file in database.parent.glob(f"{database.name}*")
    ]


def test_canary_scan_zero_hits(durable: DurableBackend) -> None:
    tracer, exporter = recording_tracer()
    run_id, failing_run_id = uuid.uuid4().hex, uuid.uuid4().hex

    @tool
    def lookup_orders(customer: str) -> str:
        return f"orders of {SECRET}"

    @tool(requires_approval=True)
    def send_report(summary: str) -> str:
        return "sent"

    async def exercise(
        fake: FakeProvider, failing: FakeProvider
    ) -> tuple[list[RunResult], list[HawserAgentsError], list[str]]:
        async with durable.open_stores() as (store, _):

            def agent(provider: FakeProvider) -> Agent:
                return Agent(
                    "assistant",
                    MODEL,
                    instructions=f"Be brief {SECRET}",
                    tools=[lookup_orders, send_report],
                    store=store,
                    providers=fake_providers(provider, DETERMINISTIC_CLOCK),
                    tracer=tracer,
                    capture_content=True,
                    secrets={SECRET_NAME: SECRET},
                )

            working = agent(fake)
            results = [
                await working.run(f"Orders? {SECRET}", run_id=run_id),
                await working.deny(run_id, "call_report", f"no {SECRET}"),
                await agent(failing).run(f"Hi {SECRET}", run_id=failing_run_id),
            ]
            raised = [
                await raised_by(
                    working.run(f"Again {SECRET}", run_id=run_id), RunConflict
                ),
                await raised_by(
                    working.deny(run_id, "call_report", f"again {SECRET}"),
                    ApprovalNotPending,
                ),
            ]
        return results, raised, await stored_texts(durable)

    with (
        FakeProvider(
            [],
            reply_to=reply_by_tool_results(
                {
                    0: openai_tool_calls(
                        ("call_orders", "lookup_orders", {"customer": SECRET})
                    ),
                    1: openai_tool_calls(
                        ("call_report", "send_report", {"summary": SECRET})
                    ),
                    2: escaped_secret_reply(),
                }
            ),
        ) as fake,
        FakeProvider([provider_error_reply()]) as failing,
        captured_logs() as records,
    ):
        results, raised, stored = asyncio.run(exercise(fake, failing))

    bodies = [request.body.decode() for request in (*fake.requests, *failing.requests)]
    sinks = {
        "store": stored,
        "spans": [span_text(span) for span in exporter.get_finished_spans()],
        "logs": [log_text(record) for record in records],
        "errors": [text for error in raised for text in (str(error), repr(error))],
        "results": [repr(result) for result in results],
        "provider_bodies": bodies,
    }
    assert [(result.status, result.reason) for result in results] == [
        ("suspended", None),
        ("completed", None),
        ("suspended", "provider_rejected"),
    ]
    assert results[1].output == f"Done {PLACEHOLDER}"
    assert all(texts for texts in sinks.values())
    assert all(PLACEHOLDER in body for body in bodies)
    assert any(PLACEHOLDER in text and "model_failed" in text for text in stored)
    assert {
        sink: sum(leaks(text) for text in texts) for sink, texts in sinks.items()
    } == dict.fromkeys(sinks, 0)
