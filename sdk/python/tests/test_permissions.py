import asyncio
import json
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass

import pytest
from agent_harness import (
    APPROVAL_CALL_ID,
    APPROVAL_TASK,
    fake_providers,
    journal,
    of_type,
    request_messages,
)
from fake_provider import FakeProvider, Reply, openai_text, openai_tool_calls
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode, Tracer
from tracing_harness import captured_logs, log_text, recording_tracer, span_text

from hawser_agents import (
    Agent,
    InMemoryStore,
    Permissions,
    Rule,
    RunResult,
    StartError,
    tool,
)
from hawser_agents.stores.contract import DEFAULT_TENANT
from hawser_agents.tools import Tool

RUN_ID = "permissions-run"
AGENT_NAME = "assistant"
MODEL = "gpt-5.5"
SECRET_CITY = "canary-city-62f1"
LOOKUP_CALL_ID = "call_lookup"
NOT_PERMITTED_RESULT = '{"error":"Tool call not permitted"}'
DENIED_SPAN = "execute_tool lookup"
SECRET_CITY_ONLY = {"properties": {"city": {"enum": [SECRET_CITY]}}}
OSLO_ONLY = {"properties": {"city": {"enum": ["Oslo"]}}}


@dataclass(frozen=True)
class Host:
    calls: list[str]
    tools: tuple[Tool, ...]


def host_tools() -> Host:
    calls: list[str] = []

    @tool
    def lookup(city: str) -> str:
        calls.append(city)
        return f"18 celsius in {city}"

    @tool
    def translate(text: str) -> str:
        calls.append(text)
        return text

    @tool(requires_approval=True)
    def send_report(summary: str) -> str:
        calls.append(summary)
        return "sent"

    return Host(calls, (lookup, translate, send_report))


@dataclass(frozen=True)
class Outcome:
    result: RunResult
    store: InMemoryStore
    fake: FakeProvider


def run_with(
    host: Host,
    permissions: Permissions | None,
    replies: Sequence[Reply] = (),
    *,
    reply_to: Callable[..., Reply] | None = None,
    tracer: Tracer | None = None,
) -> Outcome:
    store = InMemoryStore()
    with FakeProvider(replies, reply_to=reply_to) as fake:
        agent = Agent(
            AGENT_NAME,
            MODEL,
            tools=host.tools,
            store=store,
            providers=fake_providers(fake),
            tracer=tracer,
            permissions=permissions,
        )
        result = asyncio.run(agent.run("What is the weather?", run_id=RUN_ID))
    return Outcome(result, store, fake)


def lookup_replies(city: str = SECRET_CITY) -> list[Reply]:
    return [
        openai_tool_calls((LOOKUP_CALL_ID, "lookup", {"city": city})),
        openai_text("Done."),
    ]


def without_seq(entries: Sequence[dict[str, object]]) -> list[dict[str, object]]:
    return [
        {key: value for key, value in entry.items() if key != "seq"}
        for entry in entries
    ]


def denied_entry(call_id: str, tool_name: str, rule: str | None) -> dict[str, object]:
    entry: dict[str, object] = {
        "call_id": call_id,
        "tool": tool_name,
        "type": "tool_denied",
        "v": 1,
    }
    if rule is not None:
        entry["rule"] = rule
    return entry


def parent_id(span: ReadableSpan) -> int | None:
    return None if span.parent is None else span.parent.span_id


def own_id(span: ReadableSpan) -> int:
    context = span.get_span_context()
    assert context is not None
    return context.span_id


DENIALS = {
    "allow_miss": (Permissions(allow=(Rule("translate"),)), None),
    "deny_exact": (Permissions(deny=(Rule("lookup"),)), "deny[0]"),
    "deny_args_match": (
        Permissions(
            allow=(Rule("lookup"),),
            deny=(Rule("lookup", args=SECRET_CITY_ONLY),),
        ),
        "deny[0]",
    ),
    "deny_over_allow": (
        Permissions(
            allow=(Rule("lookup"),),
            deny=(Rule("translate"), Rule("lookup")),
        ),
        "deny[1]",
    ),
}


@pytest.mark.parametrize(("permissions", "rule"), DENIALS.values(), ids=DENIALS.keys())
def test_denied_call_never_runs_tool(
    permissions: Permissions, rule: str | None
) -> None:
    host = host_tools()
    tracer, exporter = recording_tracer()

    with captured_logs() as records:
        outcome = run_with(host, permissions, lookup_replies(), tracer=tracer)

    assert host.calls == []
    assert without_seq(of_type(journal(outcome.store, RUN_ID), "tool_denied")) == [
        denied_entry(LOOKUP_CALL_ID, "lookup", rule)
    ]
    spans = exporter.get_finished_spans()
    [invoke] = [span for span in spans if span.name.startswith("invoke_agent")]
    [denied] = [span for span in spans if span.name == DENIED_SPAN]
    expected_attributes: dict[str, object] = {
        "gen_ai.operation.name": "execute_tool",
        "gen_ai.tool.name": "lookup",
        "gen_ai.tool.call.id": LOOKUP_CALL_ID,
        "error.type": "tool_denied",
        "hawser_agents.tenant": DEFAULT_TENANT,
    }
    if rule is not None:
        expected_attributes["hawser_agents.permission.rule"] = rule
    assert dict(denied.attributes or {}) == expected_attributes
    assert parent_id(denied) == own_id(invoke)
    assert denied.status.status_code == StatusCode.ERROR
    assert denied.start_time == denied.end_time
    assert SECRET_CITY not in span_text(denied)
    [record] = [r for r in records if r.__dict__["event"] == "tool_denied"]
    expected_fields = {"run_id": RUN_ID, "tenant": DEFAULT_TENANT, "tool": "lookup"}
    if rule is not None:
        expected_fields["rule"] = rule
    assert record.levelno == logging.WARNING
    assert {key: record.__dict__.get(key) for key in expected_fields} == expected_fields
    assert ("rule" in record.__dict__) == (rule is not None)
    assert SECRET_CITY not in log_text(record)


def test_denied_error_reaches_model_and_run_completes() -> None:
    host = host_tools()

    outcome = run_with(host, Permissions(deny=(Rule("lookup"),)), lookup_replies())

    assert request_messages(outcome.fake, 1)[-1] == {
        "role": "tool",
        "tool_call_id": LOOKUP_CALL_ID,
        "content": NOT_PERMITTED_RESULT,
    }
    assert (outcome.result.status, outcome.result.output) == ("completed", "Done.")


def test_args_constraint_allows_matching_call() -> None:
    host = host_tools()
    replies = [
        openai_tool_calls(
            ("call_oslo", "lookup", {"city": "Oslo"}),
            ("call_paris", "lookup", {"city": "Paris"}),
        ),
        openai_text("Done."),
    ]

    outcome = run_with(
        host, Permissions(allow=(Rule("lookup", args=OSLO_ONLY),)), replies
    )

    assert host.calls == ["Oslo"]
    assert without_seq(of_type(journal(outcome.store, RUN_ID), "tool_denied")) == [
        denied_entry("call_paris", "lookup", None)
    ]
    assert outcome.result.status == "completed"


def test_ungranted_requires_approval_denied_no_pause() -> None:
    host = host_tools()

    ungranted = run_with(
        host, Permissions(allow=(Rule("lookup"),)), reply_to=APPROVAL_TASK
    )
    granted = run_with(
        host, Permissions(allow=(Rule("send_report"),)), reply_to=APPROVAL_TASK
    )

    assert (ungranted.result.status, ungranted.result.pending_approvals) == (
        "completed",
        (),
    )
    assert without_seq(of_type(journal(ungranted.store, RUN_ID), "tool_denied")) == [
        denied_entry(APPROVAL_CALL_ID, "send_report", None)
    ]
    assert granted.result.status == "suspended"
    assert [pending.call_id for pending in granted.result.pending_approvals] == [
        APPROVAL_CALL_ID
    ]
    assert host.calls == []


def test_resume_uses_journaled_grants() -> None:
    host = host_tools()
    store = InMemoryStore()

    with FakeProvider([], reply_to=APPROVAL_TASK) as fake:
        granting = Agent(
            AGENT_NAME,
            MODEL,
            tools=host.tools,
            store=store,
            providers=fake_providers(fake),
            permissions=Permissions(allow=(Rule("send_report"),)),
        )
        denying = Agent(
            AGENT_NAME,
            MODEL,
            tools=host.tools,
            store=store,
            providers=fake_providers(fake),
            permissions=Permissions(deny=(Rule("send_report"),)),
        )
        suspended = asyncio.run(granting.run("Report it.", run_id=RUN_ID))
        approved = asyncio.run(denying.approve(RUN_ID, APPROVAL_CALL_ID))

    assert suspended.status == "suspended"
    assert host.calls == ["sunny"]
    assert of_type(journal(store, RUN_ID), "tool_denied") == []
    assert approved.status == "completed"


def offered_tool_names(fake: FakeProvider) -> list[str]:
    body = json.loads(fake.requests[0].body)
    return [declared["function"]["name"] for declared in body["tools"]]


def test_offered_tools_only_in_request() -> None:
    outcome = run_with(
        host_tools(),
        Permissions(allow=(Rule("translate"),)),
        [openai_text("Hello.")],
    )

    assert offered_tool_names(outcome.fake) == ["translate"]


def test_deny_target_missing_start_error() -> None:
    store = InMemoryStore()
    with FakeProvider([openai_text("Hello.")]) as fake:
        agent = Agent(
            AGENT_NAME,
            MODEL,
            tools=host_tools().tools,
            store=store,
            providers=fake_providers(fake),
            permissions=Permissions(deny=(Rule("missing_tool"),)),
        )
        with pytest.raises(StartError, match=r"agent\.permissions\.deny\[0\]\.tool"):
            asyncio.run(agent.run("Hello", run_id=RUN_ID))

    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None
    assert fake.requests == []


def test_no_permissions_keeps_unpermissioned_behaviour() -> None:
    host = host_tools()

    outcome = run_with(host, None, lookup_replies("Oslo"))

    [started] = of_type(journal(outcome.store, RUN_ID), "run_started")
    agent_doc = started["agent"]
    assert isinstance(agent_doc, dict)
    assert "permissions" not in agent_doc
    assert offered_tool_names(outcome.fake) == ["lookup", "translate", "send_report"]
    assert host.calls == ["Oslo"]
    assert outcome.result.status == "completed"


def construct(
    kind: Callable[..., object], *args: object, **kwargs: object
) -> Callable[[], object]:
    return lambda: kind(*args, **kwargs)


MALFORMED = {
    "rule_tool_not_string": construct(Rule, 1),
    "rule_args_not_mapping": construct(Rule, "lookup", args=["city"]),
    "allow_single_rule": construct(Permissions, allow=Rule("lookup")),
    "deny_names_not_rules": construct(Permissions, deny=("lookup",)),
    "agent_permissions_not_permissions": construct(
        Agent, AGENT_NAME, MODEL, permissions={"allow": [], "deny": []}
    ),
}


@pytest.mark.parametrize("build", MALFORMED.values(), ids=MALFORMED.keys())
def test_malformed_permissions_rejected_at_construction(
    build: Callable[[], object],
) -> None:
    with pytest.raises(TypeError, match="must be"):
        build()
