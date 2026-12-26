import asyncio
import json
import logging
from collections import Counter
from collections.abc import Callable, Coroutine, Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import pytest
from agent_harness import fake_providers
from fake_provider import (
    FakeProvider,
    Reply,
    openai_text,
    openai_tool_calls,
    reply_by_instructions,
)
from opentelemetry.context import Context
from opentelemetry.sdk.trace import ReadableSpan, Span, SpanProcessor, TracerProvider
from tracing_harness import captured_logs, log_text, record_event

from hawser_agents import (
    Agent,
    AmbiguousApproval,
    ApprovalAttempt,
    ApprovalAuthorizer,
    ApprovalNotPending,
    ApprovalUnauthorized,
    InMemoryStore,
    Journal,
    PendingApproval,
    Permissions,
    Rule,
    RunConflict,
    RunResult,
    Workflow,
    agent_step,
    tool,
)
from hawser_agents.stores.contract import DEFAULT_TENANT

MODEL = "gpt-5.5"
RUN_ID = "authorized-run"
TENANT = "acme"
CALL_ID = "call_report"
ACTOR = "operator-41"
UNAUTHORIZED = "approval_unauthorized"
ASKED_WITHIN_S = 5
REPORTER_INSTRUCTIONS = "You report."
MANAGER_INSTRUCTIONS = "You manage."
ROUTER_INSTRUCTIONS = "You route."
REPORT_REQUEST = PendingApproval(CALL_ID, "send_report", {"summary": "sunny"})
SCRIPT: Mapping[str, Reply | Mapping[int, Reply]] = {
    REPORTER_INSTRUCTIONS: {
        0: openai_tool_calls((CALL_ID, "send_report", {"summary": "sunny"})),
        1: openai_text("Handled."),
    },
    MANAGER_INSTRUCTIONS: {
        0: openai_tool_calls(("call_reporter", "reporter", {"input": "Report"})),
        1: openai_text("Reported."),
    },
    ROUTER_INSTRUCTIONS: openai_tool_calls(
        ("call_handoff", "handoff__reporter", {}),
    ),
}
TWO_REPORTERS_SCRIPT = {
    **SCRIPT,
    MANAGER_INSTRUCTIONS: openai_tool_calls(
        ("call_reporter_1", "reporter", {"input": "one"}),
        ("call_reporter_2", "reporter", {"input": "two"}),
    ),
}

Decide = Callable[..., Coroutine[Any, Any, RunResult]]


class CountingStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.calls: Counter[str] = Counter()

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        self.calls["load"] += 1
        return await super().load(tenant, run_id)

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        self.calls["claim"] += 1
        return await super().claim(tenant, run_id, epoch, length)

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        self.calls["append"] += 1
        await super().append(tenant, run_id, epoch, seq, entries, closes)


class Reports:
    def __init__(self) -> None:
        self.sent: list[str] = []

    def send_report(self, summary: str) -> str:
        self.sent.append(summary)
        return "sent"


class Answers:
    def __init__(self, *verdicts: object) -> None:
        self._verdicts = list(verdicts)
        self.attempts: list[ApprovalAttempt] = []

    async def __call__(self, attempt: ApprovalAttempt) -> bool:
        self.attempts.append(attempt)
        return cast(bool, self._verdicts.pop(0))


class OpenSpans(SpanProcessor):
    def __init__(self) -> None:
        self.open: list[str] = []
        self.ended: list[str] = []

    def on_start(self, span: Span, parent_context: Context | None = None) -> None:
        self.open.append(span.name)

    def on_end(self, span: ReadableSpan) -> None:
        self.open.remove(span.name)
        self.ended.append(span.name)


def allow(tool_name: str) -> Permissions:
    return Permissions(allow=[Rule(tool_name)])


def reporter(fake: FakeProvider, reports: Reports, **options: Any) -> Agent:
    return Agent(
        "reporter",
        MODEL,
        REPORTER_INSTRUCTIONS,
        [tool(requires_approval=True)(reports.send_report)],
        providers=fake_providers(fake),
        **options,
    )


def manager(fake: FakeProvider, helper: Agent, **options: Any) -> Agent:
    return Agent(
        "manager",
        MODEL,
        MANAGER_INSTRUCTIONS,
        [helper.as_tool(description="Ask the reporter")],
        providers=fake_providers(fake),
        permissions=allow("reporter"),
        **options,
    )


def router(fake: FakeProvider, helper: Agent, **options: Any) -> Agent:
    return Agent(
        "router",
        MODEL,
        ROUTER_INSTRUCTIONS,
        providers=fake_providers(fake),
        handoffs=[helper],
        permissions=allow("handoff__reporter"),
        **options,
    )


def lone_reporter(fake: FakeProvider, **options: Any) -> Agent:
    return reporter(fake, Reports(), **options)


def managed_reporter(fake: FakeProvider, **options: Any) -> Agent:
    return manager(fake, reporter(fake, Reports()), **options)


def routed_reporter(fake: FakeProvider, **options: Any) -> Agent:
    return router(fake, reporter(fake, Reports()), **options)


async def approve(
    agent: Agent, run_id: str = RUN_ID, tenant: str = DEFAULT_TENANT
) -> RunResult:
    return await agent.approve(run_id, CALL_ID, tenant=tenant, actor=ACTOR)


async def deny(
    agent: Agent, run_id: str = RUN_ID, tenant: str = DEFAULT_TENANT
) -> RunResult:
    return await agent.deny(run_id, CALL_ID, "not today", tenant=tenant, actor=ACTOR)


def suspend(agent: Agent | Workflow, tenant: str = DEFAULT_TENANT) -> RunResult:
    suspended = asyncio.run(agent.run("Report", run_id=RUN_ID, tenant=tenant))
    assert suspended.status == "suspended"
    return suspended


def scripted() -> FakeProvider:
    return FakeProvider((), reply_to=reply_by_instructions(SCRIPT))


async def tree_journals(store: InMemoryStore) -> dict[str, Journal | None]:
    run_ids = await store.run_tree(DEFAULT_TENANT, RUN_ID)
    assert run_ids is not None
    return {run_id: await store.load(DEFAULT_TENANT, run_id) for run_id in run_ids}


@contextmanager
def store_unchanged(store: CountingStore) -> Iterator[None]:
    before = asyncio.run(tree_journals(store))
    store.calls.clear()
    yield
    assert (store.calls["claim"], store.calls["append"]) == (0, 0)
    assert asyncio.run(tree_journals(store)) == before


@pytest.mark.parametrize("verdict", [False, "yes", 1, None])
@pytest.mark.parametrize("decide", [approve, deny])
def test_unauthorized_decision_writes_nothing(decide: Decide, verdict: object) -> None:
    store = CountingStore()
    reports = Reports()

    with scripted() as fake:
        agent = reporter(
            fake, reports, store=store, approval_authorizer=Answers(verdict)
        )
        suspended = suspend(agent)
        with (
            store_unchanged(store),
            captured_logs() as records,
            pytest.raises(ApprovalUnauthorized) as raised,
        ):
            asyncio.run(decide(agent))
        still_pending = asyncio.run(agent.get(RUN_ID)).pending_approvals

    [warning] = [record for record in records if record.levelno >= logging.WARNING]
    assert (raised.value.run_id, raised.value.call_id) == (RUN_ID, CALL_ID)
    assert (
        str(raised.value)
        == f"approval of call '{CALL_ID}' in run '{RUN_ID}' is not authorized"
    )
    assert warning.getMessage() == f"{UNAUTHORIZED} run_id={RUN_ID} call_id={CALL_ID}"
    assert not any(ACTOR in log_text(record) for record in records)
    assert still_pending == suspended.pending_approvals == (REPORT_REQUEST,)
    assert reports.sent == []


def test_allowed_decision_proceeds_after_a_refusal() -> None:
    reports = Reports()

    with scripted() as fake:
        agent = reporter(fake, reports, approval_authorizer=Answers(False, True))
        suspend(agent)
        with pytest.raises(ApprovalUnauthorized):
            asyncio.run(approve(agent))
        result = asyncio.run(approve(agent))

    assert (result.status, result.output) == ("completed", "Handled.")
    assert reports.sent == ["sunny"]


def test_authorizer_error_propagates_unchanged() -> None:
    store = CountingStore()
    outage = RuntimeError("directory is down")

    async def failing(attempt: ApprovalAttempt) -> bool:
        raise outage

    with scripted() as fake:
        agent = lone_reporter(fake, store=store, approval_authorizer=failing)
        suspend(agent)
        with (
            store_unchanged(store),
            captured_logs() as records,
            pytest.raises(RuntimeError, match="directory is down") as raised,
        ):
            asyncio.run(approve(agent))

    assert raised.value is outage
    assert UNAUTHORIZED not in map(record_event, records)


def test_sync_authorizer_is_refused() -> None:
    store = CountingStore()

    def allowing(attempt: ApprovalAttempt) -> bool:
        return True

    with scripted() as fake:
        agent = lone_reporter(fake, store=store, approval_authorizer=allowing)
        suspend(agent)
        with store_unchanged(store), pytest.raises(TypeError, match="await"):
            asyncio.run(approve(agent))


def test_cancelled_authorizer_writes_nothing_and_ends_the_span() -> None:
    store = CountingStore()
    spans = OpenSpans()
    provider = TracerProvider()
    provider.add_span_processor(spans)

    async def cancel_while_waiting(fake: FakeProvider) -> None:
        asked = asyncio.Event()

        async def parked(attempt: ApprovalAttempt) -> bool:
            asked.set()
            return await asyncio.Event().wait()

        agent = managed_reporter(
            fake,
            store=store,
            tracer=provider.get_tracer("hawser_agents.tests"),
            approval_authorizer=parked,
        )
        deciding = asyncio.create_task(approve(agent))
        async with asyncio.timeout(ASKED_WITHIN_S):
            await asked.wait()
        assert "invoke_agent reporter" in spans.open
        deciding.cancel()
        with pytest.raises(asyncio.CancelledError):
            await deciding

    with scripted() as fake:
        suspend(managed_reporter(fake, store=store))
        with store_unchanged(store):
            asyncio.run(cancel_while_waiting(fake))

    assert "invoke_agent reporter" in spans.ended
    assert spans.open == []


def root_id(suspended: RunResult) -> str:
    return RUN_ID


def child_id(suspended: RunResult) -> str:
    return suspended.children[0].run_id


def handoff_target_id(suspended: RunResult) -> str:
    [target] = suspended.handed_off_to
    return target


@pytest.mark.parametrize(("decide", "approved"), [(approve, True), (deny, False)])
@pytest.mark.parametrize(
    ("build", "asked_id", "holder_id"),
    [
        (lone_reporter, root_id, root_id),
        (managed_reporter, root_id, child_id),
        (managed_reporter, child_id, child_id),
        (routed_reporter, root_id, handoff_target_id),
    ],
    ids=["direct", "child_via_root_id", "child_via_child_id", "handoff_target"],
)
def test_attempt_describes_the_request(
    build: Callable[..., Agent],
    asked_id: Callable[[RunResult], str],
    holder_id: Callable[[RunResult], str],
    decide: Decide,
    approved: bool,
) -> None:
    answers = Answers(True)

    with scripted() as fake:
        agent = build(fake, approval_authorizer=answers)
        suspended = suspend(agent, TENANT)
        asked = asked_id(suspended)
        result = asyncio.run(decide(agent, asked, TENANT))

    assert result.status == "completed"
    assert answers.attempts == [
        ApprovalAttempt(
            tenant=TENANT,
            run_id=asked,
            holder_run_id=holder_id(suspended),
            request=REPORT_REQUEST,
            approved=approved,
            actor=ACTOR,
        )
    ]


def test_not_pending_and_ambiguous_calls_never_reach_the_authorizer() -> None:
    answers = Answers()

    with FakeProvider((), reply_to=reply_by_instructions(TWO_REPORTERS_SCRIPT)) as fake:
        agent = managed_reporter(fake, approval_authorizer=answers)
        suspend(agent)
        with pytest.raises(ApprovalNotPending):
            asyncio.run(agent.approve(RUN_ID, "call_unknown"))
        with pytest.raises(AmbiguousApproval):
            asyncio.run(approve(agent))

    assert answers.attempts == []


def test_outer_authorizer_decides_for_the_tree() -> None:
    outer, nested = Answers(True), Answers(False)

    with scripted() as fake:
        helper = reporter(fake, Reports(), approval_authorizer=nested)
        agent = manager(fake, helper, approval_authorizer=outer)
        suspend(agent)
        result = asyncio.run(approve(agent))

    assert result.status == "completed"
    assert (len(outer.attempts), len(nested.attempts)) == (1, 0)


def helper_with_authorizer() -> Agent:
    return Agent("helper", MODEL, approval_authorizer=Answers())


@pytest.mark.parametrize(
    "build_outer",
    [
        lambda helper: Agent("outer", MODEL, tools=[helper.as_tool(description="Ask")]),
        lambda helper: Agent("outer", MODEL, handoffs=[helper]),
        lambda helper: Workflow("outer", [agent_step("ask", helper)]),
    ],
    ids=["as_tool", "handoff", "workflow_step"],
)
def test_nested_authorizer_needs_an_outer_one(
    build_outer: Callable[[Agent], Agent | Workflow],
) -> None:
    with pytest.raises(ValueError) as raised:
        build_outer(helper_with_authorizer())

    assert str(raised.value) == (
        "agent 'helper' has an approval_authorizer, so 'outer' needs one: "
        "approvals are decided on the outer object"
    )


def write_system(directory: Path) -> Path:
    path = directory / "system.json"
    system = {
        "schema_version": 2,
        "name": "manager",
        "model": MODEL,
        "instructions": MANAGER_INSTRUCTIONS,
        "as_tools": [{"agent": "reporter", "description": "Ask the reporter"}],
        "permissions": {"allow": [{"tool": "reporter"}], "deny": []},
        "agents": {
            "reporter": {
                "model": MODEL,
                "instructions": REPORTER_INSTRUCTIONS,
                "tools": ["send_report"],
            }
        },
        "workflows": {
            "flow": {
                "steps": [
                    {
                        "kind": "agent",
                        "id": "ask",
                        "agent": "reporter",
                        "input": "/input",
                    }
                ]
            }
        },
    }
    path.write_text(json.dumps(system), encoding="utf-8")
    return path


def agent_from_file(path: Path, **options: Any) -> Agent:
    send_report = tool(requires_approval=True)(Reports().send_report)
    return Agent.from_file(path, tools=[send_report], **options)


def workflow_from_file(path: Path, **options: Any) -> Workflow:
    send_report = tool(requires_approval=True)(Reports().send_report)
    return Workflow.from_file(path, workflow="flow", tools=[send_report], **options)


@pytest.mark.parametrize("load", [agent_from_file, workflow_from_file])
def test_from_file_passes_the_authorizer(
    load: Callable[..., Agent | Workflow], tmp_path: Path
) -> None:
    answers = Answers(True)

    with scripted() as fake:
        loaded = load(
            write_system(tmp_path),
            providers=fake_providers(fake),
            approval_authorizer=answers,
        )
        suspend(loaded)
        result = asyncio.run(loaded.approve(RUN_ID, CALL_ID))

    assert result.status == "completed"
    assert [attempt.request for attempt in answers.attempts] == [REPORT_REQUEST]


@pytest.mark.parametrize(
    "build",
    [
        lambda path, **options: Agent("outer", MODEL, **options),
        lambda path, **options: Workflow("outer", [], **options),
        agent_from_file,
        workflow_from_file,
    ],
    ids=["agent", "workflow", "agent_from_file", "workflow_from_file"],
)
def test_authorizer_must_be_callable(
    build: Callable[..., Agent | Workflow], tmp_path: Path
) -> None:
    with pytest.raises(TypeError, match="^approval_authorizer must be callable$"):
        build(write_system(tmp_path), approval_authorizer=42)


def test_run_changed_while_the_authorizer_waits_conflicts() -> None:
    store = InMemoryStore()
    reports = Reports()

    with scripted() as fake:
        other_process = reporter(fake, reports, store=store)

        async def approved_elsewhere(attempt: ApprovalAttempt) -> bool:
            await approve(other_process)
            return True

        agent = reporter(
            fake, reports, store=store, approval_authorizer=approved_elsewhere
        )
        suspend(agent)
        with pytest.raises(RunConflict):
            asyncio.run(approve(agent))

    assert reports.sent == ["sunny"]


def test_authorizer_adds_no_store_call() -> None:
    def calls_of_approval(authorizer: ApprovalAuthorizer | None) -> Counter[str]:
        store = CountingStore()
        with scripted() as fake:
            agent = managed_reporter(fake, store=store, approval_authorizer=authorizer)
            suspend(agent)
            store.calls.clear()
            asyncio.run(approve(agent))
        return store.calls

    unset = calls_of_approval(None)

    assert min(unset[call] for call in ("load", "claim", "append")) > 0
    assert calls_of_approval(Answers(True)) == unset
