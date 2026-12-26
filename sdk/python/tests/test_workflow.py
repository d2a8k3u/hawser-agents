import asyncio
import json
import logging
from collections import defaultdict
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, cast

import pytest
from agent_harness import journal, of_type
from fake_mcp import FakeMcpHttp, Script, text_tool
from fake_provider import FakeProvider, RecordedRequest, openai_text
from loopback_proxy import LOOPBACK_HOST, clear_proxy_env
from memory_port import ExactMemoryPort
from opentelemetry.sdk.trace import ReadableSpan
from tracing_harness import captured_logs, record_event, recording_tracer

from hawser_agents import (
    Agent,
    AgentMismatch,
    InMemoryStore,
    InvalidWorkflow,
    McpHttp,
    Memory,
    ProviderConfig,
    Providers,
    SQLiteStore,
    StartError,
    ToolContext,
    Workflow,
    agent_step,
    branch,
    case,
    for_each,
    parallel,
    tool,
    tool_step,
)
from hawser_agents.stores import Parent, Store
from hawser_agents.stores.contract import DEFAULT_TENANT
from hawser_agents.tracing import TENANT_ATTRIBUTE
from hawser_agents.workflow import OnFailure

MODEL = "gpt-5.5"
KEY = "sk-workflow-7c2e"
WRITER_INSTRUCTIONS = "You write drafts."
DRAFT = "a draft"
RUN_ID = "wf-run"
WORKFLOW_STEP = "hawser_agents.workflow.step"
FAN_OUT_ITEMS = 20
FAN_OUT_RUNS = 20
FAN_OUT_CAP = 3
SECRET = "wf-secret-93ab"
SOCKS_PROXY = f"socks5://{LOOPBACK_HOST}:9"
UNSUPPORTED_HTTPS_PROXY = (
    "HTTPS_PROXY / https_proxy: unsupported proxy scheme, use http:// or https://"
)
TOOL_ONLY_WORKFLOW_FILE = """
schema_version: 2
name: host
model: gpt-5.5
workflows:
  flow:
    steps:
      - kind: tool
        id: loud
        tool: shout
        input: /input
"""


def writer(fake: FakeProvider) -> Agent:
    config = ProviderConfig(base_url=fake.url, api_key=KEY)
    return Agent(
        "writer", MODEL, WRITER_INSTRUCTIONS, providers=Providers(openai=config)
    )


def drafting() -> FakeProvider:
    return FakeProvider((), reply_to=lambda request: openai_text(DRAFT))


def user_text(request: RecordedRequest) -> object:
    messages: list[dict[str, object]] = json.loads(request.body)["messages"]
    return messages[-1]["content"]


@tool
def shout(text: str) -> str:
    return text.upper()


@tool(requires_approval=True)
def pay(amount: int) -> str:
    return f"paid {amount}"


def test_sequence_passes_each_step_output_to_the_next() -> None:
    with drafting() as fake:
        flow = Workflow(
            "flow",
            [
                agent_step(
                    "draft", writer(fake), input="/input/topic", output="/draft/text"
                ),
                tool_step("loud", shout, input="/draft"),
            ],
        )
        result = asyncio.run(flow.run({"topic": "rust"}, run_id=RUN_ID))
        asked = [user_text(request) for request in fake.requests]

    assert asked == ["rust"]
    assert result.status == "completed"
    assert json.loads(cast(str, result.output)) == DRAFT.upper()


def test_tool_only_workflow_runs_under_an_unsupported_env_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_proxy_env(monkeypatch)
    monkeypatch.setenv("HTTPS_PROXY", SOCKS_PROXY)

    flow = Workflow("flow", [tool_step("loud", shout, input="/input")])
    result = asyncio.run(flow.run({"text": "rust"}, run_id=RUN_ID))

    assert result.status == "completed"
    assert json.loads(cast(str, result.output)) == "RUST"


def agent_step_workflow(tmp_path: Path) -> Workflow:
    return Workflow("flow", [agent_step("draft", Agent("writer", MODEL))])


def tool_only_workflow_file(tmp_path: Path) -> Workflow:
    path = tmp_path / "agents.yaml"
    path.write_text(TOOL_ONLY_WORKFLOW_FILE)
    return Workflow.from_file(path, workflow="flow", tools=[shout])


@pytest.mark.parametrize("build", [agent_step_workflow, tool_only_workflow_file])
def test_workflow_that_builds_providers_refuses_an_unsupported_env_proxy(
    build: Callable[[Path], Workflow],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_proxy_env(monkeypatch)
    monkeypatch.setenv("HTTPS_PROXY", SOCKS_PROXY)

    with pytest.raises(StartError) as raised:
        build(tmp_path)

    assert str(raised.value) == UNSUPPORTED_HTTPS_PROXY


def test_workflow_secret_is_masked_in_the_journal() -> None:
    store = InMemoryStore()

    @tool
    def echo(text: str) -> str:
        return text

    flow = Workflow(
        "flow",
        [tool_step("echo", echo, input="/input")],
        store=store,
        secrets={"token": SECRET},
    )
    asyncio.run(flow.run({"text": SECRET}, run_id=RUN_ID))

    assert all(SECRET not in json.dumps(entry) for entry in journal(store, RUN_ID))


@pytest.mark.parametrize(
    ("probe", "taken", "called"),
    [("go", 0, ["first"]), (7, "default", ["fallback"])],
)
def test_branch_runs_the_first_matching_case(
    probe: object, taken: object, called: list[str]
) -> None:
    store = InMemoryStore()
    seen: list[str] = []

    @tool
    def mark(name: str) -> str:
        seen.append(name)
        return name

    flow = Workflow(
        "flow",
        [
            branch(
                "route",
                cases=[
                    case(
                        {"type": "string"},
                        [tool_step("first", mark, input="/input/first")],
                        at="/input/probe",
                    ),
                    case(
                        {"enum": ["go"]},
                        [tool_step("second", mark, input="/input/second")],
                        at="/input/probe",
                    ),
                ],
                default=[tool_step("fallback", mark, input="/input/fallback")],
            )
        ],
        store=store,
    )
    asyncio.run(
        flow.run(
            {
                "probe": probe,
                "first": {"name": "first"},
                "second": {"name": "second"},
                "fallback": {"name": "fallback"},
            },
            run_id=RUN_ID,
        )
    )

    assert seen == called
    assert [
        entry["case"] for entry in of_type(journal(store, RUN_ID), "branch_taken")
    ] == [taken]


def test_for_each_runs_at_most_max_concurrency_items_at_once_and_fans_in_by_index() -> (
    None
):
    in_flight: dict[str, int] = defaultdict(int)
    peaks: dict[str, int] = defaultdict(int)

    @tool
    async def work(n: int, context: ToolContext) -> int:
        in_flight[context.run_id] += 1
        peaks[context.run_id] = max(peaks[context.run_id], in_flight[context.run_id])
        await asyncio.sleep((FAN_OUT_ITEMS - n) / 2000)
        in_flight[context.run_id] -= 1
        return n

    flow = Workflow(
        "flow",
        [for_each("each", "/input/items", tool_step("work", work, input="/item"))],
        max_concurrency=FAN_OUT_CAP,
    )
    items = [{"n": n} for n in range(FAN_OUT_ITEMS)]

    async def run_all() -> list[object]:
        results = await asyncio.gather(
            *(
                flow.run({"items": items}, run_id=f"fan-{index}")
                for index in range(FAN_OUT_RUNS)
            )
        )
        return [json.loads(cast(str, result.output)) for result in results]

    outputs = asyncio.run(run_all())

    assert outputs == [list(range(FAN_OUT_ITEMS))] * FAN_OUT_RUNS
    assert sorted(peaks.values()) == [FAN_OUT_CAP] * FAN_OUT_RUNS


class Failing:
    FAILING_ITEM = 2
    SLOW_S = 0.2

    def __init__(self) -> None:
        self.events: list[str] = []

    def tool(self) -> Any:
        @tool
        async def work(n: int) -> int:
            self.events.append(f"start {n}")
            if n == self.FAILING_ITEM:
                self.events.append("fail")
                raise RuntimeError("item failed")
            await asyncio.sleep(self.SLOW_S)
            self.events.append(f"done {n}")
            return n

        return work


def fan_out(failing: Failing, on_failure: OnFailure, store: Store) -> Workflow:
    return Workflow(
        "flow",
        [
            for_each(
                "each", "/input/items", tool_step("work", failing.tool(), input="/item")
            )
        ],
        max_concurrency=FAN_OUT_CAP,
        on_failure=on_failure,
        store=store,
    )


def test_fail_fast_stops_the_run_and_starts_no_tool_after_the_failure() -> None:
    store = InMemoryStore()
    failing = Failing()

    result = asyncio.run(
        fan_out(failing, "fail_fast", store).run(
            {"items": [{"n": n} for n in range(6)]}, run_id=RUN_ID
        )
    )

    assert (result.status, result.reason) == ("stopped", "step_failed")
    assert failing.events[failing.events.index("fail") + 1 :] == []
    assert of_type(journal(store, RUN_ID), "run_stopped")[0]["step"] == "work"


def test_collect_reports_every_item_and_completes() -> None:
    failing = Failing()

    result = asyncio.run(
        fan_out(failing, "collect", InMemoryStore()).run(
            {"items": [{"n": n} for n in range(4)]}, run_id=RUN_ID
        )
    )

    assert result.status == "completed"
    assert json.loads(cast(str, result.output)) == [
        {"ok": 0},
        {"ok": 1},
        {"error": {"code": "tool_error"}},
        {"ok": 3},
    ]


def test_unknown_agent_is_an_invalid_workflow_with_its_path_and_no_row() -> None:
    store = InMemoryStore()
    flow = Workflow("flow", [agent_step("draft", "nobody")], store=store)

    with pytest.raises(InvalidWorkflow, match="must name an agents entry") as raised:
        asyncio.run(flow.run({}, run_id=RUN_ID))

    assert raised.value.path == "workflow.steps[0].agent"
    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None


def test_mcp_tool_step_without_grant_fails_without_calling_the_server() -> None:
    with FakeMcpHttp(Script(tools=[text_tool("search")])) as server:
        flow = Workflow(
            "flow",
            [parallel("fan", [tool_step("search", "docs__search", input="/input")])],
            on_failure="collect",
            mcp=[McpHttp("docs", server.url)],
        )
        result = asyncio.run(flow.run({"q": "x"}, run_id=RUN_ID))
        asyncio.run(flow.aclose())
        calls = [
            record for record in server.records if record.get("method") == "tools/call"
        ]

    assert json.loads(cast(str, result.output)) == [{"error": {"code": "tool_denied"}}]
    assert calls == []


def test_tool_step_waits_for_approval_by_its_step_path() -> None:
    flow = Workflow("flow", [tool_step("pay", pay, input="/input")])

    suspended = asyncio.run(flow.run({"amount": 5}, run_id=RUN_ID))
    approved = asyncio.run(flow.approve(RUN_ID, "pay"))

    assert suspended.status == "suspended"
    assert [pending.call_id for pending in suspended.pending_approvals] == ["pay"]
    assert approved.status == "completed"
    assert json.loads(cast(str, approved.output)) == "paid 5"


def test_definition_change_reaches_new_runs_only(tmp_path: Any) -> None:
    store = SQLiteStore(str(tmp_path / "journal.sqlite3"))
    noted: list[str] = []

    @tool
    def note(amount: int, context: ToolContext) -> str:
        noted.append(context.run_id)
        return "noted"

    first = Workflow("flow", [tool_step("pay", pay, input="/input")], store=store)
    asyncio.run(first.run({"amount": 5}, run_id=RUN_ID))
    changed = Workflow(
        "flow",
        [
            tool_step("pay", pay, input="/input"),
            tool_step("note", note, input="/input"),
        ],
        store=store,
    )

    resumed = asyncio.run(changed.approve(RUN_ID, "pay"))
    asyncio.run(changed.run({"amount": 7}, run_id="new-run"))
    renewed = asyncio.run(changed.approve("new-run", "pay"))

    assert json.loads(cast(str, resumed.output)) == "paid 5"
    assert json.loads(cast(str, renewed.output)) == "noted"
    assert noted == ["new-run"]


def test_resume_is_refused_when_the_workflow_lacks_a_journaled_tool() -> None:
    store = InMemoryStore()
    asyncio.run(
        Workflow("flow", [tool_step("pay", pay, input="/input")], store=store).run(
            {"amount": 5}, run_id=RUN_ID
        )
    )
    without = Workflow("flow", [tool_step("loud", shout, input="/input")], store=store)

    with pytest.raises(AgentMismatch, match="pay"):
        asyncio.run(without.approve(RUN_ID, "pay"))


async def embed(texts: Sequence[str]) -> Sequence[Sequence[float]]:
    return [[1.0, 0.0] for _ in texts]


def test_step_agent_with_memory_refuses_a_run_without_tenant() -> None:
    store = InMemoryStore()
    remembering = Agent(
        "writer",
        MODEL,
        WRITER_INSTRUCTIONS,
        memory=Memory("notes", ExactMemoryPort(), embed=embed),
    )
    flow = Workflow("flow", [agent_step("draft", remembering)], store=store)

    with pytest.raises(
        StartError, match="memory_requires_tenant: agents.writer.memory needs a tenant"
    ):
        asyncio.run(flow.run("write", run_id=RUN_ID))

    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None


def test_agent_step_runs_as_a_linked_step_child() -> None:
    store = InMemoryStore()

    with drafting() as fake:
        flow = Workflow("flow", [agent_step("draft", writer(fake))], store=store)
        result = asyncio.run(flow.run("write", run_id=RUN_ID))

    [child] = result.children
    child_journal = asyncio.run(store.load(DEFAULT_TENANT, child.run_id))
    assert (child.mode, child.status) == ("step", "completed")
    assert child_journal is not None
    assert child_journal.parent == Parent(RUN_ID, child.effect)
    assert json.loads(cast(str, result.output)) == DRAFT


@tool
def broken(text: str) -> str:
    raise RuntimeError("broken")


def span_named(spans: tuple[ReadableSpan, ...], name: str) -> ReadableSpan:
    [span] = [span for span in spans if span.name == name]
    return span


def test_step_failed_logs_run_stopped_warning_then_info() -> None:
    with drafting() as fake, captured_logs() as records:
        flow = Workflow(
            "flow",
            [
                agent_step("draft", writer(fake), output="/draft/text"),
                tool_step("loud", broken, input="/draft"),
            ],
        )
        result = asyncio.run(flow.run("write", run_id=RUN_ID))

    stops = [
        (
            record_event(record),
            record.levelno,
            record.__dict__.get("reason"),
            record.__dict__.get("step"),
        )
        for record in records
        if record_event(record) in ("run_stopped", "step_failed")
    ]
    assert result.reason == "step_failed"
    assert stops == [
        ("run_stopped", logging.WARNING, "step_failed", None),
        ("step_failed", logging.INFO, None, "loud"),
    ]


def test_workflow_traces_one_tree_and_logs_the_failed_step() -> None:
    tracer, exporter = recording_tracer()

    with drafting() as fake, captured_logs() as records:
        flow = Workflow(
            "flow",
            [
                agent_step("draft", writer(fake), output="/draft/text"),
                tool_step("loud", broken, input="/draft"),
            ],
            tracer=tracer,
            capture_content=True,
        )
        result = asyncio.run(flow.run("write", run_id=RUN_ID, tenant="acme"))
    spans = exporter.get_finished_spans()

    root = span_named(spans, "invoke_workflow flow")
    draft_step = span_named(spans, "execute_tool writer")
    child = span_named(spans, "invoke_agent writer")
    loud_step = span_named(spans, "execute_tool broken")
    assert result.reason == "step_failed"
    assert root.parent is None
    assert [draft_step.parent, loud_step.parent] == [root.context, root.context]
    assert child.parent == draft_step.context
    assert [
        dict(span.attributes or {}).get(WORKFLOW_STEP)
        for span in (draft_step, loud_step)
    ] == ["draft", "loud"]
    assert {dict(span.attributes or {}).get(TENANT_ATTRIBUTE) for span in spans} == {
        "acme"
    }
    [failed] = [record for record in records if record_event(record) == "step_failed"]
    assert failed.levelno == logging.INFO
    assert (
        failed.__dict__["run_id"],
        failed.__dict__["tenant"],
        failed.__dict__["step"],
    ) == (
        RUN_ID,
        "acme",
        "loud",
    )
