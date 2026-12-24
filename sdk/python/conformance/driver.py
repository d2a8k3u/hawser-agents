import asyncio
import json
from collections import Counter, deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from enum import Enum
from pathlib import Path, PurePath, PurePosixPath
from typing import TypeGuard

from hawser_agents._native import Run, call_json

CONFORMANCE_DIR = Path(__file__).resolve().parents[3] / "conformance"
SCENARIO_FILE_PATTERN = "*.json"


def scenario_names(suite_dir: Path) -> tuple[str, ...]:
    scenarios_dir = suite_dir / "scenarios"
    names = tuple(
        sorted(path.stem for path in scenarios_dir.glob(SCENARIO_FILE_PATTERN))
    )
    if not names:
        raise FileNotFoundError(f"no scenarios in {scenarios_dir}")
    return names


CORE_DIR = CONFORMANCE_DIR / "core"
SCENARIO_NAMES = scenario_names(CORE_DIR)
PROVIDERS_DIR = CONFORMANCE_DIR / "providers"
PROVIDER_SCENARIO_NAMES = scenario_names(PROVIDERS_DIR)
PROVIDER_FIXTURES_DIR = PROVIDERS_DIR / "provider"
GOVERNANCE_DIR = CONFORMANCE_DIR / "governance"
GOVERNANCE_SCENARIO_NAMES = scenario_names(GOVERNANCE_DIR)
COMPOSITION_DIR = CONFORMANCE_DIR / "composition"
COMPOSITION_SCENARIO_NAMES = scenario_names(COMPOSITION_DIR)
DRIFT_DIR = CONFORMANCE_DIR / "drift"
DRIFT_SCENARIO_NAMES = scenario_names(DRIFT_DIR)
RUN_GOLDEN_SUFFIX = ".jsonl"

COMPLETED = "completed"
STOPPED = "stopped"
SUSPENDED = "suspended"
TERMINAL_STATUSES = (COMPLETED, STOPPED, SUSPENDED)
TEXT_DELTA_ITEM = "text_delta"
ENTRIES_WITH_REASON = ("run_stopped", "run_suspended")
CONTINUE: dict[str, object] = {"type": "continue"}
JOURNAL_VERSION_1 = 1
JOURNAL_VERSION_2 = 2
U32_MAX = 2**32 - 1
U64_MAX = 2**64 - 1

SCENARIO_FIELDS = frozenset(
    {"approvals", "crash_after_tool", "expect", "model", "result_order", "start"}
)
PROVIDER_SCENARIO_FIELDS = SCENARIO_FIELDS | {"now_ms", "random"}
GOVERNANCE_SCENARIO_FIELDS = PROVIDER_SCENARIO_FIELDS | {
    "agent_file",
    "close",
    "session",
    "tool_outputs",
}
COMPOSITION_SCENARIO_FIELDS = GOVERNANCE_SCENARIO_FIELDS | {
    "agents_model",
    "crash_after_entries",
    "memory",
}
DRIFT_SCENARIO_FIELDS = GOVERNANCE_SCENARIO_FIELDS | {"recorded_runtime"}
MEMORY_FIELDS = frozenset({"hits"})
MEMORY_HIT_FIELDS = frozenset({"id", "metadata", "score", "text"})
APPROVAL_FIELDS = frozenset({"approved", "reason"})
GOVERNANCE_APPROVAL_FIELDS = APPROVAL_FIELDS | {"actor"}
CLOSE_FIELDS = frozenset({"actor"})
TOOL_OUTPUT_FIELDS = frozenset({"error", "output"})
EXPECT_FIELDS = frozenset({"output", "tool_invocations"})
STATUS_EXPECT_FIELDS = EXPECT_FIELDS | {"reason", "status"}
HTTP_FIELDS = frozenset({"body", "body_file", "headers", "status"})
STREAM_FIELDS = frozenset({"batches", "headers", "status"})
STREAM_EVENT_FIELDS = frozenset({"data", "event"})
AGENT_FILE_FIELDS = frozenset({"format", "path"})
WORKFLOW_AGENT_FILE_FIELDS = AGENT_FILE_FIELDS | {"workflow"}
AGENT_FILE_FORMATS = ("json", "yaml")
AGENT_FILES_DIR = "agents"
NOT_FILE_NAMES = frozenset({"", ".", ".."})

AGENT_KEYS = (
    "instructions",
    "mcp_servers",
    "model",
    "name",
    "permissions",
    "as_tools",
    "handoffs",
    "memory",
)
RUNTIME_KEYS = ("budgets", "fallback", "models", "retry", "trim_margin_pct")
SYSTEM_KEYS = ("agent", "agents", "mcp_servers", "tools", "workflow")
SDK_DEFAULT_INSTRUCTIONS = ""
SDK_DEFAULT_MEMORY_NAMESPACE = "default"
SDK_DEFAULT_AS_TOOL_PARAMETERS: dict[str, object] = {
    "type": "object",
    "properties": {"input": {"type": "string"}},
    "required": ["input"],
    "additionalProperties": False,
}

MAX_INPUTS_PER_RUN = 10_000
MAX_HANDOFF_HOPS = 8
HANDOFF = "handoff"
CLOSED = "closed"
APPROVAL_REQUEST = "approval_request"
SPENT_COUNTERS = ("model_calls", "steps", "tokens")


class ShapeError(ValueError):
    pass


class ScenarioError(Exception):
    pass


class CoreError(Exception):
    def __init__(self, kind: str, message: str, seq: int | None) -> None:
        super().__init__(f"core error {kind} at seq {seq}: {message}")
        self.kind = kind
        self.seq = seq


@dataclass(frozen=True)
class Approval:
    approved: bool
    reason: str | None
    actor: str | None


@dataclass(frozen=True)
class Close:
    actor: str | None


@dataclass(frozen=True)
class AgentFile:
    format: str
    text: str
    workflow: str | None = None


@dataclass(frozen=True)
class AgentFiles:
    suite_dir: Path
    fields: frozenset[str]


GOVERNANCE_AGENT_FILES = AgentFiles(GOVERNANCE_DIR, AGENT_FILE_FIELDS)
COMPOSITION_AGENT_FILES = AgentFiles(COMPOSITION_DIR, WORKFLOW_AGENT_FILE_FIELDS)


@dataclass(frozen=True)
class MemoryQuery:
    tenant: str
    namespace: str
    query: str


@dataclass(frozen=True)
class Expectation:
    status: str
    reason: str | None
    output: str | None
    tool_invocations: dict[str, int]


@dataclass(frozen=True)
class ModelEntry:
    reply: dict[str, object]
    stream_batches: tuple[list[object], ...] = ()


ToolResult = dict[str, object]


@dataclass(frozen=True)
class Scenario:
    name: str
    start: dict[str, object]
    model: list[ModelEntry]
    approvals: dict[str, Approval]
    result_order: list[str]
    crash_after_tool: str | None
    session: dict[str, object] | None
    tool_outputs: dict[str, ToolResult]
    close: Close | None
    agent_file: AgentFile | None
    resumes_journal_version_1: bool
    expect: Expectation
    agents_model: dict[str, list[ModelEntry]] = field(default_factory=dict)
    memory_hits: dict[MemoryQuery, list[object]] = field(default_factory=dict)
    crash_after_entries: dict[str, int] = field(default_factory=dict)

    def replies(self, agent: str) -> list[ModelEntry]:
        if _root_agent(self.start) == agent:
            return self.model
        return self.agents_model.get(agent, [])

    @classmethod
    def load(cls, name: str) -> "Scenario":
        path = CORE_DIR / "scenarios" / f"{name}.json"
        return cls.parse(name, path.read_text(encoding="utf-8"))

    @classmethod
    def load_providers(cls, name: str) -> "Scenario":
        path = PROVIDERS_DIR / "scenarios" / f"{name}.json"
        return cls.parse_providers(name, path.read_text(encoding="utf-8"))

    @classmethod
    def load_governance(cls, name: str) -> "Scenario":
        path = GOVERNANCE_DIR / "scenarios" / f"{name}.json"
        return cls.parse_governance(name, path.read_text(encoding="utf-8"))

    @classmethod
    def load_composition(cls, name: str) -> "Scenario":
        path = COMPOSITION_DIR / "scenarios" / f"{name}.json"
        return cls.parse_composition(name, path.read_text(encoding="utf-8"))

    @classmethod
    def load_drift(cls, name: str) -> "Scenario":
        path = DRIFT_DIR / "scenarios" / f"{name}.json"
        return cls.parse_drift(name, path.read_text(encoding="utf-8"))

    @classmethod
    def parse(cls, name: str, text: str) -> "Scenario":
        root = _object(json.loads(text), name)
        _only_fields(root, SCENARIO_FIELDS, name)
        model = _array(_required(root, "model", name), f"{name}.model")
        return cls._from_root(
            name,
            root,
            model=[ModelEntry({"response": entry}) for entry in model],
            expect=_expectation(_required(root, "expect", name), f"{name}.expect"),
            approval_fields=APPROVAL_FIELDS,
            resumes_journal_version_1=False,
        )

    @classmethod
    def parse_providers(cls, name: str, text: str) -> "Scenario":
        root = _object(json.loads(text), name)
        _only_fields(root, PROVIDER_SCENARIO_FIELDS, name)
        return cls._from_root(
            name,
            root,
            model=_host_model(root, name, _provider_model_entry),
            expect=_status_expectation(
                _required(root, "expect", name), f"{name}.expect"
            ),
            approval_fields=APPROVAL_FIELDS,
            resumes_journal_version_1=False,
        )

    @classmethod
    def parse_governance(cls, name: str, text: str) -> "Scenario":
        root = _object(json.loads(text), name)
        _only_fields(root, GOVERNANCE_SCENARIO_FIELDS, name)
        return cls._journal_version_1(name, root)

    @classmethod
    def parse_drift(cls, name: str, text: str) -> "Scenario":
        root = _object(json.loads(text), name)
        _only_fields(root, DRIFT_SCENARIO_FIELDS, name)
        _object(_required(root, "recorded_runtime", name), f"{name}.recorded_runtime")
        return cls._journal_version_1(name, root)

    @classmethod
    def _journal_version_1(cls, name: str, root: dict[str, object]) -> "Scenario":
        _journal_version(root, JOURNAL_VERSION_1, name)
        return cls._from_root(
            name,
            root,
            model=_host_model(root, name, _streaming_model_entry),
            expect=_status_expectation(
                _required(root, "expect", name), f"{name}.expect"
            ),
            approval_fields=GOVERNANCE_APPROVAL_FIELDS,
            resumes_journal_version_1=True,
        )

    @classmethod
    def parse_composition(cls, name: str, text: str) -> "Scenario":
        root = _object(json.loads(text), name)
        _only_fields(root, COMPOSITION_SCENARIO_FIELDS, name)
        start = _journal_version(root, JOURNAL_VERSION_2, name)
        scenario = cls._from_root(
            name,
            root,
            model=_host_model(root, name, _streaming_model_entry),
            expect=_status_expectation(
                _required(root, "expect", name), f"{name}.expect"
            ),
            approval_fields=GOVERNANCE_APPROVAL_FIELDS,
            resumes_journal_version_1=False,
            agent_files=COMPOSITION_AGENT_FILES,
        )
        return replace(
            scenario,
            agents_model=_agents_model(root, start, name),
            memory_hits=_memory_hits(
                root.get("memory", {"hits": {}}), f"{name}.memory"
            ),
            crash_after_entries=_crash_after_entries(
                root.get("crash_after_entries", {}), f"{name}.crash_after_entries"
            ),
        )

    @classmethod
    def _from_root(
        cls,
        name: str,
        root: dict[str, object],
        *,
        model: list[ModelEntry],
        expect: Expectation,
        approval_fields: frozenset[str],
        resumes_journal_version_1: bool,
        agent_files: "AgentFiles" = GOVERNANCE_AGENT_FILES,
    ) -> "Scenario":
        approvals = _object(root.get("approvals", {}), f"{name}.approvals")
        result_order = _array(root.get("result_order", []), f"{name}.result_order")
        crash_after_tool = root.get("crash_after_tool")
        session = root.get("session")
        tool_outputs = _object(root.get("tool_outputs", {}), f"{name}.tool_outputs")
        return cls(
            name=name,
            start=_object(_required(root, "start", name), f"{name}.start"),
            model=model,
            approvals={
                call_id: _approval(
                    approval, approval_fields, f"{name}.approvals.{call_id}"
                )
                for call_id, approval in approvals.items()
            },
            result_order=[
                _string(call_id, f"{name}.result_order[{index}]")
                for index, call_id in enumerate(result_order)
            ],
            crash_after_tool=None
            if crash_after_tool is None
            else _string(crash_after_tool, f"{name}.crash_after_tool"),
            session=None if session is None else _object(session, f"{name}.session"),
            tool_outputs={
                call_id: _tool_output(scripted, f"{name}.tool_outputs.{call_id}")
                for call_id, scripted in tool_outputs.items()
            },
            close=_close(root["close"], f"{name}.close") if "close" in root else None,
            agent_file=_agent_file(
                root["agent_file"], agent_files, f"{name}.agent_file"
            )
            if "agent_file" in root
            else None,
            resumes_journal_version_1=resumes_journal_version_1,
            expect=expect,
        )


def golden_path(name: str) -> Path:
    return CORE_DIR / "golden" / f"{name}.jsonl"


def providers_golden_path(name: str) -> Path:
    return PROVIDERS_DIR / "golden" / f"{name}.jsonl"


def governance_golden_path(name: str) -> Path:
    return GOVERNANCE_DIR / "golden" / f"{name}.jsonl"


def drift_golden_path(name: str) -> Path:
    return DRIFT_DIR / "golden" / f"{name}.jsonl"


def composition_golden_dir(name: str) -> Path:
    return COMPOSITION_DIR / "golden" / name


def composition_goldens(name: str) -> dict[str, str]:
    return {
        _golden_run_id(path): path.read_bytes().decode("utf-8")
        for path in composition_golden_dir(name).iterdir()
    }


def _golden_run_id(path: Path) -> str:
    return path.stem if path.suffix == RUN_GOLDEN_SUFFIX else path.name


@dataclass(frozen=True)
class Drive:
    journal: list[str]
    invocations: dict[str, list[str]]
    status: str
    deltas: list[str]

    def output(self) -> str | None:
        return self._last_entry_field(("run_completed",), "output")

    def reason(self) -> str | None:
        return self._last_entry_field(ENTRIES_WITH_REASON, "reason")

    def _last_entry_field(self, entry_types: tuple[str, ...], field: str) -> str | None:
        if not self.journal:
            return None
        last = _object(json.loads(self.journal[-1]), "journal[-1]")
        value = last.get(field)
        if last.get("type") not in entry_types or not isinstance(value, str):
            return None
        return value

    def golden(self) -> str:
        return "".join(f"{entry}\n" for entry in self.journal)


@dataclass(frozen=True)
class ToolCall:
    tool: str
    arguments: dict[str, object]
    key: str


class ToolFailure(Exception):
    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


Tool = Callable[[ToolCall], Awaitable[object]]
Approver = Callable[[str, Approval], Awaitable[Approval]]


async def fixture_tool(call: ToolCall) -> object:
    if call.tool == "add":
        return _add(call.arguments)
    if call.tool == "echo":
        return _echo(call.arguments)
    if call.tool == "fail":
        raise ToolFailure(_fail_message(call.arguments))
    raise ToolFailure(f"no fixture tool named {call.tool}")


async def approve_as_scenario(call_id: str, approval: Approval) -> Approval:
    return approval


async def drive_scenario(
    scenario: Scenario,
    *,
    tool: Tool = fixture_tool,
    approver: Approver = approve_as_scenario,
    latency_s: float = 0.0,
) -> Drive:
    driver = _Driver(scenario, tool, approver, latency_s)
    return await driver.finish(driver.submit(_start_input(scenario)))


async def drive_resumed(
    scenario: Scenario, journal: list[str], *, tool: Tool = fixture_tool
) -> Drive:
    driver = _Driver(scenario, tool, approve_as_scenario, 0.0)
    driver.record(journal)
    return await driver.finish(driver.resume())


@dataclass(frozen=True)
class Output:
    effects: list[dict[str, object]]
    status: str
    delta: str | None = None
    result: dict[str, object] | None = None

    def halted(self) -> bool:
        return self.status == SUSPENDED and not self.effects


@dataclass(frozen=True)
class _Call:
    seq: int
    call_id: str
    tool: str
    arguments: dict[str, object]
    key: str
    mcp: bool


class _Driver:
    def __init__(
        self, scenario: Scenario, tool: Tool, approver: Approver, latency_s: float
    ) -> None:
        self._scenario = scenario
        self._tool = tool
        self._approver = approver
        self._latency_s = latency_s
        self._run = Run()
        self._crash_after_tool = scenario.crash_after_tool
        self._close = scenario.close
        self._model_called_seqs: list[int] = []
        self.journal: list[str] = []
        self.invocations: dict[str, list[str]] = {}
        self.deltas: list[str] = []

    async def finish(self, output: Output) -> Drive:
        while output.status not in (COMPLETED, STOPPED):
            if output.halted():
                halted_input = self._after_halt()
                if halted_input is None:
                    break
                output = self.submit(halted_input)
            elif output.effects:
                output = await self.round(output.effects)
            else:
                raise ShapeError(
                    f"run is {output.status} and has no outstanding effect"
                )
        return Drive(
            journal=self.journal,
            invocations=self.invocations,
            status=output.status,
            deltas=self.deltas,
        )

    def _after_halt(self) -> dict[str, object] | None:
        if self.model_entries_left():
            return CONTINUE
        close, self._close = self._close, None
        return None if close is None else _close_input(close)

    async def round(self, effects: list[dict[str, object]]) -> Output:
        calls = [
            _tool_call(effect)
            for effect in effects
            if effect.get("type") == "tool_call"
        ]
        scripted = [_scripted_outcome(self._scenario, call) for call in calls]
        _record_invocations(self.invocations, calls)
        outcomes = await asyncio.gather(
            *(self._invoke(call, script) for call, script in zip(calls, scripted))
        )
        if any(call.call_id == self._crash_after_tool for call in calls):
            self._crash_after_tool = None
            self._run = Run()
            return self.resume()
        results = iter(
            _in_result_order(self._scenario.result_order, list(zip(calls, outcomes)))
        )
        next_effects: list[dict[str, object]] = []
        status = ""
        for effect in effects:
            effect_type = _string(effect.get("type"), "effect.type")
            if effect_type == "tool_call":
                call, outcome = next(results)
                submitted = {"type": "tool_result", "effect": call.seq, **outcome}
            elif effect_type == "model_call":
                submitted = await self._model_result(effect)
            elif effect_type == "approval_request":
                submitted = await self._approval(effect)
            elif effect_type == "tool_interrupted":
                submitted = {
                    "type": "tool_interrupted",
                    "effect": seq_of(effect, "tool_interrupted"),
                }
            else:
                raise ShapeError(f"unknown effect type {effect_type}")
            output = self.submit(submitted)
            next_effects.extend(output.effects)
            status = output.status
        return Output(effects=next_effects, status=status)

    def model_entries_left(self) -> bool:
        return len(self._model_called_seqs) < len(self._scenario.model)

    def resume(self) -> Output:
        submitted: dict[str, object] = {"type": "resume", "journal": self.journal}
        if self._scenario.resumes_journal_version_1:
            submitted["v"] = JOURNAL_VERSION_1
        return self.submit(_with_session(submitted, self._scenario.session))

    def submit(self, submitted: object) -> Output:
        doc = self._run.handle(json.dumps(submitted, ensure_ascii=False))
        entries, output = parse_output(doc)
        self.record(entries)
        if output.delta is not None:
            self.deltas.append(output.delta)
        return output

    def record(self, entries: list[str]) -> None:
        for entry in entries:
            parsed = _object(json.loads(entry), "journal entry")
            if parsed.get("type") == "model_called":
                self._model_called_seqs.append(seq_of(parsed, "journal entry"))
            self.journal.append(entry)

    async def _invoke(self, call: _Call, scripted: ToolResult | None) -> ToolResult:
        await asyncio.sleep(self._latency_s)
        return await _tool_outcome(self._tool, call, scripted)

    async def _model_result(self, effect: dict[str, object]) -> dict[str, object]:
        seq = seq_of(effect, "model_call")
        index = sum(1 for called in self._model_called_seqs if called < seq)
        if index >= len(self._scenario.model):
            raise ScenarioError(f"model[{index}] is missing")
        entry = self._scenario.model[index]
        await asyncio.sleep(self._latency_s)
        for batch in entry.stream_batches:
            streamed = self.submit(
                {"type": "model_stream", "effect": seq, "events": batch}
            )
            if streamed.effects:
                raise ShapeError(f"model_stream for effect {seq} emitted effects")
        return {"type": "model_result", "effect": seq, **entry.reply}

    async def _approval(self, effect: dict[str, object]) -> dict[str, object]:
        seq = seq_of(effect, "approval_request")
        call_id = _string(effect.get("call_id"), "approval_request.call_id")
        if call_id not in self._scenario.approvals:
            raise ScenarioError(f"approvals.{call_id} is missing")
        decision = await self._approver(call_id, self._scenario.approvals[call_id])
        return _approval_input(seq, decision)


def _approval_input(seq: int, decision: Approval) -> dict[str, object]:
    submitted: dict[str, object] = {
        "type": "approval",
        "effect": seq,
        "approved": decision.approved,
    }
    if decision.reason is not None:
        submitted["reason"] = decision.reason
    if decision.actor is not None:
        submitted["actor"] = decision.actor
    return submitted


def _record_invocations(invocations: dict[str, list[str]], calls: list[_Call]) -> None:
    for call in calls:
        invocations.setdefault(call.call_id, []).append(call.key)


def _scripted_outcome(scenario: Scenario, call: _Call) -> ToolResult | None:
    scripted = scenario.tool_outputs.get(call.call_id)
    if scripted is None and call.mcp:
        raise ScenarioError(
            f"tool_outputs.{call.call_id} is missing for MCP tool {call.tool}"
        )
    return scripted


async def _tool_outcome(
    tool: Tool, call: _Call, scripted: ToolResult | None
) -> ToolResult:
    if scripted is not None:
        return scripted
    try:
        output = await tool(ToolCall(call.tool, call.arguments, call.key))
    except ToolFailure as failure:
        return _tool_error(failure.message)
    return {"output": output}


def _in_result_order(
    order: list[str], results: list[tuple[_Call, ToolResult]]
) -> list[tuple[_Call, ToolResult]]:
    listed = sum(1 for call, _ in results if call.call_id in order)
    if listed == 0:
        return results
    if listed != len(results):
        raise ScenarioError("result_order must list every tool call of a round or none")
    return sorted(results, key=lambda result: order.index(result[0].call_id))


@dataclass
class Replies:
    given: dict[tuple[str, int], int] = field(default_factory=dict)
    next_index: dict[str, int] = field(default_factory=dict)

    def index(self, run_id: str, ordinal: int, agent: str) -> int:
        key = (run_id, ordinal)
        if key not in self.given:
            self.given[key] = self.next_index.get(agent, 0)
            self.next_index[agent] = self.given[key] + 1
        return self.given[key]

    def copy(self) -> "Replies":
        return Replies(dict(self.given), dict(self.next_index))


@dataclass(frozen=True)
class TreeDrive:
    outcome: Drive
    runs: dict[str, list[str]]
    appended: list[str]
    replies: Replies
    peak_children_in_flight: int
    crashes: int

    def goldens(self) -> dict[str, str]:
        return {
            run_id: "".join(f"{entry}\n" for entry in journal)
            for run_id, journal in self.runs.items()
        }

    def journals_after(self, appended: list[str]) -> dict[str, list[str]]:
        return {
            run_id: self.runs[run_id][:length]
            for run_id, length in Counter(appended).items()
        }


async def drive_tree(scenario: Scenario, *, tool: Tool = fixture_tool) -> TreeDrive:
    tree = _Tree(scenario, tool, runs={}, appended=[], replies=Replies())
    return await tree.drive(_Begin.START)


async def drive_tree_from(
    scenario: Scenario,
    recorded: TreeDrive,
    entries: int,
    *,
    tool: Tool = fixture_tool,
) -> TreeDrive:
    if not 0 <= entries <= len(recorded.appended):
        raise ScenarioError(
            f"the recorded drive appended {len(recorded.appended)} entries, "
            f"not {entries}"
        )
    appended = recorded.appended[:entries]
    tree = _Tree(
        scenario,
        tool,
        runs=recorded.journals_after(appended),
        appended=appended,
        replies=recorded.replies.copy(),
    )
    return await tree.drive(_Begin.RESUME)


class _Begin(Enum):
    START = "start"
    RESUME = "resume"


class _Follow(Enum):
    RESUME = "resume"
    CLOSE = "close"


class _Crash(Exception):
    pass


@dataclass
class _Node:
    run: Run
    run_id: str
    agent: str
    approvals: list[dict[str, object]] = field(default_factory=list)
    handoff: "_Opened | None" = None


@dataclass(frozen=True)
class _Opened:
    node: _Node
    output: Output


@dataclass(frozen=True)
class _Outcome:
    node: _Node
    output: Output
    chain: list[str]
    spent: dict[str, object] | None


class _Tree:
    def __init__(
        self,
        scenario: Scenario,
        tool: Tool,
        *,
        runs: dict[str, list[str]],
        appended: list[str],
        replies: Replies,
    ) -> None:
        self._scenario = scenario
        self._tool = tool
        self._root_start = (
            scenario.start
            if scenario.agent_file is None
            else start_from_file(scenario.start, scenario.agent_file)
        )
        self._root_id = _string(self._root_start.get("run_id"), "start.run_id")
        self._runs = runs
        self._appended = appended
        self._replies = replies
        self._inputs: dict[str, int] = {}
        self._crash_points = dict(scenario.crash_after_entries)
        self._crashes = 0
        self._decided: set[tuple[str, str]] = set()
        self._close = scenario.close
        self._invocations: dict[str, list[str]] = {}
        self._peak_children_in_flight = 0

    async def drive(self, begin: _Begin) -> TreeDrive:
        while True:
            try:
                outcome = await self._settle_tree(begin)
            except _Crash:
                begin = _Begin.RESUME
                continue
            return self._finish(outcome)

    def _finish(self, outcome: _Outcome) -> TreeDrive:
        return TreeDrive(
            outcome=Drive(
                journal=list(self._runs[outcome.node.run_id]),
                invocations=self._invocations,
                status=outcome.output.status,
                deltas=[],
            ),
            runs=self._runs,
            appended=self._appended,
            replies=self._replies,
            peak_children_in_flight=self._peak_children_in_flight,
            crashes=self._crashes,
        )

    async def _settle_tree(self, begin: _Begin) -> _Outcome:
        if begin is _Begin.START:
            root = self._create(self._root_id, self._root_start)
            outcome = await self._through_handoffs(root, _Follow.RESUME)
        else:
            outcome = await self._resume_tree()
        while outcome.output.status == SUSPENDED:
            pending = self._decidable(
                outcome.node.run_id, outcome.node.approvals, outcome.output.result
            )
            if pending is not None:
                outcome = await self._approve_still_requested(*pending)
            elif self._close is not None:
                close, self._close = self._close, None
                output = self._submit(outcome.node, _close_input(close))
                opened = _Opened(outcome.node, output)
                outcome = await self._through_handoffs(opened, _Follow.CLOSE)
            else:
                break
        return outcome

    async def _resume_tree(self) -> _Outcome:
        pending = self._decidable_after_replay()
        if pending is not None:
            outcome = await self._approve(*pending)
            if outcome is not None:
                return outcome
        root = self._open(self._root_id)
        return await self._through_handoffs(root, _Follow.RESUME)

    def _decidable_after_replay(self) -> tuple[str, str] | None:
        opened = self._open(self._root_id)
        for _ in range(MAX_HANDOFF_HOPS + 1):
            target = _handed_off_to(opened.output.result)
            if target is None:
                if opened.output.status != SUSPENDED:
                    return None
                requests = [
                    effect
                    for effect in opened.output.effects
                    if effect.get("type") == APPROVAL_REQUEST
                ]
                return self._decidable(
                    opened.node.run_id, requests, opened.output.result
                )
            opened = self._open_target(
                opened.node.run_id, opened.output.result, target, _Follow.RESUME
            )
        raise ShapeError(
            f"run {self._root_id} hands off beyond {MAX_HANDOFF_HOPS} hops"
        )

    def _decidable(
        self,
        run_id: str,
        requests: list[dict[str, object]],
        result: dict[str, object] | None,
    ) -> tuple[str, str] | None:
        pending = [
            (run_id, _string(request.get("call_id"), "approval_request.call_id"))
            for request in requests
        ]
        pending.extend(
            (
                _string(approval.get("run_id"), "children[].approvals[].run_id"),
                _string(approval.get("call_id"), "children[].approvals[].call_id"),
            )
            for approval in _child_approvals(result)
        )
        for holder, call_id in pending:
            if (holder, call_id) not in self._decided and (
                call_id in self._scenario.approvals
            ):
                return holder, call_id
        return None

    async def _approve_still_requested(self, holder: str, call_id: str) -> _Outcome:
        outcome = await self._approve(holder, call_id)
        if outcome is None:
            raise ShapeError(
                f"run {holder} no longer requests the approval of call {call_id}"
            )
        return outcome

    async def _approve(self, holder: str, call_id: str) -> _Outcome | None:
        self._decided.add((holder, call_id))
        opened = self._open(holder)
        effects = list(opened.output.effects)
        position = next(
            (
                index
                for index, effect in enumerate(effects)
                if effect.get("type") == APPROVAL_REQUEST
                and effect.get("call_id") == call_id
            ),
            None,
        )
        if position is None:
            return None
        request = effects.pop(position)
        decided = self._submit(
            opened.node,
            _approval_input(
                seq_of(request, APPROVAL_REQUEST),
                self._scenario.approvals[call_id],
            ),
        )
        output = replace(decided, effects=effects + decided.effects)
        outcome = await self._through_handoffs(
            _Opened(opened.node, output), _Follow.RESUME
        )
        if holder == self._root_id:
            return outcome
        root = self._open(self._root_id)
        return await self._through_handoffs(root, _Follow.RESUME)

    async def _through_handoffs(self, opened: _Opened, follow: _Follow) -> _Outcome:
        settled = await self._settle(opened)
        chain: list[str] = []
        spent = [_spent_of(settled.output.result)]
        while (target := _handed_off_to(settled.output.result)) is not None:
            node = settled.node
            if len(chain) == MAX_HANDOFF_HOPS:
                raise ShapeError(
                    f"run {node.run_id} hands off beyond {MAX_HANDOFF_HOPS} hops"
                )
            handed, node.handoff = node.handoff, None
            if handed is None:
                handed = self._open_target(
                    node.run_id, settled.output.result, target, follow
                )
            chain.append(target)
            settled = await self._settle(handed)
            spent.append(_spent_of(settled.output.result))
        return _Outcome(settled.node, settled.output, chain, _summed_spent(spent))

    def _open_target(
        self,
        source: str,
        source_result: dict[str, object] | None,
        target: str,
        follow: _Follow,
    ) -> _Opened:
        self._check_link(target, source, _child_effect(source_result, target))
        opened = self._open(target)
        return opened if follow is _Follow.RESUME else self._closing(opened)

    async def _settle(self, opened: _Opened) -> _Opened:
        node, output = opened.node, opened.output
        while True:
            node.approvals.extend(
                effect
                for effect in output.effects
                if effect.get("type") == APPROVAL_REQUEST
            )
            work = [
                effect
                for effect in output.effects
                if effect.get("type") != APPROVAL_REQUEST
            ]
            if not work:
                if output.status not in TERMINAL_STATUSES:
                    raise ShapeError(
                        f"run {node.run_id} is {output.status} "
                        "and has no outstanding effect"
                    )
                return _Opened(node, replace(output, effects=[]))
            output = await self._round(node, work, output.result)

    async def _round(
        self,
        node: _Node,
        effects: list[dict[str, object]],
        result: dict[str, object] | None,
    ) -> Output:
        tool_effects = [
            effect for effect in effects if effect.get("type") == "tool_call"
        ]
        calls = [_tool_call(effect) for effect in tool_effects]
        scripted = [
            self._memory_outcome(_object(effect["memory"], "tool_call.memory"), call)
            if "memory" in effect
            else _scripted_outcome(self._scenario, call)
            for effect, call in zip(tool_effects, calls)
        ]
        _record_invocations(self._invocations, calls)
        outcomes = await asyncio.gather(
            *(
                _tool_outcome(self._tool, call, script)
                for call, script in zip(calls, scripted)
            )
        )
        results = iter(
            _in_result_order(self._scenario.result_order, list(zip(calls, outcomes)))
        )
        closing = _closed_children(effects)
        self._peak_children_in_flight = max(
            self._peak_children_in_flight, _children_in_flight(effects, closing)
        )
        next_effects: list[dict[str, object]] = []
        status = ""
        next_result: dict[str, object] | None = None
        for effect in effects:
            effect_type = _string(effect.get("type"), "effect.type")
            if effect_type == "tool_call":
                call, outcome = next(results)
                submitted = {"type": "tool_result", "effect": call.seq, **outcome}
            elif effect_type == "model_call":
                submitted = self._model_reply(node, effect)
            elif effect_type == "child_run":
                if _string(effect.get("run_id"), "child_run.run_id") in closing:
                    continue
                submitted = await self._child(node, effect)
            elif effect_type == "close_child":
                submitted = await self._close_child(node.run_id, effect, result)
            else:
                raise ShapeError(f"unknown effect type {effect_type}")
            output = self._submit(node, submitted)
            closing |= _closed_children(output.effects)
            next_effects.extend(output.effects)
            status = output.status
            next_result = output.result
        return Output(effects=next_effects, status=status, result=next_result)

    async def _child(
        self, parent: _Node, effect: dict[str, object]
    ) -> dict[str, object]:
        seq = seq_of(effect, "child_run")
        run_id = _string(effect.get("run_id"), "child_run.run_id")
        if run_id in self._runs:
            self._check_link(run_id, parent.run_id, seq)
            opened = self._open(run_id)
        else:
            opened = self._create(
                run_id, _object(effect.get("start"), "child_run.start")
            )
        if _string(effect.get("mode"), "child_run.mode") == HANDOFF:
            parent.handoff = opened
            return {"type": "child_created", "effect": seq}
        outcome = await self._through_handoffs(opened, _Follow.RESUME)
        return _child_result(seq, outcome)

    async def _close_child(
        self,
        parent: str,
        effect: dict[str, object],
        result: dict[str, object] | None,
    ) -> dict[str, object]:
        run_id = _string(effect.get("run_id"), "close_child.run_id")
        seq = _child_effect(result, run_id)
        if run_id not in self._runs:
            return _never_started_closed(seq)
        self._check_link(run_id, parent, seq)
        opened = self._closing(self._open(run_id))
        outcome = await self._through_handoffs(opened, _Follow.CLOSE)
        return _child_result(seq, outcome)

    def _closing(self, opened: _Opened) -> _Opened:
        if opened.output.status in (COMPLETED, STOPPED):
            return opened
        output = self._submit(opened.node, _close_input(Close(actor=None)))
        return _Opened(opened.node, output)

    def _create(self, run_id: str, start: dict[str, object]) -> _Opened:
        node = _Node(Run(), run_id, _started_name(start))
        output = self._submit(node, _with_session(start, self._scenario.session))
        return _Opened(node, output)

    def _open(self, run_id: str) -> _Opened:
        node = _Node(Run(), run_id, _started_name(self._started(run_id)))
        resume: dict[str, object] = {
            "type": "resume",
            "v": JOURNAL_VERSION_2,
            "journal": list(self._runs[run_id]),
        }
        output = self._submit(node, _with_session(resume, self._scenario.session))
        return _Opened(node, output)

    def _started(self, run_id: str) -> dict[str, object]:
        journal = self._runs.get(run_id)
        if not journal:
            raise ShapeError(f"run {run_id} is not in the store")
        return _object(json.loads(journal[0]), f"run {run_id} first entry")

    def _check_link(self, run_id: str, parent: str, effect: int) -> None:
        lineage = self._started(run_id).get("lineage")
        if (
            isinstance(lineage, dict)
            and lineage.get("parent") == parent
            and lineage.get("effect") == effect
        ):
            return
        raise ShapeError(
            f"run {run_id} is not the child of {parent} at effect {effect}"
        )

    def _submit(self, node: _Node, submitted: dict[str, object]) -> Output:
        inputs = self._inputs.get(node.run_id, 0) + 1
        self._inputs[node.run_id] = inputs
        if inputs > MAX_INPUTS_PER_RUN:
            raise ScenarioError(
                f"run {node.run_id} needs more than {MAX_INPUTS_PER_RUN} inputs"
            )
        doc = node.run.handle(json.dumps(submitted, ensure_ascii=False))
        entries, output = parse_output(doc)
        journal = self._runs.setdefault(node.run_id, [])
        before = len(journal)
        journal.extend(entries)
        self._appended.extend(node.run_id for _ in entries)
        crash_at = self._crash_points.get(node.run_id)
        if crash_at is not None and before < crash_at <= len(journal):
            del self._crash_points[node.run_id]
            self._crashes += 1
            raise _Crash
        return output

    def _model_reply(self, node: _Node, effect: dict[str, object]) -> dict[str, object]:
        seq = seq_of(effect, "model_call")
        ordinal = self._model_calls_before(node.run_id, seq)
        index = self._replies.index(node.run_id, ordinal, node.agent)
        replies = self._scenario.replies(node.agent)
        if index >= len(replies):
            raise ScenarioError(f"model reply {index} of agent {node.agent} is missing")
        entry = replies[index]
        for batch in entry.stream_batches:
            streamed = self._submit(
                node, {"type": "model_stream", "effect": seq, "events": batch}
            )
            if streamed.effects:
                raise ShapeError(f"model_stream for effect {seq} emitted effects")
        return {"type": "model_result", "effect": seq, **entry.reply}

    def _model_calls_before(self, run_id: str, seq: int) -> int:
        calls = 0
        for line in self._runs[run_id]:
            entry = _object(json.loads(line), "journal entry")
            if (
                entry.get("type") == "model_called"
                and seq_of(entry, "journal entry") < seq
            ):
                calls += 1
        return calls

    def _memory_outcome(self, memory: dict[str, object], call: _Call) -> ToolResult:
        op = _string(memory.get("op"), "tool_call.memory.op")
        if op == "write":
            return {
                "output": {"ids": _array(memory.get("ids"), "tool_call.memory.ids")}
            }
        if op == "search":
            query = MemoryQuery(
                tenant=_string(self._scenario.start.get("tenant"), "start.tenant"),
                namespace=_string(
                    memory.get("namespace"), "tool_call.memory.namespace"
                ),
                query=_string(call.arguments.get("query"), "memory_search.query"),
            )
            return {"output": {"hits": self._scenario.memory_hits.get(query, [])}}
        raise ShapeError(f"unknown memory op {op}")


def _closed_children(effects: list[dict[str, object]]) -> set[str]:
    return {
        _string(effect.get("run_id"), "close_child.run_id")
        for effect in effects
        if effect.get("type") == "close_child"
    }


def _children_in_flight(effects: list[dict[str, object]], closing: set[str]) -> int:
    return sum(
        1
        for effect in effects
        if effect.get("type") == "child_run"
        and _string(effect.get("run_id"), "child_run.run_id") not in closing
    )


def _started_name(start: dict[str, object]) -> str:
    system = start["workflow"] if "workflow" in start else start.get("agent")
    return _string(_object(system, "start system").get("name"), "start system name")


def _handed_off_to(result: dict[str, object] | None) -> str | None:
    if result is None or "handed_off_to" not in result:
        return None
    targets = result["handed_off_to"]
    if not isinstance(targets, list) or len(targets) != 1:
        raise ShapeError("handed_off_to must hold exactly one run id")
    return _string(targets[0], "handed_off_to[0]")


def _children_of(result: dict[str, object] | None) -> list[dict[str, object]]:
    if result is None or "children" not in result:
        return []
    return [
        _object(child, "result.children[]")
        for child in _array(result["children"], "result.children")
    ]


def _child_effect(result: dict[str, object] | None, run_id: str) -> int:
    for child in _children_of(result):
        if child.get("run_id") == run_id:
            return _count(child.get("effect"), "result.children[].effect")
    raise ShapeError(f"result.children does not list run {run_id}")


def _child_approvals(result: dict[str, object] | None) -> list[dict[str, object]]:
    return [
        _object(approval, "result.children[].approvals[]")
        for child in _children_of(result)
        for approval in _array(child.get("approvals"), "result.children[].approvals")
    ]


def _spent_of(result: dict[str, object] | None) -> dict[str, object] | None:
    if result is None or "spent" not in result:
        return None
    return _object(result["spent"], "result.spent")


def _child_result(seq: int, outcome: _Outcome) -> dict[str, object]:
    node, output = outcome.node, outcome.output
    if outcome.spent is None:
        raise ShapeError(f"child run {node.run_id} reports no spent budget")
    submitted: dict[str, object] = {
        "type": "child_result",
        "effect": seq,
        "status": output.status,
        "spent": outcome.spent,
    }
    result = output.result or {}
    if output.status == COMPLETED:
        submitted["output"] = _string(result.get("output"), "result.output")
    elif output.status == STOPPED:
        submitted["code"] = _string(result.get("reason"), "result.reason")
    elif output.status == SUSPENDED:
        approvals: list[dict[str, object]] = [
            {
                "run_id": node.run_id,
                "call_id": _string(request.get("call_id"), "approval_request.call_id"),
            }
            for request in node.approvals
        ]
        approvals.extend(_child_approvals(output.result))
        submitted["approvals"] = approvals
    else:
        raise ShapeError(f"child run {node.run_id} settled as {output.status}")
    if outcome.chain and output.status != SUSPENDED:
        submitted["handed_off_to"] = outcome.chain
    return submitted


def _never_started_closed(seq: int) -> dict[str, object]:
    spent: dict[str, object] = {counter: 0 for counter in SPENT_COUNTERS}
    spent["tools"] = {}
    return {
        "type": "child_result",
        "effect": seq,
        "status": STOPPED,
        "code": CLOSED,
        "spent": spent,
    }


def _summed_spent(spent: list[dict[str, object] | None]) -> dict[str, object] | None:
    present = [counters for counters in spent if counters is not None]
    if not present:
        return None
    summed: dict[str, object] = {
        counter: sum(
            _count(counters.get(counter), f"spent.{counter}") for counters in present
        )
        for counter in SPENT_COUNTERS
    }
    tools: dict[str, int] = {}
    for counters in present:
        for tool, calls in _object(counters.get("tools"), "spent.tools").items():
            tools[tool] = tools.get(tool, 0) + _count(calls, f"spent.tools.{tool}")
    summed["tools"] = tools
    return summed


def _start_input(scenario: Scenario) -> dict[str, object]:
    start = dict(scenario.start)
    if scenario.agent_file is not None:
        host_agent = _object(start.get("agent"), "start.agent")
        start["agent"] = _agent_from_file(host_agent, scenario.agent_file)
    return _with_session(start, scenario.session)


def _with_session(
    submitted: dict[str, object], session: dict[str, object] | None
) -> dict[str, object]:
    return submitted if session is None else {**submitted, "session": session}


def _close_input(close: Close) -> dict[str, object]:
    submitted: dict[str, object] = {"type": "close"}
    if close.actor is not None:
        submitted["actor"] = close.actor
    return submitted


def _tool_call(effect: dict[str, object]) -> _Call:
    return _Call(
        seq=seq_of(effect, "tool_call"),
        call_id=_string(effect.get("call_id"), "tool_call.call_id"),
        tool=_string(effect.get("tool"), "tool_call.tool"),
        arguments=_object(effect.get("arguments"), "tool_call.arguments"),
        key=_string(effect.get("key"), "tool_call.key"),
        mcp="mcp" in effect,
    )


def _tool_error(message: str) -> ToolResult:
    return {"error": {"message": message}}


def _agent_from_file(
    host_agent: dict[str, object], agent_file: AgentFile
) -> dict[str, object]:
    catalog = _Catalog()
    catalog.add_tools(host_agent.get("tools"))
    catalog.add_servers(host_agent)
    return _agent_doc(catalog, _load_agent_file(agent_file, catalog))


def start_from_file(
    code_start: dict[str, object], agent_file: AgentFile
) -> dict[str, object]:
    catalog = _Catalog.of_system(code_start)
    loaded = _load_agent_file(agent_file, catalog)
    start = {key: value for key, value in code_start.items() if key not in SYSTEM_KEYS}
    if agent_file.workflow is None:
        return {**start, **_agent_system(catalog, loaded)}
    return {**start, **_workflow_system(catalog, loaded, agent_file.workflow)}


def _agent_system(catalog: "_Catalog", loaded: dict[str, object]) -> dict[str, object]:
    if "name" not in loaded:
        raise ScenarioError("agent_file defines no root agent")
    system: dict[str, object] = {"agent": _agent_doc(catalog, loaded)}
    reached = _reachable(_file_agents(loaded), _edges(loaded))
    return {**system, **_system_agents(catalog, reached)}


def _workflow_system(
    catalog: "_Catalog", loaded: dict[str, object], name: str
) -> dict[str, object]:
    workflows = loaded.get("workflows")
    if not isinstance(workflows, dict) or name not in workflows:
        raise ScenarioError(f"agent_file defines no workflow {name}")
    workflow = _object(workflows[name], f"workflows.{name}")
    named = _StepNames()
    named.walk(_array(workflow.get("steps"), "steps"))
    servers = _names(workflow, "mcp_servers")
    host_tools = catalog.host_tool_names()
    tools: list[dict[str, object]] = []
    for tool in named.tools:
        listed = any(known.get("name") == tool for known in tools)
        if tool in host_tools and not listed:
            tools.append(catalog.host_tool(tool))
    tools.extend(catalog.mcp_tools(servers))
    definition = {key: value for key, value in workflow.items() if key != "mcp_servers"}
    definition["name"] = name
    system: dict[str, object] = {"workflow": definition, "tools": tools}
    if servers:
        system["mcp_servers"] = servers
    reached = _reachable(_file_agents(loaded), named.agents)
    return {**system, **_system_agents(catalog, reached)}


def _system_agents(
    catalog: "_Catalog", reached: list[dict[str, object]]
) -> dict[str, object]:
    if not reached:
        return {}
    agents = {
        _string(entry.get("name"), "agent_file agent name"): _agent_doc(catalog, entry)
        for entry in reached
    }
    return {"agents": agents}


def _load_agent_file(agent_file: AgentFile, catalog: "_Catalog") -> dict[str, object]:
    submitted = {
        "type": "load_agent_file",
        "format": agent_file.format,
        "text": agent_file.text,
        "tools": catalog.host_tool_names(),
        "mcp_servers": catalog.mcp_servers,
        "memories": catalog.memories,
    }
    doc = _object(
        json.loads(call_json(json.dumps(submitted, ensure_ascii=False).encode())),
        "call doc",
    )
    if "error" in doc:
        raise _core_error(doc["error"], "call doc.error")
    ok = _object(_required(doc, "ok", "call doc"), "call doc.ok")
    return _object(_required(ok, "agent_file", "call doc.ok"), "call doc.ok.agent_file")


def _file_agents(loaded: dict[str, object]) -> dict[str, dict[str, object]]:
    agents: dict[str, dict[str, object]] = {}
    root = loaded.get("name")
    if isinstance(root, str):
        agents[root] = loaded
    entries = _object(loaded.get("agents", {}), "agent_file.agents")
    for name, entry in entries.items():
        agents[name] = {**_object(entry, f"agent_file.agents.{name}"), "name": name}
    return agents


def _edges(entry: dict[str, object]) -> list[str]:
    targets = [
        _string(_object(as_tool, "as_tools[]").get("agent"), "as_tools[].agent")
        for as_tool in _array(entry.get("as_tools", []), "as_tools")
    ]
    return targets + _names(entry, "handoffs")


def _reachable(
    agents: dict[str, dict[str, object]], start: list[str]
) -> list[dict[str, object]]:
    queue = deque(start)
    seen: set[str] = set()
    reached: list[dict[str, object]] = []
    while queue:
        name = queue.popleft()
        if name in seen:
            continue
        seen.add(name)
        if name not in agents:
            raise ShapeError(f"agent_file defines no agent {name}")
        queue.extend(_edges(agents[name]))
        reached.append(agents[name])
    return reached


class _StepNames:
    def __init__(self) -> None:
        self.tools: list[str] = []
        self.agents: list[str] = []

    def walk(self, steps: list[object]) -> None:
        for value in steps:
            step = _object(value, "step")
            kind = _string(step.get("kind"), "step.kind")
            if kind == "tool":
                self.tools.append(_string(step.get("tool"), "step.tool"))
            elif kind == "agent":
                self.agents.append(_string(step.get("agent"), "step.agent"))
            elif kind == "parallel":
                self.walk(_array(step.get("steps"), "parallel.steps"))
            elif kind == "for_each":
                self.walk([step.get("step")])
            elif kind == "branch":
                for case in _array(step.get("cases"), "branch.cases"):
                    self.walk(_array(_object(case, "case").get("steps"), "case.steps"))
                if "default" in step:
                    self.walk(_array(step["default"], "branch.default"))
            else:
                raise ShapeError(f"unknown step kind {kind}")


def _agent_doc(catalog: "_Catalog", entry: dict[str, object]) -> dict[str, object]:
    agent = {key: entry[key] for key in AGENT_KEYS if key in entry}
    agent.setdefault("instructions", SDK_DEFAULT_INSTRUCTIONS)
    agent["runtime"] = {key: entry[key] for key in RUNTIME_KEYS if key in entry}
    agent["tools"] = catalog.bound_tools(entry)
    if "as_tools" in agent:
        agent["as_tools"] = [
            _with_as_tool_defaults(_object(as_tool, "as_tools[]"))
            for as_tool in _array(agent["as_tools"], "as_tools")
        ]
    if "memory" in agent:
        memory = _object(agent["memory"], "memory")
        agent["memory"] = {"namespace": SDK_DEFAULT_MEMORY_NAMESPACE, **memory}
    return agent


def _with_as_tool_defaults(as_tool: dict[str, object]) -> dict[str, object]:
    agent = _string(as_tool.get("agent"), "as_tools[].agent")
    return {"name": agent, "parameters": SDK_DEFAULT_AS_TOOL_PARAMETERS, **as_tool}


class _Catalog:
    def __init__(self) -> None:
        self.tools: list[dict[str, object]] = []
        self.mcp_servers: list[str] = []
        self.memories: list[str] = []

    @classmethod
    def of_system(cls, start: dict[str, object]) -> "_Catalog":
        catalog = cls()
        members = [start["agent"]] if "agent" in start else []
        members.extend(_object(start.get("agents", {}), "start.agents").values())
        for value in members:
            agent = _object(value, "start agent")
            catalog.add_tools(agent.get("tools"))
            catalog.add_servers(agent)
            if "memory" in agent:
                memory = _object(agent["memory"], "start agent memory")
                catalog.add_memory(_string(memory.get("name"), "memory.name"))
        if "tools" in start:
            catalog.add_tools(start["tools"])
        catalog.add_servers(start)
        return catalog

    def add_tools(self, tools: object) -> None:
        for value in _array(tools, "start tools"):
            tool = _object(value, "start tools[]")
            if not any(_same_tool(known, tool) for known in self.tools):
                self.tools.append(tool)

    def add_servers(self, owner: dict[str, object]) -> None:
        for server in _names(owner, "mcp_servers"):
            if server not in self.mcp_servers:
                self.mcp_servers.append(server)

    def add_memory(self, name: str) -> None:
        if name not in self.memories:
            self.memories.append(name)

    def host_tool_names(self) -> list[str]:
        return [
            _string(tool.get("name"), "start tools[].name")
            for tool in self.tools
            if "mcp" not in tool
        ]

    def host_tool(self, name: str) -> dict[str, object]:
        for tool in self.tools:
            if "mcp" not in tool and tool.get("name") == name:
                return tool
        raise ScenarioError(f"start tools have no {name}")

    def mcp_tools(self, servers: list[str]) -> list[dict[str, object]]:
        return [tool for tool in self.tools if _mcp_server(tool) in servers]

    def bound_tools(self, entry: dict[str, object]) -> list[dict[str, object]]:
        bound = [self.host_tool(name) for name in _names(entry, "tools")]
        return bound + self.mcp_tools(_names(entry, "mcp_servers"))


def _same_tool(known: dict[str, object], tool: dict[str, object]) -> bool:
    if "mcp" in known and "mcp" in tool:
        return known["mcp"] == tool["mcp"]
    if "mcp" in known or "mcp" in tool:
        return False
    return known.get("name") == tool.get("name")


def _mcp_server(tool: dict[str, object]) -> object:
    mcp = tool.get("mcp")
    return mcp.get("server") if isinstance(mcp, dict) else None


def _names(entry: dict[str, object], key: str) -> list[str]:
    return [_string(name, f"{key}[]") for name in _array(entry.get(key, []), key)]


def _add(arguments: dict[str, object]) -> int:
    a, b = arguments.get("a"), arguments.get("b")
    if not _is_integer(a) or not _is_integer(b):
        raise ToolFailure("add: a and b must be integers")
    return a + b


def _is_integer(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _echo(arguments: dict[str, object]) -> dict[str, object]:
    text = arguments.get("text")
    if not isinstance(text, str):
        raise ToolFailure("echo: text must be a string")
    return {"text": text}


def _fail_message(arguments: dict[str, object]) -> str:
    message = arguments.get("message")
    return message if isinstance(message, str) else "fail: message must be a string"


def parse_output(doc: str) -> tuple[list[str], Output]:
    parsed = _object(json.loads(doc), "doc")
    if "error" in parsed:
        raise _core_error(parsed["error"], "doc.error")
    ok = _object(_required(parsed, "ok", "doc"), "doc.ok")
    entries = [
        _string(entry, "doc.ok.entries[]")
        for entry in _array(_required(ok, "entries", "doc.ok"), "doc.ok.entries")
    ]
    effects = [
        _object(effect, "doc.ok.effects[]")
        for effect in _array(_required(ok, "effects", "doc.ok"), "doc.ok.effects")
    ]
    status = _string(ok.get("status"), "doc.ok.status")
    stream = ok.get("stream")
    result = ok.get("result")
    return entries, Output(
        effects=effects,
        status=status,
        delta=None if stream is None else _stream_text(stream),
        result=None if result is None else _object(result, "doc.ok.result"),
    )


def _stream_text(value: object) -> str:
    items = [
        _object(item, "doc.ok.stream[]") for item in _array(value, "doc.ok.stream")
    ]
    return "".join(
        _string(item.get("text"), "doc.ok.stream[].text")
        for item in items
        if _string(item.get("type"), "doc.ok.stream[].type") == TEXT_DELTA_ITEM
    )


def _core_error(value: object, at: str) -> CoreError:
    error = _object(value, at)
    seq = error.get("seq")
    return CoreError(
        _string(error.get("kind"), f"{at}.kind"),
        _string(error.get("message"), f"{at}.message"),
        seq if isinstance(seq, int) else None,
    )


def _approval(value: object, known: frozenset[str], at: str) -> Approval:
    fields = _object(value, at)
    _only_fields(fields, known, at)
    approved = _required(fields, "approved", at)
    if not isinstance(approved, bool):
        raise ShapeError(f"{at}.approved must be a boolean")
    return Approval(
        approved=approved,
        reason=_optional_string(fields, "reason", at),
        actor=_optional_string(fields, "actor", at),
    )


def _close(value: object, at: str) -> Close:
    fields = _object(value, at)
    _only_fields(fields, CLOSE_FIELDS, at)
    return Close(actor=_optional_string(fields, "actor", at))


def _tool_output(value: object, at: str) -> ToolResult:
    fields = _object(value, at)
    _only_fields(fields, TOOL_OUTPUT_FIELDS, at)
    if ("output" in fields) == ("error" in fields):
        raise ShapeError(f"{at} needs exactly one of output and error")
    if "output" in fields:
        return {"output": fields["output"]}
    return _tool_error(_string(fields["error"], f"{at}.error"))


def _agent_file(value: object, files: AgentFiles, at: str) -> AgentFile:
    fields = _object(value, at)
    _only_fields(fields, files.fields, at)
    file_format = _string(_required(fields, "format", at), f"{at}.format")
    if file_format not in AGENT_FILE_FORMATS:
        raise ShapeError(f"{at}.format must be {' or '.join(AGENT_FILE_FORMATS)}")
    path = PurePosixPath(_string(_required(fields, "path", at), f"{at}.path"))
    if (
        path.parts[:1] != (AGENT_FILES_DIR,)
        or len(path.parts) != 2
        or path.name in NOT_FILE_NAMES
    ):
        raise ShapeError(f"{at}.path must be {AGENT_FILES_DIR}/{{file}}")
    return AgentFile(
        format=file_format,
        text=(files.suite_dir / path).read_bytes().decode("utf-8"),
        workflow=_optional_string(fields, "workflow", at),
    )


def _journal_version(
    root: dict[str, object], version: int, name: str
) -> dict[str, object]:
    start = _object(_required(root, "start", name), f"{name}.start")
    started = start.get("v")
    if not _is_integer(started) or started != version:
        raise ShapeError(f"{name}.start.v must be {version}")
    return start


def _root_agent(start: dict[str, object]) -> str | None:
    agent = start.get("agent")
    name = agent.get("name") if isinstance(agent, dict) else None
    return name if isinstance(name, str) else None


def _agents_model(
    root: dict[str, object], start: dict[str, object], name: str
) -> dict[str, list[ModelEntry]]:
    if "agents_model" not in root:
        return {}
    agents = _object(root["agents_model"], f"{name}.agents_model")
    replies: dict[str, list[ModelEntry]] = {}
    for agent, entries in agents.items():
        at = f"{name}.agents_model.{agent}"
        if agent == _root_agent(start):
            raise ShapeError(f"{at}: the root agent's replies belong in model")
        replies[agent] = _host_entries(root, entries, name, at, _streaming_model_entry)
    return replies


def _memory_hits(value: object, at: str) -> dict[MemoryQuery, list[object]]:
    fields = _object(value, at)
    _only_fields(fields, MEMORY_FIELDS, at)
    hits: dict[MemoryQuery, list[object]] = {}
    tenants = _object(_required(fields, "hits", at), f"{at}.hits")
    for tenant, namespaces in tenants.items():
        tenant_at = f"{at}.hits.{tenant}"
        for namespace, queries in _object(namespaces, tenant_at).items():
            namespace_at = f"{tenant_at}.{namespace}"
            for query, scripted in _object(queries, namespace_at).items():
                query_at = f"{namespace_at}.{query}"
                hits[MemoryQuery(tenant, namespace, query)] = [
                    _memory_hit(hit, f"{query_at}[{index}]")
                    for index, hit in enumerate(_array(scripted, query_at))
                ]
    return hits


def _memory_hit(value: object, at: str) -> object:
    fields = _object(value, at)
    _only_fields(fields, MEMORY_HIT_FIELDS, at)
    _string(_required(fields, "id", at), f"{at}.id")
    _string(_required(fields, "text", at), f"{at}.text")
    _object(_required(fields, "metadata", at), f"{at}.metadata")
    score = _required(fields, "score", at)
    if isinstance(score, bool) or not isinstance(score, int | float):
        raise ShapeError(f"{at}.score must be a number")
    return value


def _crash_after_entries(value: object, at: str) -> dict[str, int]:
    points: dict[str, int] = {}
    for run_id, entries in _object(value, at).items():
        if not _is_integer(entries) or entries <= 0:
            raise ShapeError(f"{at}.{run_id} must be a positive count")
        points[run_id] = entries
    return points


def _expectation(value: object, at: str) -> Expectation:
    fields = _object(value, at)
    _only_fields(fields, EXPECT_FIELDS, at)
    return Expectation(
        status=COMPLETED,
        reason=None,
        output=_string(_required(fields, "output", at), f"{at}.output"),
        tool_invocations=_tool_invocations(fields, at),
    )


def _status_expectation(value: object, at: str) -> Expectation:
    fields = _object(value, at)
    _only_fields(fields, STATUS_EXPECT_FIELDS, at)
    status = _string(_required(fields, "status", at), f"{at}.status")
    if status not in TERMINAL_STATUSES:
        raise ShapeError(f"{at}.status must be one of {', '.join(TERMINAL_STATUSES)}")
    if status != COMPLETED and "output" in fields:
        raise ShapeError(f"{at}.output only for completed runs")
    return Expectation(
        status=status,
        reason=_string(fields["reason"], f"{at}.reason")
        if "reason" in fields
        else None,
        output=_string(_required(fields, "output", at), f"{at}.output")
        if status == COMPLETED
        else None,
        tool_invocations=_tool_invocations(fields, at),
    )


def _tool_invocations(fields: dict[str, object], at: str) -> dict[str, int]:
    invocations = _object(
        _required(fields, "tool_invocations", at), f"{at}.tool_invocations"
    )
    return {
        call_id: _count(count, f"{at}.tool_invocations.{call_id}")
        for call_id, count in invocations.items()
    }


ModelEntryParser = Callable[[object, int, int, str], ModelEntry]


def _host_model(
    root: dict[str, object], name: str, parse_entry: ModelEntryParser
) -> list[ModelEntry]:
    model = _required(root, "model", name)
    return _host_entries(root, model, name, f"{name}.model", parse_entry)


def _host_entries(
    root: dict[str, object],
    entries: object,
    name: str,
    at: str,
    parse_entry: ModelEntryParser,
) -> list[ModelEntry]:
    random = _bounded(_required(root, "random", name), U32_MAX, f"{name}.random")
    now_ms = _bounded(_required(root, "now_ms", name), U64_MAX, f"{name}.now_ms")
    return [
        parse_entry(entry, random, now_ms, f"{at}[{index}]")
        for index, entry in enumerate(_array(entries, at))
    ]


def _provider_model_entry(
    entry: object, random: int, now_ms: int, at: str
) -> ModelEntry:
    fields = _object(entry, at)
    if "http" in fields:
        _only_fields(fields, frozenset({"http"}), at)
        return ModelEntry(
            {
                "http": _http(fields["http"], f"{at}.http"),
                "now_ms": now_ms,
                "random": random,
            }
        )
    if "failure" in fields:
        _only_fields(fields, frozenset({"failure"}), at)
        return ModelEntry(
            {"failure": _string(fields["failure"], f"{at}.failure"), "random": random}
        )
    return ModelEntry({"response": fields})


def _streaming_model_entry(
    entry: object, random: int, now_ms: int, at: str
) -> ModelEntry:
    fields = _object(entry, at)
    if "stream" not in fields:
        return _provider_model_entry(fields, random, now_ms, at)
    _only_fields(fields, frozenset({"stream"}), at)
    stream = _object(fields["stream"], f"{at}.stream")
    _only_fields(stream, STREAM_FIELDS, f"{at}.stream")
    batches = _array(
        _required(stream, "batches", f"{at}.stream"), f"{at}.stream.batches"
    )
    stream_end = {
        "status": _count(
            _required(stream, "status", f"{at}.stream"), f"{at}.stream.status"
        ),
        "headers": _object(
            _required(stream, "headers", f"{at}.stream"), f"{at}.stream.headers"
        ),
    }
    return ModelEntry(
        {"stream_end": stream_end, "now_ms": now_ms, "random": random},
        tuple(
            _stream_batch(batch, f"{at}.stream.batches[{index}]")
            for index, batch in enumerate(batches)
        ),
    )


def _stream_batch(value: object, at: str) -> list[object]:
    events = _array(value, at)
    for index, event in enumerate(events):
        fields = _object(event, f"{at}[{index}]")
        _only_fields(fields, STREAM_EVENT_FIELDS, f"{at}[{index}]")
        for key in sorted(STREAM_EVENT_FIELDS):
            _string(_required(fields, key, f"{at}[{index}]"), f"{at}[{index}].{key}")
    return events


def _http(value: object, at: str) -> dict[str, object]:
    fields = _object(value, at)
    _only_fields(fields, HTTP_FIELDS, at)
    status = _count(_required(fields, "status", at), f"{at}.status")
    headers = _object(_required(fields, "headers", at), f"{at}.headers")
    if ("body" in fields) == ("body_file" in fields):
        raise ShapeError(f"{at} needs exactly one of body and body_file")
    body = (
        _string(fields["body"], f"{at}.body")
        if "body" in fields
        else _provider_fixture(_string(fields["body_file"], f"{at}.body_file"), at)
    )
    return {"status": status, "headers": headers, "body": body}


def _provider_fixture(name: str, at: str) -> str:
    if name in NOT_FILE_NAMES or PurePath(name).name != name:
        raise ShapeError(
            f"{at}.body_file must be a file name in {PROVIDER_FIXTURES_DIR}"
        )
    return (PROVIDER_FIXTURES_DIR / name).read_bytes().decode("utf-8")


def _object(value: object, at: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ShapeError(f"{at} must be an object")
    return value


def _array(value: object, at: str) -> list[object]:
    if not isinstance(value, list):
        raise ShapeError(f"{at} must be an array")
    return value


def _string(value: object, at: str) -> str:
    if not isinstance(value, str):
        raise ShapeError(f"{at} must be a string")
    return value


def _optional_string(fields: dict[str, object], key: str, at: str) -> str | None:
    value = fields.get(key)
    return None if value is None else _string(value, f"{at}.{key}")


def _count(value: object, at: str) -> int:
    if not _is_integer(value) or value < 0:
        raise ShapeError(f"{at} must be a count")
    return value


def _bounded(value: object, maximum: int, at: str) -> int:
    if not _is_integer(value) or not 0 <= value <= maximum:
        raise ShapeError(f"{at} must be an integer from 0 to {maximum}")
    return value


def seq_of(fields: dict[str, object], at: str) -> int:
    seq = fields.get("seq")
    if not _is_integer(seq) or seq < 0:
        raise ShapeError(f"{at}.seq must be an unsigned integer")
    return seq


def _required(fields: dict[str, object], key: str, at: str) -> object:
    if key not in fields:
        raise ShapeError(f"{at}.{key} is required")
    return fields[key]


def _only_fields(fields: dict[str, object], known: frozenset[str], at: str) -> None:
    unknown = sorted(set(fields) - known)
    if unknown:
        raise ShapeError(f"{at}.{unknown[0]} is not a known field")
