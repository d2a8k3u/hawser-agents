from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from hawser_agents.core import (
    Effect,
    doc_array,
    doc_bool,
    doc_count,
    doc_object,
    doc_string,
)
from hawser_agents.errors import ApprovalNotPending, CoreDefect
from hawser_agents.mcp import McpRoute
from hawser_agents.memory import MEMORY_SEARCH, MEMORY_WRITE
from hawser_agents.result import PendingApproval

APPROVAL_REQUEST = "approval_request"
CHILD_RUN = "child_run"
CLOSE_CHILD = "close_child"
HANDOFF = "handoff"
TOOL_INTERRUPTED = "tool_interrupted"


@dataclass(frozen=True)
class MemoryUse:
    name: str
    namespace: str
    op: str
    ids: tuple[str, ...] | None


@dataclass(frozen=True)
class ToolCall:
    seq: int
    call_id: str
    tool: str
    arguments: Mapping[str, object]
    key: str
    mcp: McpRoute | None
    memory: MemoryUse | None


@dataclass(frozen=True)
class ChildEffect:
    seq: int
    run_id: str
    mode: str
    call_id: str | None
    step: str | None
    agent: str
    start: Mapping[str, object]


def tool_call(effect: Effect) -> ToolCall:
    return ToolCall(
        seq=doc_count(effect.get("seq"), "effect.seq"),
        call_id=doc_string(effect.get("call_id"), "effect.call_id"),
        tool=doc_string(effect.get("tool"), "effect.tool"),
        arguments=doc_object(effect.get("arguments"), "effect.arguments"),
        key=doc_string(effect.get("key"), "effect.key"),
        mcp=_mcp_route(effect.get("mcp")),
        memory=_memory_use(effect.get("memory")),
    )


def pending_approval(effect: Effect) -> PendingApproval:
    call = tool_call(effect)
    return PendingApproval(call.call_id, call.tool, call.arguments)


def child_effect(effect: Effect) -> ChildEffect:
    start = doc_object(effect.get("start"), "child_run.start")
    agent = doc_object(start.get("agent"), "child_run.start.agent")
    call_id = effect.get("call_id")
    step = effect.get("step")
    return ChildEffect(
        seq=doc_count(effect.get("seq"), "child_run.seq"),
        run_id=doc_string(effect.get("run_id"), "child_run.run_id"),
        mode=doc_string(effect.get("mode"), "child_run.mode"),
        call_id=None if call_id is None else doc_string(call_id, "child_run.call_id"),
        step=None if step is None else doc_string(step, "child_run.step"),
        agent=doc_string(agent.get("name"), "child_run.start.agent.name"),
        start=start,
    )


def approval_request(effects: Sequence[Effect], call_id: str) -> Effect | None:
    for effect in effects:
        if effect.get("type") == APPROVAL_REQUEST and effect.get("call_id") == call_id:
            return effect
    return None


def required_approval_request(
    run_id: str, effects: Sequence[Effect], call_id: str
) -> Effect:
    request = approval_request(effects, call_id)
    if request is None:
        raise ApprovalNotPending(
            f"run {run_id!r} has no pending approval for call {call_id!r}"
        )
    return request


def holds_children(effects: Sequence[Effect]) -> bool:
    return any(effect.get("type") == CHILD_RUN for effect in effects)


def _memory_use(use: object) -> MemoryUse | None:
    if use is None:
        return None
    fields = doc_object(use, "effect.memory")
    op = doc_string(fields.get("op"), "effect.memory.op")
    if op not in (MEMORY_WRITE, MEMORY_SEARCH):
        raise CoreDefect(f"core dispatched an unknown memory operation {op!r}")
    ids = fields.get("ids")
    return MemoryUse(
        name=doc_string(fields.get("name"), "effect.memory.name"),
        namespace=doc_string(fields.get("namespace"), "effect.memory.namespace"),
        op=op,
        ids=None
        if ids is None
        else tuple(
            doc_string(each, "effect.memory.ids[]")
            for each in doc_array(ids, "effect.memory.ids")
        ),
    )


def _mcp_route(route: object) -> McpRoute | None:
    if route is None:
        return None
    fields = doc_object(route, "effect.mcp")
    headers = doc_object(fields.get("headers"), "effect.mcp.headers")
    return McpRoute(
        server=doc_string(fields.get("server"), "effect.mcp.server"),
        tool=doc_string(fields.get("tool"), "effect.mcp.tool"),
        headers={
            name: doc_string(value, "effect.mcp.headers[]")
            for name, value in headers.items()
        },
        at_most_once=doc_bool(
            fields.get("at_most_once", False), "effect.mcp.at_most_once"
        ),
    )
