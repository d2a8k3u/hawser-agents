from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from hawser_agents.core import Effect, doc_count
from hawser_agents.errors import CoreDefect
from hawser_agents.result import PendingApproval
from hawser_agents.run.outcome import (
    COMPLETED,
    SPENT_COUNTERS,
    STOPPED,
    SUSPENDED,
    Outcome,
    tree_approvals,
)

CoreInput = dict[str, object]
CLOSED = "closed"


@dataclass(frozen=True)
class ToolOutput:
    seq: int
    output: object


@dataclass(frozen=True)
class ToolError:
    seq: int
    message: str
    timed_out: bool = False


Completion = CoreInput | ToolOutput | ToolError


@dataclass(frozen=True)
class ApprovalDecision:
    call_id: str
    approved: bool
    reason: str | None = None
    actor: str | None = None


@dataclass(frozen=True)
class ApprovalAttempt:
    tenant: str
    run_id: str
    holder_run_id: str
    request: PendingApproval
    approved: bool
    actor: str | None


ApprovalAuthorizer = Callable[[ApprovalAttempt], Awaitable[bool]]


def tool_error(seq: int, message: str) -> CoreInput:
    return {"type": "tool_result", "effect": seq, "error": {"message": message}}


def rejection_message(problem: str) -> str:
    return f"Tool output rejected: {problem}"


def rejected_output(seq: int, problem: str) -> CoreInput:
    return tool_error(seq, rejection_message(problem))


def approval_input(request: Effect, decision: ApprovalDecision) -> CoreInput:
    approval: CoreInput = {
        "type": "approval",
        "effect": doc_count(request.get("seq"), "effect.seq"),
        "approved": decision.approved,
    }
    if decision.reason is not None:
        approval["reason"] = decision.reason
    if decision.actor is not None:
        approval["actor"] = decision.actor
    return approval


def close_input(actor: str | None) -> CoreInput:
    close: CoreInput = {"type": "close"}
    if actor is not None:
        close["actor"] = actor
    return close


def child_result(seq: int, outcome: Outcome) -> CoreInput:
    result = outcome.result
    if outcome.spent is None:
        raise CoreDefect(f"child run {result.run_id!r} reports no spent budget")
    reported: CoreInput = {
        "type": "child_result",
        "effect": seq,
        "status": result.status,
        "spent": outcome.spent,
    }
    if result.status == COMPLETED:
        reported["output"] = result.output
    elif result.status == STOPPED:
        reported["code"] = result.reason
    elif result.status == SUSPENDED:
        reported["approvals"] = [
            {"run_id": approval.run_id, "call_id": approval.call_id}
            for approval in tree_approvals(result)
        ]
    else:
        raise CoreDefect(f"child run {result.run_id!r} settled as {result.status!r}")
    if result.handed_off_to and result.status != SUSPENDED:
        reported["handed_off_to"] = list(result.handed_off_to)
    return reported


def never_started_closed(seq: int) -> CoreInput:
    return {
        "type": "child_result",
        "effect": seq,
        "status": STOPPED,
        "code": CLOSED,
        "spent": {**{counter: 0 for counter in SPENT_COUNTERS}, "tools": {}},
    }


def refused(seq: int, code: str) -> CoreInput:
    return {"type": "child_result", "effect": seq, "status": "refused", "code": code}
