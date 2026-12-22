from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from hawser_agents.core import (
    Doc,
    doc_array,
    doc_count,
    doc_object,
    doc_string,
)
from hawser_agents.errors import CoreDefect
from hawser_agents.result import (
    ChildApproval,
    ChildRun,
    PendingApproval,
    ProviderFailure,
    RunResult,
    RunStatus,
    Usage,
)

RUNNING = "running"
COMPLETED = "completed"
STOPPED = "stopped"
SUSPENDED: RunStatus = "suspended"
SETTLED_STATUSES: Mapping[str, RunStatus] = {
    COMPLETED: "completed",
    STOPPED: "stopped",
}
RUN_STATUSES: Mapping[str, RunStatus] = {
    **SETTLED_STATUSES,
    SUSPENDED: SUSPENDED,
    RUNNING: "running",
}
SPENT_COUNTERS = ("model_calls", "steps", "tokens")


@dataclass(frozen=True)
class Outcome:
    result: RunResult
    spent: Mapping[str, object] | None


def settles(doc: Doc) -> bool:
    return doc.status in SETTLED_STATUSES


def is_halted(doc: Doc) -> bool:
    return (
        doc.status == SUSPENDED
        and doc.result is not None
        and doc.result.get("reason") is not None
    )


def outcome_of(
    doc: Doc, run_id: str, journal_version: int, pending: Sequence[PendingApproval]
) -> Outcome:
    result = doc.result
    if result is None:
        raise CoreDefect("core returned a doc without a result")
    spent = result.get("spent")
    return Outcome(
        _run_result(result, doc.status, run_id, journal_version, pending),
        None if spent is None else doc_object(spent, "doc.ok.result.spent"),
    )


def children_of(children: object) -> tuple[ChildRun, ...]:
    return tuple(
        _child_run(doc_object(child, "doc.ok.result.children[]"))
        for child in doc_array(children, "doc.ok.result.children")
    )


def child_of(doc: Doc, run_id: str) -> ChildRun:
    result = doc.result or {}
    for child in children_of(result.get("children", [])):
        if child.run_id == run_id:
            return child
    raise CoreDefect(f"core closes child {run_id!r} that its result does not list")


def tree_approvals(result: RunResult) -> list[ChildApproval]:
    return [
        *(
            ChildApproval(result.run_id, pending.call_id)
            for pending in result.pending_approvals
        ),
        *(approval for child in result.children for approval in child.approvals),
    ]


def summed_spent(
    spent: Sequence[Mapping[str, object] | None],
) -> dict[str, object] | None:
    present = [counters for counters in spent if counters is not None]
    if not present:
        return None
    tools: dict[str, int] = {}
    for counters in present:
        for name, calls in doc_object(counters.get("tools"), "spent.tools").items():
            tools[name] = tools.get(name, 0) + doc_count(calls, "spent.tools[]")
    return {
        **{
            counter: sum(
                doc_count(counters.get(counter), f"spent.{counter}")
                for counters in present
            )
            for counter in SPENT_COUNTERS
        },
        "tools": tools,
    }


def _run_result(
    result: Mapping[str, object],
    doc_status: str,
    run_id: str,
    journal_version: int,
    pending: Sequence[PendingApproval],
) -> RunResult:
    status = RUN_STATUSES.get(doc_status)
    if status is None:
        raise CoreDefect(f"core reports an unknown status {doc_status!r}")
    usage = doc_object(result.get("usage"), "doc.ok.result.usage")
    return RunResult(
        run_id=run_id,
        status=status,
        output=_optional_string(result.get("output"), "doc.ok.result.output"),
        reason=_optional_string(result.get("reason"), "doc.ok.result.reason"),
        usage=Usage(
            input_tokens=doc_count(
                usage.get("input_tokens"), "doc.ok.result.usage.input_tokens"
            ),
            output_tokens=doc_count(
                usage.get("output_tokens"), "doc.ok.result.usage.output_tokens"
            ),
        ),
        pending_approvals=tuple(pending),
        journal_version=journal_version,
        children=children_of(result.get("children", [])),
        handed_off_to=tuple(
            doc_string(target, "doc.ok.result.handed_off_to[]")
            for target in doc_array(
                result.get("handed_off_to", []), "doc.ok.result.handed_off_to"
            )
        ),
        failure=_provider_failure(result.get("failure")),
    )


def _provider_failure(value: object) -> ProviderFailure | None:
    if value is None:
        return None
    failure = doc_object(value, "doc.ok.result.failure")
    status = failure.get("status")
    return ProviderFailure(
        status=None
        if status is None
        else doc_count(status, "doc.ok.result.failure.status"),
        code=_optional_string(failure.get("code"), "doc.ok.result.failure.code"),
        text=_optional_string(failure.get("text"), "doc.ok.result.failure.text"),
    )


def _child_run(child: Mapping[str, object]) -> ChildRun:
    return ChildRun(
        run_id=doc_string(child.get("run_id"), "children[].run_id"),
        effect=doc_count(child.get("effect"), "children[].effect"),
        agent=doc_string(child.get("agent"), "children[].agent"),
        mode=doc_string(child.get("mode"), "children[].mode"),
        status=doc_string(child.get("status"), "children[].status"),
        approvals=tuple(
            ChildApproval(
                doc_string(approval.get("run_id"), "children[].approvals[].run_id"),
                doc_string(approval.get("call_id"), "children[].approvals[].call_id"),
            )
            for approval in (
                doc_object(item, "children[].approvals[]")
                for item in doc_array(child.get("approvals"), "children[].approvals")
            )
        ),
    )


def _optional_string(value: object, at: str) -> str | None:
    return None if value is None else doc_string(value, at)
