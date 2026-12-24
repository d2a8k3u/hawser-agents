import logging

from hawser_agents.errors import (
    AmbiguousApproval,
    ApprovalNotPending,
    ApprovalUnauthorized,
    JournalError,
)
from hawser_agents.result import RunResult
from hawser_agents.run.effects import approval_request
from hawser_agents.run.inputs import ApprovalAttempt, ApprovalAuthorizer
from hawser_agents.run.nodes import (
    MAX_HANDOFF_HOPS,
    Opened,
    check_hop,
    handoff_target,
    opened,
)
from hawser_agents.run.store_calls import StoreCalls
from hawser_agents.run.tree import TreeContext
from hawser_agents.stores.contract import Journal
from hawser_agents.tracing import (
    APPROVAL_UNAUTHORIZED,
    LogFields,
    LogRecord,
    log_event,
)

MAX_DEPTH = 5
MAX_ANCESTORS = MAX_DEPTH + MAX_HANDOFF_HOPS


async def authorize_decision(
    authorizer: ApprovalAuthorizer | None, attempt: ApprovalAttempt
) -> None:
    if authorizer is None:
        return
    allowed = await authorizer(attempt)
    if allowed is not True:
        run_id, call_id = attempt.run_id, attempt.request.call_id
        fields: LogFields = {"run_id": run_id, "call_id": call_id}
        log_event(LogRecord(logging.WARNING, APPROVAL_UNAUTHORIZED, fields))
        raise ApprovalUnauthorized(run_id, call_id)


async def approval_holder(
    context: TreeContext, store: StoreCalls, asked: Opened, call_id: str
) -> tuple[Opened, list[str]]:
    node = asked
    chain: list[str] = []
    while approval_request(node.replayed.effects, call_id) is None:
        result = node.loop.outcome(node.replayed).result
        if not result.handed_off_to:
            node.end_tracing()
            return await _pending_descendant(context, store, node, result, call_id)
        check_hop(asked.loop.run_id, chain)
        node.end_tracing()
        node = await handoff_target(context.tree, context, store, node.loop, result)
        chain.append(node.loop.run_id)
    return node, await _ancestor_ids(store, node.loop.run_id, node.journal)


async def _pending_descendant(
    context: TreeContext,
    store: StoreCalls,
    node: Opened,
    result: RunResult,
    call_id: str,
) -> tuple[Opened, list[str]]:
    holders = list(
        dict.fromkeys(
            approval.run_id
            for child in result.children
            for approval in child.approvals
            if approval.call_id == call_id
        )
    )
    not_pending = ApprovalNotPending(
        f"run {node.loop.run_id!r} has no pending approval for call {call_id!r}"
    )
    if not holders:
        raise not_pending
    if len(holders) > 1:
        raise AmbiguousApproval(call_id, tuple(holders))
    [holder_id] = holders
    journal = await store.load(holder_id)
    if journal is None:
        raise not_pending
    ancestors = await _ancestor_ids(store, holder_id, journal)
    if node.loop.run_id not in ancestors:
        raise not_pending
    holder = opened(
        context.tree,
        context,
        store,
        node.loop.tracing,
        holder_id,
        journal,
        requested=False,
    )
    if approval_request(holder.replayed.effects, call_id) is None:
        holder.end_tracing()
        raise not_pending
    return holder, ancestors


async def _ancestor_ids(store: StoreCalls, run_id: str, journal: Journal) -> list[str]:
    ancestors: list[str] = []
    link = journal.parent
    while link is not None:
        if len(ancestors) == MAX_ANCESTORS:
            raise JournalError(
                f"run {run_id!r} has more than {MAX_ANCESTORS} ancestors"
            )
        ancestors.append(link.run_id)
        parent = await store.load(link.run_id)
        if parent is None:
            raise JournalError(
                f"run {run_id!r} descends from {link.run_id!r}, which is not in the store"
            )
        link = parent.parent
    return ancestors
