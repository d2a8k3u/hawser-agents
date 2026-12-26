from dataclasses import replace

from hawser_agents.result import RunResult
from hawser_agents.run.approvals import approval_holder, authorize_decision
from hawser_agents.run.effects import pending_approval, required_approval_request
from hawser_agents.run.inputs import ApprovalAttempt, ApprovalDecision
from hawser_agents.run.nodes import (
    check_hop,
    handoff_target,
    open_run,
    through_handoffs,
)
from hawser_agents.run.tree import Tree, Wiring, tree_context
from hawser_agents.stores.contract import PurgeCursor, RunPage, RunQuery, run_page
from hawser_agents.tracing import RunTracing


async def resume_run(
    tree: Tree, tracing: RunTracing, run_id: str, tenant: str
) -> RunResult:
    context = tree_context(tree, tenant)
    store = tree.root.wiring.store_calls(tenant)
    opened = await open_run(
        context.tree, context, store, tracing, run_id, requested=True
    )
    return (await through_handoffs(context, store, opened.resuming())).result


async def decide_approval(
    tree: Tree,
    tracing: RunTracing,
    run_id: str,
    tenant: str,
    decision: ApprovalDecision,
) -> RunResult:
    context = tree_context(tree, tenant)
    store = tree.root.wiring.store_calls(tenant)
    asked = await open_run(tree, context, store, tracing, run_id, requested=True)
    holder, ancestors = await approval_holder(context, store, asked, decision.call_id)
    try:
        request = required_approval_request(
            holder.loop.run_id, holder.replayed.effects, decision.call_id
        )
        attempt = ApprovalAttempt(
            tenant=tenant,
            run_id=run_id,
            holder_run_id=holder.loop.run_id,
            request=pending_approval(request),
            approved=decision.approved,
            actor=decision.actor,
        )
        await authorize_decision(tree.root.wiring.approval_authorizer, attempt)
    except BaseException:
        holder.end_tracing()
        raise
    decided = await through_handoffs(context, store, holder.deciding(decision))
    if not ancestors:
        return decided.result
    top = ancestors[-1]
    resumed = await open_run(
        tree, context, store, tracing, top, requested=top == run_id
    )
    return (await through_handoffs(context, store, resumed.resuming())).result


async def read_run(
    tree: Tree, tracing: RunTracing, run_id: str, tenant: str
) -> RunResult:
    store = tree.root.wiring.store_calls(tenant)
    opened = await open_run(tree, None, store, tracing, run_id, requested=True)
    result = opened.loop.read(opened.replayed)
    chain: list[str] = []
    while result.handed_off_to:
        check_hop(opened.loop.run_id, chain)
        target = await handoff_target(tree, None, store, opened.loop, result)
        chain.append(target.loop.run_id)
        try:
            result = target.loop.read(target.replayed)
        finally:
            target.end_tracing()
        opened = target
    return replace(result, handed_off_to=tuple(chain))


async def tree_run_ids(wiring: Wiring, run_id: str, tenant: str) -> tuple[str, ...]:
    return await wiring.store_calls(tenant).run_tree(run_id)


async def list_runs(wiring: Wiring, tenant: str, query: RunQuery) -> RunPage:
    rows = await wiring.store_calls(tenant).list_runs(query)
    return run_page(rows, query.limit)


async def delete_tree(wiring: Wiring, run_id: str, tenant: str) -> None:
    await wiring.store_calls(tenant).delete_tree(run_id)


async def purge_runs(
    wiring: Wiring, tenant: str, closed_before_ms: int, batch_size: int
) -> int:
    store = wiring.store_calls(tenant)
    trees_deleted = 0
    after: PurgeCursor | None = None
    while True:
        batch = await store.purge_batch(closed_before_ms, after, batch_size)
        trees_deleted += batch.deleted
        if batch.next_after is None:
            return trees_deleted
        after = batch.next_after


async def close_run(
    tree: Tree,
    tracing: RunTracing,
    run_id: str,
    tenant: str,
    actor: str | None,
) -> RunResult:
    context = tree_context(tree, tenant)
    store = tree.root.wiring.store_calls(tenant)
    opened = await open_run(tree, context, store, tracing, run_id, requested=True)
    closed = await through_handoffs(
        context, store, opened.closing(actor), lambda target: target.closing(actor)
    )
    return closed.result
