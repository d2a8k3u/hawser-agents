from dataclasses import replace

from hawser_agents.core import CoreRejected, CoreRun
from hawser_agents.errors import CoreDefect
from hawser_agents.result import ChildRun, RunResult
from hawser_agents.run.approvals import approval_holder
from hawser_agents.run.inputs import ApprovalDecision
from hawser_agents.run.nodes import (
    check_hop,
    handoff_target,
    open_run,
    through_handoffs,
)
from hawser_agents.run.outcome import children_of
from hawser_agents.run.rejections import journal_rejection
from hawser_agents.run.tree import Tree, Wiring, tree_context
from hawser_agents.stores.contract import Journal, Parent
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
    store = wiring.store_calls(tenant)
    walked = [run_id]
    nodes = [(run_id, await store.load_existing(run_id))]
    for node_id, journal in nodes:
        for child in _replayed_children(node_id, journal):
            child_journal = await store.load(child.run_id)
            if child_journal is None or child_journal.parent != Parent(
                node_id, child.effect
            ):
                continue
            walked.append(child.run_id)
            nodes.append((child.run_id, child_journal))
    return tuple(walked)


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


def _replayed_children(run_id: str, journal: Journal) -> tuple[ChildRun, ...]:
    try:
        replayed = CoreRun().replay(journal.entries)
    except CoreRejected as rejected:
        raise journal_rejection(rejected) from rejected
    if replayed.result is None:
        raise CoreDefect(f"core replayed run {run_id!r} without a result")
    return children_of(replayed.result.get("children", []))
