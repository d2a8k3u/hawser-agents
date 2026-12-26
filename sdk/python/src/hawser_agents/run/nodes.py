import asyncio
from collections.abc import Callable, Coroutine, Sequence
from dataclasses import dataclass, replace
from typing import Any

from hawser_agents.core import (
    CoreRejected,
    CoreRun,
    Doc,
    doc_count,
    doc_string,
    journaled_agent,
    journaled_node,
)
from hawser_agents.errors import (
    AgentMismatch,
    CoreDefect,
    JournalError,
    RunConflict,
    StartError,
    TenantRunCap,
)
from hawser_agents.mcp import Bearers
from hawser_agents.result import ChildRun, RunResult
from hawser_agents.run.child_calls import ChildCalls
from hawser_agents.run.effects import HANDOFF, ChildEffect
from hawser_agents.run.inputs import (
    ApprovalDecision,
    Completion,
    child_result,
    never_started_closed,
    refused,
)
from hawser_agents.run.journaled import check_wiring_covers
from hawser_agents.run.loop import Node, RunLoop
from hawser_agents.run.outcome import Outcome, settles, summed_spent
from hawser_agents.run.rejections import journal_rejection, start_core
from hawser_agents.run.store_calls import StoreCalls
from hawser_agents.run.tree import (
    Resumption,
    Tree,
    TreeAgent,
    TreeContext,
    TreeWorkflow,
    Wiring,
)
from hawser_agents.stores.contract import Journal, Parent
from hawser_agents.stream import DocStream
from hawser_agents.tracing import RUN_FAILURES, RunTracing

NO_BEARERS: Bearers = {}
TENANT_RUN_CAP = "tenant_run_cap"
CHILD_CONFLICT = "child_conflict"
MAX_HANDOFF_HOPS = 8


@dataclass(frozen=True)
class Opened:
    loop: RunLoop
    replayed: Doc
    journal: Journal
    owns_tracing: bool

    def resuming(self) -> Node:
        return Node(
            self.loop, lambda: self.loop.resume(self.replayed), self.owns_tracing
        )

    def deciding(self, decision: ApprovalDecision) -> Node:
        return Node(
            self.loop,
            lambda: self.loop.decide(self.replayed, decision),
            self.owns_tracing,
        )

    def closing(self, actor: str | None) -> Node:
        return Node(
            self.loop, lambda: self.loop.close(self.replayed, actor), self.owns_tracing
        )

    def end_tracing(self) -> None:
        if self.owns_tracing:
            self.loop.tracing.end()


def new_loop(
    wiring: Wiring,
    tracing: RunTracing,
    store: StoreCalls,
    core: CoreRun,
    run_id: str,
    epoch: int,
    next_seq: int,
    journal_version: int,
    bearers: Bearers,
    context: TreeContext | None,
    entries: Sequence[str],
    stream: DocStream | None = None,
) -> RunLoop:
    children = (
        None
        if context is None
        else TreeChildRuns(context, store, tracing, run_id, ChildCalls(entries))
    )
    return RunLoop(
        wiring,
        tracing,
        store,
        core,
        run_id,
        epoch,
        next_seq=next_seq,
        journal_version=journal_version,
        bearers=bearers,
        children=children,
        stream=stream,
    )


async def open_run(
    tree: Tree,
    context: TreeContext | None,
    store: StoreCalls,
    tracing: RunTracing,
    run_id: str,
    *,
    requested: bool,
) -> Opened:
    journal = await store.load_existing(run_id)
    return opened(tree, context, store, tracing, run_id, journal, requested=requested)


def opened(
    tree: Tree,
    context: TreeContext | None,
    store: StoreCalls,
    tracing: RunTracing,
    run_id: str,
    journal: Journal,
    *,
    requested: bool,
) -> Opened:
    member = _member_of(tree, run_id, journal)
    node_tracing = (
        tracing
        if requested
        else tracing.child_run(None, member.name, member.wiring.capture_content, run_id)
    )
    resumption = None
    loop_context = context
    stream = None
    if context is not None:
        if isinstance(member, TreeAgent) and journal.parent is not None:
            resumption = context.child_resumption(member)
            loop_context = context.under(member)
            stream = loop_context.run_stream(run_id)
        else:
            resumption = Resumption(context.session.doc, context.session.root_bearers)
    try:
        loop, replayed_doc = _replayed(
            store,
            run_id,
            journal,
            member.wiring,
            node_tracing,
            loop_context,
            resumption,
            stream,
        )
    except Exception:
        if not requested:
            node_tracing.end()
        raise
    return Opened(loop, replayed_doc, journal, owns_tracing=not requested)


def check_hop(source: str, chain: Sequence[str]) -> None:
    if len(chain) == MAX_HANDOFF_HOPS:
        raise JournalError(f"run {source!r} hands off beyond {MAX_HANDOFF_HOPS} hops")


async def handoff_target(
    tree: Tree,
    context: TreeContext | None,
    store: StoreCalls,
    source: RunLoop,
    result: RunResult,
) -> Opened:
    [target] = result.handed_off_to
    effects = [
        child.effect
        for child in result.children
        if child.run_id == target and child.mode == HANDOFF
    ]
    if len(effects) != 1:
        raise CoreDefect(
            f"run {source.run_id!r} handed off to {target!r} without one handoff child"
        )
    journal = await store.load(target)
    if journal is None or journal.parent != Parent(source.run_id, effects[0]):
        raise JournalError(
            f"run {source.run_id!r} handed off to {target!r}, "
            "which is not its linked child"
        )
    return opened(
        tree, context, store, source.tracing, target, journal, requested=False
    )


async def through_handoffs(
    context: TreeContext,
    store: StoreCalls,
    node: Node,
    follow: Callable[[Opened], Node] = Opened.resuming,
) -> Outcome:
    outcome = await node.settle()
    source = node.loop
    chain: list[str] = []
    spent = [outcome.spent]
    while outcome.result.handed_off_to:
        check_hop(source.run_id, chain)
        target = source.take_handoff()
        if target is None:
            handed_to = await handoff_target(
                context.tree, context, store, source, outcome.result
            )
            target = follow(handed_to)
        chain.append(target.loop.run_id)
        outcome = await target.settle()
        spent.append(outcome.spent)
        source = target.loop
    if not chain:
        return outcome
    return Outcome(
        replace(outcome.result, handed_off_to=tuple(chain)), summed_spent(spent)
    )


class TreeChildRuns:
    def __init__(
        self,
        context: TreeContext,
        store: StoreCalls,
        tracing: RunTracing,
        run_id: str,
        calls: ChildCalls,
    ) -> None:
        self._context = context
        self._store = store
        self._tracing = tracing
        self._run_id = run_id
        self._calls = calls

    def run(
        self, child: ChildEffect, hand_off: Callable[[Node], None]
    ) -> Coroutine[Any, Any, Completion]:
        tracing = self._child_tracing(
            child.seq,
            child.agent,
            self._calls.tool_of_call(child.call_id, child.agent),
            child.call_id,
            child.run_id,
            step=child.step,
        )
        return self._run_child(child, tracing, hand_off)

    def close(
        self, live: ChildRun, running: asyncio.Task[Completion] | None
    ) -> Coroutine[Any, Any, Completion]:
        tracing = self._child_tracing(
            live.effect,
            live.agent,
            self._calls.tool_of_child(live.effect, live.agent),
            None,
            live.run_id,
            step=None,
        )
        return self._close_child(live, tracing, running)

    def journaled(self, entries: Sequence[str]) -> None:
        self._calls.record(entries)

    def _child_tracing(
        self,
        seq: int,
        agent: str,
        tool: str,
        call_id: str | None,
        run_id: str,
        *,
        step: str | None,
    ) -> RunTracing:
        member = self._context.tree.members.get(agent)
        if member is None:
            raise CoreDefect(
                f"core started a child of an agent outside the tree: {agent!r}"
            )
        self._tracing.child_dispatched(seq, call_id, tool, step)
        return self._tracing.child_run(
            seq, member.name, member.wiring.capture_content, run_id
        )

    async def _close_child(
        self,
        live: ChildRun,
        tracing: RunTracing,
        running: asyncio.Task[Completion] | None,
    ) -> Completion:
        try:
            if running is not None:
                running.cancel()
                await asyncio.wait({running})
            journal = await self._store.load(live.run_id)
            if journal is None:
                return never_started_closed(live.effect)
            if journal.parent != Parent(self._run_id, live.effect):
                self._tracing.child_conflict(live.run_id)
                return refused(live.effect, CHILD_CONFLICT)
            node = opened(
                self._context.tree,
                self._context,
                self._store,
                tracing,
                live.run_id,
                journal,
                requested=True,
            )
            outcome = await through_handoffs(
                self._context,
                self._store,
                node.closing(None),
                lambda target: target.closing(None),
            )
            return child_result(live.effect, outcome)
        except RUN_FAILURES as error:
            tracing.failed(error)
            raise
        finally:
            tracing.end()

    async def _run_child(
        self,
        child: ChildEffect,
        tracing: RunTracing,
        hand_off: Callable[[Node], None],
    ) -> Completion:
        handed_off = False
        try:
            node = await self._open_child(child, tracing)
            if isinstance(node, str):
                return refused(child.seq, node)
            if child.mode == HANDOFF:
                hand_off(node.owning_tracing())
                handed_off = True
                return {"type": "child_created", "effect": child.seq}
            outcome = await through_handoffs(self._context, self._store, node)
            return child_result(child.seq, outcome)
        except RUN_FAILURES as error:
            tracing.failed(error)
            raise
        finally:
            if not handed_off:
                tracing.end()

    async def _open_child(self, child: ChildEffect, tracing: RunTracing) -> Node | str:
        member = self._context.tree.members[child.agent]
        try:
            return await self._create_child(child, member, tracing)
        except TenantRunCap:
            return TENANT_RUN_CAP
        except RunConflict:
            return await self._adopt_child(child, member, tracing)

    async def _adopt_child(
        self, child: ChildEffect, member: TreeAgent, tracing: RunTracing
    ) -> Node | str:
        journal = await self._store.load(child.run_id)
        if journal is None or journal.parent != Parent(self._run_id, child.seq):
            self._tracing.child_conflict(child.run_id)
            return CHILD_CONFLICT
        child_context = self._context.under(member)
        loop, replayed_doc = _replayed(
            self._store,
            child.run_id,
            journal,
            member.wiring,
            tracing,
            child_context,
            self._context.child_resumption(member),
            child_context.run_stream(child.run_id),
        )
        return Node(loop, lambda: loop.resume(replayed_doc), owns_tracing=False)

    async def _create_child(
        self, child: ChildEffect, member: TreeAgent, tracing: RunTracing
    ) -> Node:
        try:
            core, doc = start_core(
                {**child.start, "session": self._context.child_session(member)}
            )
        except StartError as rejected:
            raise CoreDefect(
                f"core rejected the start it built for child {child.run_id!r}"
            ) from rejected
        tracing.run_started(doc.entries[0])
        member.wiring.providers.check(doc.providers)
        journal_version = doc_count(child.start.get("v"), "child_run.start.v")
        epoch = await self._store.create(
            child.run_id,
            doc.entries,
            journal_version,
            closes=settles(doc),
            parent=Parent(self._run_id, child.seq),
        )
        tracing.observe(doc.events)
        child_context = self._context.under(member)
        loop = new_loop(
            member.wiring,
            tracing,
            self._store,
            core,
            child.run_id,
            epoch,
            next_seq=len(doc.entries),
            journal_version=journal_version,
            bearers=self._context.session.bearers[member.name],
            context=child_context,
            entries=doc.entries,
            stream=child_context.run_stream(child.run_id),
        )
        return Node(loop, lambda: loop.drive(doc, doc.effects), owns_tracing=False)


def _member_of(tree: Tree, run_id: str, journal: Journal) -> TreeAgent | TreeWorkflow:
    if journal.parent is None:
        return tree.root
    name = doc_string(
        journaled_agent(journal.entries[0]).get("name"), "run_started.agent.name"
    )
    member = tree.members.get(name)
    if member is None:
        raise AgentMismatch(
            f"run {run_id!r} journaled agent {name!r}, which this agent's tree lacks"
        )
    return member


def _replayed(
    store: StoreCalls,
    run_id: str,
    journal: Journal,
    wiring: Wiring,
    tracing: RunTracing,
    context: TreeContext | None,
    resumption: Resumption | None,
    stream: DocStream | None,
) -> tuple[RunLoop, Doc]:
    core = CoreRun()
    try:
        if resumption is None:
            replayed = core.replay(journal.entries)
        else:
            replayed = core.resume(journal.entries, resumption.session)
    except CoreRejected as rejected:
        raise journal_rejection(rejected) from rejected
    tracing.run_started(journal.entries[0])
    check_wiring_covers(run_id, journaled_node(journal.entries[0]), wiring)
    loop = new_loop(
        wiring,
        tracing,
        store,
        core,
        run_id,
        journal.epoch,
        next_seq=len(journal.entries),
        journal_version=journal.journal_version,
        bearers=NO_BEARERS if resumption is None else resumption.bearers,
        context=context,
        entries=journal.entries,
        stream=stream,
    )
    return loop, replayed
