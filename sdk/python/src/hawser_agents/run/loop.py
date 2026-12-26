import asyncio
import logging
from collections.abc import Awaitable, Callable, Coroutine, Sequence
from typing import Any, Protocol

from hawser_agents.core import (
    INVALID_INPUT,
    CoreRejected,
    CoreRun,
    Doc,
    Effect,
    doc_count,
    doc_string,
    rejected_runner_input,
)
from hawser_agents.errors import CoreDefect
from hawser_agents.mcp import Bearers
from hawser_agents.result import ChildRun, PendingApproval, RunResult
from hawser_agents.run.effects import (
    APPROVAL_REQUEST,
    CHILD_RUN,
    CLOSE_CHILD,
    TOOL_INTERRUPTED,
    ChildEffect,
    ToolCall,
    child_effect,
    holds_children,
    pending_approval,
    required_approval_request,
    tool_call,
)
from hawser_agents.run.inputs import (
    ApprovalDecision,
    Completion,
    CoreInput,
    ToolError,
    ToolOutput,
    approval_input,
    close_input,
    rejected_output,
    tool_error,
)
from hawser_agents.run.mcp_effect import call_mcp_tool
from hawser_agents.run.memory_effect import call_memory
from hawser_agents.run.model_effect import call_model
from hawser_agents.run.outcome import (
    RUNNING,
    SETTLED_STATUSES,
    SUSPENDED,
    Outcome,
    child_of,
    is_halted,
    outcome_of,
    settles,
)
from hawser_agents.run.rejections import rejects_actor
from hawser_agents.run.store_calls import StoreCalls
from hawser_agents.run.tool_effect import call_code_tool
from hawser_agents.run.tree import Wiring
from hawser_agents.stream import DocStream
from hawser_agents.tracing import (
    RUN_FAILURES,
    LogFields,
    LogRecord,
    RunTracing,
    log_event,
)


class ChildRuns(Protocol):
    def run(
        self, child: ChildEffect, hand_off: Callable[["Node"], None]
    ) -> Coroutine[Any, Any, Completion]: ...

    def close(
        self, live: ChildRun, running: asyncio.Task[Completion] | None
    ) -> Coroutine[Any, Any, Completion]: ...

    def journaled(self, entries: Sequence[str]) -> None: ...


class Node:
    def __init__(
        self,
        loop: "RunLoop",
        begin: Callable[[], Awaitable[Doc]],
        owns_tracing: bool,
    ) -> None:
        self.loop = loop
        self._begin = begin
        self._owns_tracing = owns_tracing

    def owning_tracing(self) -> "Node":
        return Node(self.loop, self._begin, owns_tracing=True)

    async def settle(self) -> Outcome:
        tracing = self.loop.tracing
        try:
            return self.loop.outcome(await self._begin())
        except RUN_FAILURES as error:
            if self._owns_tracing:
                tracing.failed(error)
            raise
        finally:
            if self._owns_tracing:
                tracing.end()


class RunLoop:
    def __init__(
        self,
        wiring: Wiring,
        tracing: RunTracing,
        store: StoreCalls,
        core: CoreRun,
        run_id: str,
        epoch: int,
        next_seq: int,
        journal_version: int,
        bearers: Bearers,
        children: ChildRuns | None,
        stream: DocStream | None = None,
    ) -> None:
        self._wiring = wiring
        self._stream = stream
        self.tracing = tracing
        self._store = store
        self._core = core
        self.run_id = run_id
        self._epoch = epoch
        self._next_seq = next_seq
        self._journal_version = journal_version
        self._bearers = bearers
        self._children = children
        self._handoff: Node | None = None
        self._child_tasks: dict[str, asyncio.Task[Completion]] = {}
        self._pending: list[PendingApproval] = []
        self._running: set[asyncio.Task[Completion]] = set()
        self._completions: asyncio.Queue[asyncio.Task[Completion]] = asyncio.Queue()

    async def resume(self, replayed: Doc) -> Doc:
        if not _writes_on_resume(replayed):
            return await self.drive(replayed, replayed.effects)
        await self._claim(replayed)
        await self._append(replayed)
        if not is_halted(replayed):
            return await self.drive(replayed, replayed.effects)
        continued = self._submit({"type": "continue"})
        await self._append(continued)
        return await self.drive(continued, continued.effects)

    async def decide(self, replayed: Doc, decision: ApprovalDecision) -> Doc:
        request = required_approval_request(
            self.run_id, replayed.effects, decision.call_id
        )
        decided = self._submit(approval_input(request, decision))
        await self._claim(replayed)
        await self._append(replayed)
        await self._append(decided)
        still_outstanding = [
            effect for effect in replayed.effects if effect is not request
        ]
        return await self.drive(decided, (*still_outstanding, *decided.effects))

    def read(self, replayed: Doc) -> RunResult:
        self._pending = [
            pending_approval(effect)
            for effect in replayed.effects
            if effect.get("type") == APPROVAL_REQUEST
        ]
        return self.outcome(replayed).result

    async def close(self, replayed: Doc, actor: str | None) -> Doc:
        if settles(replayed):
            return replayed
        closed = self._submit(close_input(actor))
        await self._fence_other_owners()
        await self._append(replayed)
        await self._append(closed)
        self.tracing.run_closed()
        if settles(closed):
            return closed
        return await self.drive(closed, closed.effects)

    async def drive(self, doc: Doc, effects: Sequence[Effect]) -> Doc:
        try:
            self._dispatch(effects, doc)
            while not self._settled(doc.status):
                completed = await self._completions.get()
                self._running.discard(completed)
                if completed.cancelled():
                    continue
                doc = self._feed(completed.result())
                await self._append(doc)
                await self._emit(doc)
                self._dispatch(doc.effects, doc)
            return doc
        finally:
            await self._cancel_running()

    def take_handoff(self) -> Node | None:
        target, self._handoff = self._handoff, None
        return target

    def outcome(self, doc: Doc) -> Outcome:
        return outcome_of(doc, self.run_id, self._journal_version, self._pending)

    async def _claim(self, replayed: Doc) -> None:
        self._wiring.check_providers(replayed.providers)
        await self._fence_other_owners()

    async def _fence_other_owners(self) -> None:
        self._epoch = await self._store.claim(self.run_id, self._epoch, self._next_seq)

    def _feed(self, completion: Completion) -> Doc:
        if isinstance(completion, ToolError):
            if completion.timed_out:
                self.tracing.tool_timed_out(completion.seq)
            return self._submit(tool_error(completion.seq, completion.message))
        if not isinstance(completion, ToolOutput):
            return self._submit(completion)
        submitted = {
            "type": "tool_result",
            "effect": completion.seq,
            "output": completion.output,
        }
        try:
            doc = self._core.submit(submitted)
        except CoreRejected as rejected:
            if rejected.kind != INVALID_INPUT:
                raise rejected_runner_input(rejected) from rejected
            return self._submit(rejected_output(completion.seq, rejected.message))
        self.tracing.observe(doc.events)
        return doc

    def _settled(self, status: str) -> bool:
        if status in SETTLED_STATUSES:
            return True
        if self._running:
            return False
        if status == SUSPENDED:
            return True
        raise CoreDefect(f"core reports status {status!r} with no effect in flight")

    def _submit(self, input: CoreInput) -> Doc:
        try:
            doc = self._core.submit(input)
        except CoreRejected as rejected:
            if rejects_actor(rejected):
                raise ValueError(rejected.message) from rejected
            raise rejected_runner_input(rejected) from rejected
        self.tracing.observe(doc.events)
        return doc

    async def _emit(self, doc: Doc) -> None:
        if self._stream is None:
            return
        await self._stream.put_doc(doc)

    async def _append(self, doc: Doc) -> None:
        if not doc.entries:
            return
        await self._store.append(
            self.run_id,
            self._epoch,
            self._next_seq,
            doc.entries,
            closes=settles(doc),
        )
        self._next_seq += len(doc.entries)
        if self._children is not None:
            self._children.journaled(doc.entries)

    def _dispatch(self, effects: Sequence[Effect], doc: Doc) -> None:
        closing = {
            doc_string(effect.get("run_id"), "close_child.run_id")
            for effect in effects
            if effect.get("type") == CLOSE_CHILD
        }
        for effect in effects:
            effect_type = doc_string(effect.get("type"), "effect.type")
            if effect_type == "model_call":
                seq = doc_count(effect.get("seq"), "model_call.seq")
                self.tracing.model_dispatched(seq, effect)
                self._spawn(
                    call_model(
                        seq,
                        effect,
                        self._wiring.model_providers(),
                        self._wiring.model_timeouts_s,
                        self.tracing,
                        self._stream,
                        self._submit,
                    )
                )
            elif effect_type == "tool_call":
                self._dispatch_tool(tool_call(effect))
            elif effect_type == TOOL_INTERRUPTED:
                self._report_interrupted(tool_call(effect))
            elif effect_type == APPROVAL_REQUEST:
                self._pending.append(pending_approval(effect))
            elif effect_type == CHILD_RUN:
                child = child_effect(effect)
                if child.run_id in closing:
                    continue
                task = self._spawn(self._child_runs().run(child, self._hand_off))
                self._child_tasks[child.run_id] = task
            elif effect_type == CLOSE_CHILD:
                live = child_of(
                    doc, doc_string(effect.get("run_id"), "close_child.run_id")
                )
                running = self._child_tasks.pop(live.run_id, None)
                self._spawn(self._child_runs().close(live, running))
            else:
                raise CoreDefect(f"core returned an unknown effect {effect_type!r}")

    def _dispatch_tool(self, call: ToolCall) -> None:
        self.tracing.tool_dispatched(
            call.seq,
            call.call_id,
            call.tool,
            call.arguments,
            None if call.mcp is None else call.mcp.server,
            None if call.memory is None else call.memory.namespace,
        )
        wiring = self._wiring
        if call.memory is not None:
            self._spawn(
                call_memory(
                    call,
                    call.memory,
                    wiring.memory,
                    self._store.tenant,
                    self.run_id,
                    self.tracing,
                )
            )
        elif call.mcp is not None:
            self._spawn(
                call_mcp_tool(
                    call, call.mcp, wiring.mcp, self._store.tenant, self._bearers
                )
            )
        else:
            self._spawn(
                call_code_tool(
                    call,
                    wiring.tools,
                    wiring.tool_timeout_s,
                    wiring.tool_pool,
                    self.tracing,
                    self.run_id,
                )
            )

    def _report_interrupted(self, call: ToolCall) -> None:
        fields: LogFields = {
            "run_id": self.run_id,
            "call_id": call.call_id,
            "tool": call.tool,
        }
        log_event(LogRecord(logging.WARNING, TOOL_INTERRUPTED, fields))
        self._spawn(_interrupted(call.seq))

    def _child_runs(self) -> ChildRuns:
        if self._children is None:
            raise CoreDefect("a read-only replay cannot run children")
        return self._children

    def _hand_off(self, node: Node) -> None:
        self._handoff = node

    def _spawn(self, work: Coroutine[Any, Any, Completion]) -> asyncio.Task[Completion]:
        task = asyncio.create_task(work)
        self._running.add(task)
        task.add_done_callback(self._completions.put_nowait)
        return task

    async def _cancel_running(self) -> None:
        for task in self._running:
            task.cancel()
        await asyncio.gather(*self._running, return_exceptions=True)


async def _interrupted(seq: int) -> Completion:
    return {"type": TOOL_INTERRUPTED, "effect": seq}


def _writes_on_resume(replayed: Doc) -> bool:
    return bool(
        replayed.entries
        or replayed.status == RUNNING
        or holds_children(replayed.effects)
        or is_halted(replayed)
    )
