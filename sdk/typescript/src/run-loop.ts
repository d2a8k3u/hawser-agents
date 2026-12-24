import { untilAborted } from "./cancel.ts";
import { CHILD_CONFLICT, isLinkedTo, startedAgentName, type ChildRuns, type HandoffTarget } from "./child-runs.ts";
import { Completions, UNCHANGED, type Completion } from "./completion.ts";
import {
  CoreRejected,
  INVALID_INPUT,
  type ChildRunCall,
  type CloseChild,
  type CoreChild,
  type CoreInput,
  type CoreRun,
  type Doc,
  type Effect,
  type ModelCall,
  type ToolCall,
} from "./core.ts";
import { runnerInputDefect } from "./core-calls.ts";
import type { Decided } from "./approvals.ts";
import type { StreamPauses } from "./deadline.ts";
import { closesRun, isApprovalRequest, isChildRun, isCloseChild, isHalted, recordedChild } from "./doc-state.ts";
import { CoreDefect } from "./errors.ts";
import { calledToolNames } from "./journal-reading.ts";
import { logWarning } from "./log.ts";
import type { RunEndpoints, StreamBatchSink } from "./providers.ts";
import type { PendingApproval } from "./result.ts";
import {
  childEffect,
  childResult,
  closedChild,
  handedOff,
  NOTHING_SPENT,
  pendingApproval,
  refusedChild,
  settled,
  stillSuspended,
  type Settled,
} from "./run-result.ts";
import type { StoreCalls } from "./store-calls.ts";
import { docRunEvents, type ChildSink } from "./stream.ts";
import type { ToolOutcome } from "./tool.ts";
import { ToolEffects } from "./tool-effects.ts";
import { rejectedOutput } from "./tool-output.ts";
import type { RunTracing } from "./tracing.ts";
import { isWorkflow, type ChildStream, type RunRoot, type WiredNode } from "./tree-wiring.ts";

const CONTINUE: CoreInput = { type: "continue" };

export type DocSink = (doc: Doc, pauses?: StreamPauses) => Promise<void>;

export type RunControl = { readonly signal?: AbortSignal; readonly stream?: DocSink; readonly children?: ChildSink };

export function childStream({ sink, path }: ChildStream, runId: string): DocSink {
  return async (doc, pauses) => {
    for (const event of docRunEvents(doc)) {
      await sink({ type: "child", path, runId, event }, pauses);
    }
  };
}

export type Claimed = {
  readonly tenant: string;
  readonly runId: string;
  readonly journalVersion: number;
  readonly epoch: number;
  readonly entries: readonly string[];
};

type ChildDriver = { readonly superseded: AbortController; readonly task: Promise<Completion> };

export class RunLoop {
  readonly #children: ChildRuns;
  readonly #store: StoreCalls;
  readonly #setup: RunRoot;
  readonly #tracing: RunTracing;
  readonly #core: CoreRun;
  readonly #claimed: Claimed;
  readonly #endpoints: RunEndpoints;
  readonly #control: RunControl;
  readonly #runId: string;
  readonly #tools: ToolEffects;
  #nextSeq: number;
  #running = 0;
  readonly #completions = new Completions();
  readonly #inFlight = new AbortController();
  readonly #pendingChildren = new Set<Promise<unknown>>();
  readonly #approvals: PendingApproval[] = [];
  #handoffTarget: HandoffTarget | undefined;
  readonly #drivers = new Map<string, ChildDriver>();
  readonly #calledTools: Map<string, string>;

  constructor(
    children: ChildRuns,
    store: StoreCalls,
    { setup, bearers }: WiredNode,
    tracing: RunTracing,
    core: CoreRun,
    claimed: Claimed,
    endpoints: RunEndpoints,
    control: RunControl,
  ) {
    this.#children = children;
    this.#store = store;
    this.#setup = setup;
    this.#tracing = tracing;
    this.#core = core;
    this.#claimed = claimed;
    this.#endpoints = endpoints;
    this.#control = control;
    this.#runId = claimed.runId;
    this.#tools = new ToolEffects(setup, bearers, tracing, claimed.tenant, claimed.runId);
    this.#nextSeq = claimed.entries.length;
    this.#calledTools = new Map(calledToolNames(claimed.entries));
  }

  async resume(resumed: Doc, decided: Decided | undefined): Promise<Settled> {
    await this.#record(resumed);
    if (decided !== undefined) {
      await this.#record(decided.doc);
      const stillOutstanding = resumed.effects.filter((effect) => effect.seq !== decided.effect);
      return this.drive(decided.doc, [...stillOutstanding, ...decided.doc.effects]);
    }
    if (!isHalted(resumed)) {
      return this.drive(resumed);
    }
    const continued = this.#submit(CONTINUE);
    await this.#record(continued);
    return this.drive(continued, [...resumed.effects, ...continued.effects]);
  }

  async close(resumed: Doc, closed: Doc | undefined): Promise<Settled> {
    if (closed === undefined) {
      await this.#record(resumed);
      return this.drive(resumed);
    }
    await this.#record({
      ...closed,
      entries: [...resumed.entries, ...closed.entries],
      events: [...(resumed.events ?? []), ...(closed.events ?? [])],
    });
    this.#tracing.closed();
    return this.drive(closed);
  }

  async drive(first: Doc, effects: readonly Effect[] = first.effects): Promise<Settled> {
    const source = await this.#driveOwn(first, effects);
    const target = this.#handoffTarget;
    if (target === undefined) {
      return source;
    }
    const { child, context } = target;
    return handedOff(source, child.runId, await this.#children.drive(child, this.#control.signal, context));
  }

  async #driveOwn(first: Doc, effects: readonly Effect[]): Promise<Settled> {
    let doc = first;
    try {
      this.#dispatch(doc, effects);
      while (doc.status === "running" || (doc.status === "suspended" && this.#running > 0)) {
        if (this.#running === 0) {
          throw new CoreDefect(`run ${this.#runId} is running with no effect in flight`);
        }
        const completion = await untilAborted(this.#completions.next(), this.#control.signal);
        this.#running -= 1;
        if (completion.kind === "unchanged") {
          continue;
        }
        doc = this.#feed(completion);
        await this.#record(doc);
        await this.#emit(doc);
        this.#dispatch(doc, doc.effects);
      }
      return settled(this.#runId, doc, this.#approvals, this.#claimed.journalVersion);
    } finally {
      this.#inFlight.abort();
      this.#tools.abort();
      await Promise.allSettled(this.#pendingChildren);
    }
  }

  async #emit(doc: Doc, pauses?: StreamPauses): Promise<void> {
    const { stream } = this.#control;
    if (stream === undefined) {
      return;
    }
    await stream(doc, pauses);
  }

  #streamSink(effect: ModelCall): StreamBatchSink {
    let stallReported = false;
    return async (batch, pauses) => {
      await this.#emit(this.#submit({ type: "model_stream", effect: effect.seq, events: batch }), pauses);
      if (pauses.spent && !stallReported) {
        stallReported = true;
        this.#tracing.streamConsumerStalled(effect.model);
      }
    };
  }

  #feed(completion: Exclude<Completion, { readonly kind: "unchanged" }>): Doc {
    switch (completion.kind) {
      case "failed":
        throw completion.error;
      case "input":
        return this.#submit(completion.input);
      case "handoff":
        this.#handoffTarget = completion.target;
        return this.#submit({ type: "child_created", effect: completion.effect });
      case "tool":
        return this.#submitToolResult(completion.effect, completion.outcome);
    }
  }

  #submitToolResult(effect: number, outcome: ToolOutcome): Doc {
    const input = { type: "tool_result", effect, ...outcome } as const;
    if (!("output" in outcome)) {
      return this.#submit(input);
    }
    try {
      return this.#core.submit(input);
    } catch (error) {
      if (!(error instanceof CoreRejected && error.kind === INVALID_INPUT)) {
        throw this.#defect(error);
      }
      return this.#submit({ type: "tool_result", effect, ...rejectedOutput(error.message) });
    }
  }

  #submit(input: CoreInput): Doc {
    try {
      return this.#core.submit(input);
    } catch (error) {
      throw this.#defect(error);
    }
  }

  #defect(error: unknown): unknown {
    return error instanceof CoreRejected ? runnerInputDefect(this.#runId, error) : error;
  }

  async #record(doc: Doc): Promise<void> {
    for (const [callId, tool] of calledToolNames(doc.entries)) {
      this.#calledTools.set(callId, tool);
    }
    if (doc.entries.length > 0) {
      const { tenant, epoch } = this.#claimed;
      await this.#store.append(tenant, this.#runId, epoch, this.#nextSeq, doc.entries, closesRun(doc));
      this.#nextSeq += doc.entries.length;
    }
    this.#tracing.observe(doc.events);
  }

  #dispatch(doc: Doc, effects: readonly Effect[]): void {
    const closing = new Set(effects.filter(isCloseChild).map((effect) => effect.run_id));
    for (const effect of effects) {
      if (isApprovalRequest(effect)) {
        this.#approvals.push(pendingApproval(effect));
        continue;
      }
      if (isChildRun(effect) && closing.has(effect.run_id)) {
        continue;
      }
      this.#running += 1;
      this.#task(doc, effect).then(
        (completion) => this.#completions.push(completion),
        (error: unknown) => this.#completions.push({ kind: "failed", error }),
      );
    }
  }

  #task(doc: Doc, effect: Effect): Promise<Completion> {
    switch (effect.type) {
      case "model_call":
        return this.#callModel(effect);
      case "child_run":
        return this.#driven(effect, recordedChild(doc, effect.seq));
      case "close_child":
        return this.#tracked(this.#closeChild(effect, childEffect(this.#runId, doc, effect.run_id)));
      case "tool_call":
        return this.#tools.run(effect);
      case "tool_interrupted":
        return this.#interrupted(effect);
      default:
        throw new CoreDefect(`core returned unknown effect type ${effect.type} in run ${this.#runId}`);
    }
  }

  async #interrupted({ seq, call_id, tool }: ToolCall): Promise<Completion> {
    logWarning("tool_interrupted", { run_id: this.#runId, call_id, tool });
    return { kind: "input", input: { type: "tool_interrupted", effect: seq } };
  }

  #tracked(task: Promise<Completion>): Promise<Completion> {
    this.#pendingChildren.add(task);
    const untrack = (): void => {
      this.#pendingChildren.delete(task);
    };
    task.then(untrack, untrack);
    return task;
  }

  #driven(effect: ChildRunCall, recorded: CoreChild | undefined): Promise<Completion> {
    const superseded = new AbortController();
    const task = this.#tracked(this.#runChild(effect, recorded, superseded.signal));
    this.#drivers.set(effect.run_id, { superseded, task });
    const forget = (): void => {
      if (this.#drivers.get(effect.run_id)?.task === task) {
        this.#drivers.delete(effect.run_id);
      }
    };
    task.then(forget, forget);
    return task;
  }

  async #closeChild({ run_id: runId }: CloseChild, effect: number): Promise<Completion> {
    const driver = this.#drivers.get(runId);
    if (driver !== undefined) {
      driver.superseded.abort();
      await Promise.allSettled([driver.task]);
    }
    const journal = await this.#store.load(this.#claimed.tenant, runId);
    if (journal === undefined) {
      return { kind: "input", input: closedChild(effect, NOTHING_SPENT) };
    }
    if (!isLinkedTo(journal, { runId: this.#runId, effect })) {
      this.#tracing.childConflict(runId);
      return { kind: "input", input: refusedChild(effect, CHILD_CONFLICT) };
    }
    const closed = await this.#children.close(runId, journal, this.#inFlight.signal);
    return { kind: "input", input: closedChild(effect, closed.spent) };
  }

  #childTool(effect: ChildRunCall): string {
    const calledTool = effect.mode === "step" ? undefined : this.#calledTools.get(effect.call_id);
    return calledTool ?? startedAgentName(effect.start, effect.run_id);
  }

  async #runChild(effect: ChildRunCall, recorded: CoreChild | undefined, superseded: AbortSignal): Promise<Completion> {
    const context = this.#tracing.childCalled(effect, this.#childTool(effect));
    const prepared = await this.#children.prepare(this.#runId, effect);
    if (superseded.aborted) {
      return UNCHANGED;
    }
    if (prepared.kind === "refused") {
      if (prepared.code === CHILD_CONFLICT) {
        this.#tracing.childConflict(effect.run_id);
      }
      return { kind: "input", input: refusedChild(effect.seq, prepared.code) };
    }
    if (effect.mode === "handoff") {
      return { kind: "handoff", effect: effect.seq, target: { child: prepared, context } };
    }
    let childSettled: Settled;
    try {
      const signal = AbortSignal.any([this.#inFlight.signal, superseded]);
      childSettled = await this.#children.drive(prepared, signal, context);
    } catch (error) {
      if (superseded.aborted) {
        return UNCHANGED;
      }
      throw error;
    }
    if (superseded.aborted || stillSuspended(recorded, childSettled.result)) {
      return UNCHANGED;
    }
    return { kind: "input", input: childResult(effect.seq, childSettled) };
  }

  async #callModel(effect: ModelCall): Promise<Completion> {
    const setup = this.#setup;
    if (isWorkflow(setup)) {
      throw new CoreDefect(`core called a model in workflow run ${this.#runId}`);
    }
    this.#tracing.modelCalled(effect);
    const onStream = this.#control.stream === undefined ? undefined : this.#streamSink(effect);
    const result = await setup.providers.call(
      this.#endpoints,
      effect,
      setup.modelTimeoutsS.get(effect.model),
      { signal: this.#inFlight.signal, onStream },
    );
    return { kind: "input", input: { type: "model_result", effect: effect.seq, ...result } };
  }
}
