import type { CoreApproval, CoreChild, CoreInput, CoreResult, CoreSpent, Doc, ToolCall } from "./core.ts";
import { isApprovalRequest } from "./doc-state.ts";
import { CoreDefect } from "./errors.ts";
import type { ChildRun, PendingApproval, ProviderFailure, RunResult } from "./result.ts";

const CHILD_RESULT = "child_result";
const CLOSED = "closed";

export const NOTHING_SPENT: CoreSpent = Object.freeze({ model_calls: 0, steps: 0, tokens: 0, tools: Object.freeze({}) });

export type Settled = { readonly result: RunResult; readonly spent: CoreSpent | undefined };

function sumCounts(
  first: Readonly<Record<string, number>>,
  second: Readonly<Record<string, number>>,
): Readonly<Record<string, number>> {
  const summed: Record<string, number> = { ...first };
  for (const [name, count] of Object.entries(second)) {
    summed[name] = (summed[name] ?? 0) + count;
  }
  return summed;
}

function chainSpent(source: CoreSpent | undefined, target: CoreSpent | undefined): CoreSpent | undefined {
  if (source === undefined || target === undefined) {
    return source ?? target;
  }
  return {
    model_calls: source.model_calls + target.model_calls,
    steps: source.steps + target.steps,
    tokens: source.tokens + target.tokens,
    tools: sumCounts(source.tools, target.tools),
  };
}

export function handedOff(source: Settled, targetRunId: string, target: Settled): Settled {
  return {
    result: Object.freeze({ ...target.result, handedOffTo: Object.freeze([targetRunId, ...target.result.handedOffTo]) }),
    spent: chainSpent(source.spent, target.spent),
  };
}

export function pendingApproval(effect: ToolCall): PendingApproval {
  return { callId: effect.call_id, tool: effect.tool, arguments: effect.arguments };
}

export function pendingApprovals(doc: Doc): readonly PendingApproval[] {
  return doc.effects.filter(isApprovalRequest).map(pendingApproval);
}

function sameApprovals(recorded: readonly CoreApproval[], reported: readonly CoreApproval[]): boolean {
  return (
    recorded.length === reported.length &&
    recorded.every(
      (approval, index) => approval.run_id === reported[index].run_id && approval.call_id === reported[index].call_id,
    )
  );
}

export function stillSuspended(recorded: CoreChild | undefined, reported: RunResult): boolean {
  return (
    recorded?.status === "suspended" &&
    reported.status === "suspended" &&
    sameApprovals(recorded.approvals, suspendedApprovals(reported))
  );
}

export function runSnapshot(
  runId: string,
  doc: Doc,
  approvals: readonly PendingApproval[],
  journalVersion: number,
): RunResult {
  const { status, result } = doc;
  if (result === undefined) {
    throw new CoreDefect(`run ${runId} has no result in status ${status}`);
  }
  return Object.freeze({
    runId,
    status,
    output: result.output,
    reason: result.reason,
    usage: Object.freeze({ inputTokens: result.usage.input_tokens, outputTokens: result.usage.output_tokens }),
    pendingApprovals: status === "suspended" ? Object.freeze([...approvals]) : Object.freeze([]),
    journalVersion,
    children: childRuns(result.children ?? []),
    handedOffTo: Object.freeze([...(result.handed_off_to ?? [])]),
    failure: providerFailure(result.failure),
  });
}

function providerFailure(failure: CoreResult["failure"]): ProviderFailure | undefined {
  if (failure === undefined) {
    return undefined;
  }
  return Object.freeze({ status: failure.status, code: failure.code, text: failure.text });
}

function childRuns(children: readonly CoreChild[]): readonly ChildRun[] {
  return Object.freeze(
    children.map(({ run_id: runId, effect, agent, mode, status, approvals }) =>
      Object.freeze({
        runId,
        effect,
        agent,
        mode,
        status,
        approvals: Object.freeze(
          approvals.map(({ run_id: approvalRunId, call_id: callId }) => Object.freeze({ runId: approvalRunId, callId })),
        ),
      }),
    ),
  );
}

function runResult(
  runId: string,
  doc: Doc,
  approvals: readonly PendingApproval[],
  journalVersion: number,
): RunResult {
  if (doc.status === "running") {
    throw new CoreDefect(`run ${runId} ended without a result in status ${doc.status}`);
  }
  return runSnapshot(runId, doc, approvals, journalVersion);
}

export function settled(runId: string, doc: Doc, approvals: readonly PendingApproval[], journalVersion: number): Settled {
  return { result: runResult(runId, doc, approvals, journalVersion), spent: doc.result?.spent };
}

export function resultOf({ result }: Settled): RunResult {
  return result;
}

function suspendedApprovals({ runId, pendingApprovals, children }: RunResult): readonly CoreApproval[] {
  return [
    ...pendingApprovals.map(({ callId }) => ({ run_id: runId, call_id: callId })),
    ...children.flatMap(({ approvals }) => approvals.map((approval) => ({ run_id: approval.runId, call_id: approval.callId }))),
  ];
}

export function childResult(effect: number, { result, spent }: Settled): CoreInput {
  if (spent === undefined) {
    throw new CoreDefect(`child run ${result.runId} reported no spent budget`);
  }
  const chain = result.handedOffTo.length === 0 ? {} : { handed_off_to: result.handedOffTo };
  switch (result.status) {
    case "completed":
      return { type: CHILD_RESULT, effect, status: result.status, output: result.output, spent, ...chain };
    case "stopped":
      return { type: CHILD_RESULT, effect, status: result.status, code: result.reason, spent, ...chain };
    case "suspended":
      return { type: CHILD_RESULT, effect, status: result.status, approvals: suspendedApprovals(result), spent };
    case "running":
      throw new CoreDefect(`child run ${result.runId} settled while running`);
  }
}

export function refusedChild(effect: number, code: string): CoreInput {
  return { type: CHILD_RESULT, effect, status: "refused", code };
}

export function closedChild(effect: number, spent: CoreSpent | undefined): CoreInput {
  if (spent === undefined) {
    throw new CoreDefect(`closed child of effect ${effect} reported no spent budget`);
  }
  return { type: CHILD_RESULT, effect, status: "stopped", code: CLOSED, spent };
}

export function childEffect(runId: string, doc: Doc, childRunId: string): number {
  const child = doc.result?.children?.find((recorded) => recorded.run_id === childRunId);
  if (child === undefined) {
    throw new CoreDefect(`core closes child ${childRunId} that run ${runId} never started`);
  }
  return child.effect;
}
