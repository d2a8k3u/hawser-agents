import type { CoreInput, CoreRun, Doc, ToolCall } from "./core.ts";
import { submitDecision } from "./core-calls.ts";
import { isApprovalRequest } from "./doc-state.ts";
import { ApprovalNotPending } from "./errors.ts";

export type ApprovalDecision =
  | { readonly callId: string; readonly approved: true; readonly actor: string | undefined }
  | {
      readonly callId: string;
      readonly approved: false;
      readonly reason: string | undefined;
      readonly actor: string | undefined;
    };

export type Decided = { readonly effect: number; readonly doc: Doc };

function requirePendingApproval(runId: string, resumed: Doc, callId: string): ToolCall {
  const requested = resumed.effects.filter(isApprovalRequest).find((effect) => effect.call_id === callId);
  if (requested === undefined) {
    throw new ApprovalNotPending(`run ${runId} has no pending approval for call ${callId}`);
  }
  return requested;
}

export function withActor(input: CoreInput, actor: string | undefined): CoreInput {
  return actor === undefined ? input : { ...input, actor };
}

function approvalInput(effect: number, decision: ApprovalDecision): CoreInput {
  if (decision.approved || decision.reason === undefined) {
    return withActor({ type: "approval", effect, approved: decision.approved }, decision.actor);
  }
  return withActor({ type: "approval", effect, approved: false, reason: decision.reason }, decision.actor);
}

export function decide(core: CoreRun, runId: string, resumed: Doc, decision: ApprovalDecision): Decided {
  const effect = requirePendingApproval(runId, resumed, decision.callId).seq;
  return { effect, doc: submitDecision(core, runId, approvalInput(effect, decision)) };
}
