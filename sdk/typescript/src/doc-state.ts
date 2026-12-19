import type { ChildRunCall, CloseChild, CoreChild, Doc, Effect, ToolCall } from "./core.ts";

export function isApprovalRequest(effect: Effect): effect is ToolCall {
  return effect.type === "approval_request";
}

export function isHalted(doc: Doc): boolean {
  return doc.status === "suspended" && doc.effects.length === 0;
}

export function closesRun(doc: Doc): boolean {
  return doc.status === "completed" || doc.status === "stopped";
}

export function isChildRun(effect: Effect): effect is ChildRunCall {
  return effect.type === "child_run";
}

export function isCloseChild(effect: Effect): effect is CloseChild {
  return effect.type === "close_child";
}

export function endsWithoutWrite(doc: Doc): boolean {
  return doc.entries.length === 0 && doc.status !== "running" && !isHalted(doc) && !doc.effects.some(isChildRun);
}

export function recordedChild(doc: Doc, effect: number): CoreChild | undefined {
  return doc.result?.children?.find((child) => child.effect === effect);
}
