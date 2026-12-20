import { RunConflict, StoreUnavailable, TenantRunCap } from "../errors.ts";

export type RunOperation = "create" | "load" | "claim" | "append" | "runTree" | "deleteTree";

export function runConflict(operation: RunOperation, runId: string): RunConflict {
  return new RunConflict(`${operation} conflict on run ${runId}`);
}

export function storeUnavailable(operation: RunOperation, runId: string, cause: unknown): StoreUnavailable {
  return new StoreUnavailable(`store unavailable during ${operation} of run ${runId}`, { cause });
}

export function tenantRunCapReached(tenant: string, runId: string): TenantRunCap {
  return new TenantRunCap(`tenant ${tenant} is at its cap of open runs: run ${runId} was not created`);
}
