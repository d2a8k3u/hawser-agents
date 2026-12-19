import { mkdirSync, mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

export const SCRATCH_PARENT_VAR = "HAWSER_AGENTS_LIVE_DIR";
export const RUN_TIMEOUT_MS = 300_000;
const MS_PER_S = 1_000;

export function scratchDirectory(): string {
  const parent = process.env[SCRATCH_PARENT_VAR];
  if (parent !== undefined) {
    mkdirSync(parent, { recursive: true });
  }
  return mkdtempSync(join(parent ?? tmpdir(), "hawser-agents-live-"));
}

export async function runWithTimeout<T>(run: () => Promise<T>, timeoutMs: number = RUN_TIMEOUT_MS): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const limit = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`run exceeded ${timeoutMs / MS_PER_S} s`)), timeoutMs);
  });
  try {
    return await Promise.race([run(), limit]);
  } finally {
    clearTimeout(timer);
  }
}
