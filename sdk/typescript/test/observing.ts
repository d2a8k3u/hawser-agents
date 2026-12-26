import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

const OBSERVATION_TIMEOUT_MS = 5_000;
const OBSERVATION_POLL_MS = 10;

export async function until(seen: () => boolean): Promise<void> {
  const deadline = performance.now() + OBSERVATION_TIMEOUT_MS;
  while (!seen()) {
    assert.ok(performance.now() < deadline, "the awaited observation never happened");
    await sleep(OBSERVATION_POLL_MS);
  }
}

export function isAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ESRCH") {
      return false;
    }
    throw error;
  }
  return true;
}
