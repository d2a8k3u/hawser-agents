import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { SCRATCH_PARENT_VAR, runWithTimeout, scratchDirectory } from "../live/live-guards.ts";

const HANG_MS = 2_000;
const SHORT_TIMEOUT_MS = 50;
const OWNER_ONLY = 0o700;

test("scratch directories are private and unpredictable", () => {
  const parent = mkdtempSync(join(tmpdir(), "live-guards-parent-"));
  process.env[SCRATCH_PARENT_VAR] = parent;

  const first = scratchDirectory();
  const second = scratchDirectory();
  delete process.env[SCRATCH_PARENT_VAR];

  assert.notEqual(first, second);
  assert.equal(join(first, ".."), parent);
  assert.equal(statSync(first).mode & 0o777, OWNER_ONLY);
  assert.equal(statSync(second).mode & 0o777, OWNER_ONLY);
});

test("a run that outlasts the timeout rejects with the run limit", async () => {
  const hanging = new Promise<string>((resolve) => setTimeout(() => resolve("late"), HANG_MS).unref());

  await assert.rejects(runWithTimeout(() => hanging, SHORT_TIMEOUT_MS), /run exceeded 0\.05 s/);
});
