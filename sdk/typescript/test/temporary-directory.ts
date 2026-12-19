import type { TestContext } from "node:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const DIRECTORY_PREFIX = "hawser-agents-test-";

export function temporaryDirectory(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), DIRECTORY_PREFIX));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return directory;
}
