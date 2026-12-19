import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";

import type { ChildOutcome } from "./crash-child.ts";

export const CHILD_BUDGET_MS = 60_000;

export type Execution = { readonly pid: number; readonly key: string };

export class Child {
  readonly #process: ChildProcessWithoutNullStreams;
  readonly #closed: Promise<void>;
  #changed = Promise.withResolvers<void>();
  #stdout = "";
  #stderr = "";
  #exit: { readonly code: number | null; readonly signal: NodeJS.Signals | null } | undefined;

  constructor(t: TestContext, entry: string, args: readonly string[]) {
    this.#process = spawn(process.execPath, [entry, ...args], { timeout: CHILD_BUDGET_MS, killSignal: "SIGKILL" });
    this.#process.stdout.on("data", (chunk: Buffer) => {
      this.#stdout += chunk.toString("utf8");
      this.#notify();
    });
    this.#process.stderr.on("data", (chunk: Buffer) => {
      this.#stderr += chunk.toString("utf8");
    });
    const closed = Promise.withResolvers<void>();
    this.#closed = closed.promise;
    this.#process.once("close", (code, signal) => {
      this.#exit = { code, signal };
      this.#notify();
      closed.resolve();
    });
    t.after(() => this.kill());
  }

  get closed(): Promise<void> {
    return this.#closed;
  }

  async signalled(name: string): Promise<boolean> {
    for (;;) {
      if (this.#lines().includes(name)) {
        return true;
      }
      if (this.#exit !== undefined) {
        return false;
      }
      await this.#changed.promise;
    }
  }

  release(): void {
    this.#process.stdin.end("go\n");
  }

  async kill(): Promise<void> {
    this.#process.kill("SIGKILL");
    await this.#closed;
  }

  async outcome(): Promise<ChildOutcome> {
    await this.#closed;
    assert.deepEqual(this.#exit, { code: 0, signal: null }, `child failed: ${this.#stderr}`);
    return JSON.parse(this.#lines().at(-1) ?? "") as ChildOutcome;
  }

  #lines(): string[] {
    return this.#stdout.split("\n").filter((line) => line !== "");
  }

  #notify(): void {
    const changed = this.#changed;
    this.#changed = Promise.withResolvers<void>();
    changed.resolve();
  }
}

export function executions(executionLog: string): Execution[] {
  if (!existsSync(executionLog)) {
    return [];
  }
  return readFileSync(executionLog, "utf8")
    .split("\n")
    .filter((line) => line !== "")
    .map((line) => {
      const [pid, key] = line.split(" ");
      return { pid: Number(pid), key };
    });
}
