import { test } from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";

import { CoreRejected, CoreRun, type NativeRunClass, type StartDoc } from "../src/core.ts";
import { CoreDefect } from "../src/errors.ts";

const PANIC_PROBE_INPUT = "__panic__";

const ProbeRun = (createRequire(import.meta.url)("../native-probe/hawser_agents_native.node") as { Run: NativeRunClass })
  .Run;

function runtimeStart(input: string): StartDoc {
  return {
    run_id: "core-test",
    agent: { name: "assistant", model: "gpt-5.5", instructions: "", runtime: {}, tools: [] },
    input,
  };
}

class PanicOnProbeInput {
  readonly #probe = new ProbeRun();

  handle(input: string): string {
    return this.#probe.handle(input.includes("panic-me") ? PANIC_PROBE_INPUT : input);
  }
}

test("core error docs raise CoreRejected and the run stays usable", () => {
  const run = new CoreRun();

  assert.throws(
    () => run.start(runtimeStart("   ")),
    (error: unknown) =>
      error instanceof CoreRejected &&
      error.kind === "invalid_input" &&
      error.message === "input: must not be blank" &&
      error.seq === undefined,
  );
  assert.equal(run.start(runtimeStart("Say hello.")).status, "running");
});

test("caught panic becomes CoreDefect, that run refuses calls, other runs continue", () => {
  const panicked = new CoreRun(PanicOnProbeInput);

  assert.throws(() => panicked.start(runtimeStart("panic-me")), CoreDefect);
  assert.throws(() => panicked.start(runtimeStart("Say hello.")), { name: "CoreDefect", message: "core panicked" });

  const other = new CoreRun(PanicOnProbeInput);
  const doc = other.start(runtimeStart("Say hello."));
  assert.equal(doc.status, "running");
  assert.deepEqual(
    doc.effects.map((effect) => effect.type),
    ["model_call"],
  );
});
