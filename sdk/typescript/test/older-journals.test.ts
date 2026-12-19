import { describe, test } from "node:test";
import assert from "node:assert/strict";

import { Agent } from "../src/agent.ts";
import { CoreRun } from "../src/core.ts";
import { JournalIncompatible } from "../src/errors.ts";
import type { RunResult } from "../src/result.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT, type Journal } from "../src/stores/store.ts";

const JOURNAL_VERSION_0 = 0;
const MODEL = "gpt-5.5";
const ANSWER = "done";
const CALL_ID = "call_unknown";
const RUN_ID = "older-run";
const FIRST_EPOCH = 1;

type Operation = (agent: Agent) => Promise<RunResult>;

const OPERATIONS: Readonly<Record<string, Operation>> = {
  resume: (agent) => agent.resume(RUN_ID),
  approve: (agent) => agent.approve(RUN_ID, CALL_ID),
  deny: (agent) => agent.deny(RUN_ID, CALL_ID),
  closeRun: (agent) => agent.closeRun(RUN_ID),
};

const READABLE_OPERATIONS: Readonly<Record<string, Operation>> = {
  get: (agent) => agent.get(RUN_ID),
  resume: OPERATIONS["resume"],
  closeRun: OPERATIONS["closeRun"],
};

function version0Entries(finished: boolean): readonly string[] {
  const core = new CoreRun();
  const started = core.start({
    run_id: RUN_ID,
    agent: { name: "assistant", model: MODEL, instructions: "be brief", tools: [], runtime: {} },
    input: "hi",
  });
  if (!finished) {
    return started.entries;
  }
  const answered = core.submit({
    type: "model_result",
    effect: started.effects[0].seq,
    response: { content: [{ type: "text", text: ANSWER }] },
  });
  return [...started.entries, ...answered.entries];
}

async function storeHolding(finished: boolean): Promise<{ readonly store: InMemoryStore; readonly older: Journal }> {
  const store = new InMemoryStore();
  const entries = version0Entries(finished);
  await store.create(DEFAULT_TENANT, RUN_ID, entries, JOURNAL_VERSION_0, finished, undefined);
  return {
    store,
    older: { entries, epoch: FIRST_EPOCH, journalVersion: JOURNAL_VERSION_0, closed: finished, parent: undefined },
  };
}

function agentOver(store: InMemoryStore): Agent {
  return new Agent({ name: "assistant", model: MODEL, instructions: "be brief", store });
}

describe("an in-flight run of an older journal version", () => {
  for (const [name, operate] of Object.entries(OPERATIONS)) {
    test(`${name} cannot continue and leaves the journal alone`, async () => {
      const { store, older } = await storeHolding(false);

      await assert.rejects(operate(agentOver(store)), JournalIncompatible);

      assert.deepEqual(await store.load(DEFAULT_TENANT, RUN_ID), older);
      assert.equal((await agentOver(store).get(RUN_ID)).status, "running");
    });
  }
});

describe("a finished run of an older journal version", () => {
  for (const [name, operate] of Object.entries(READABLE_OPERATIONS)) {
    test(`${name} still reads it and leaves the journal alone`, async () => {
      const { store, older } = await storeHolding(true);

      const result = await operate(agentOver(store));

      assert.deepEqual([result.status, result.output], ["completed", ANSWER]);
      assert.deepEqual(await store.load(DEFAULT_TENANT, RUN_ID), older);
    });
  }
});
