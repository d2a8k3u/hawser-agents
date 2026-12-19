import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";

import { Agent } from "../src/agent.ts";
import {
  AgentMismatch,
  ApprovalNotPending,
  JournalError,
  RunNotFound,
  StartError,
  StoreUnavailable,
} from "../src/errors.ts";
import { Providers } from "../src/providers.ts";
import type { RunResult } from "../src/result.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT, type Journal, type Store } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import {
  API_KEY,
  entryTypes,
  fake,
  journal,
  openaiAt,
  openaiToolContents,
  recordingClock,
} from "./agent-helpers.ts";
import { OVERLOADED_REPLY, SCRIPT_USAGE, fixture, type Script } from "./fake-provider.ts";

const GUARDED_STEP: Script = { steps: [[{ name: "guarded", arguments: { id: 7 } }]], final: "done", usage: SCRIPT_USAGE };
const PLAIN_AND_GUARDED_STEP: Script = {
  steps: [
    [
      { name: "plain", arguments: {} },
      { name: "guarded", arguments: { id: 7 } },
    ],
  ],
  final: "done",
  usage: SCRIPT_USAGE,
};
const TWO_GUARDED_STEP: Script = {
  steps: [
    [
      { name: "guarded", arguments: { id: 1 } },
      { name: "guarded", arguments: { id: 2 } },
    ],
  ],
  final: "done",
  usage: SCRIPT_USAGE,
};
const ATTEMPTS_PER_MODEL = 4;
const CLAIMED_ONCE_EPOCH = 2;
const JOURNAL_VERSION = 1;

type Scripted = {
  readonly agent: Agent;
  readonly store: InMemoryStore;
  readonly executions: string[];
  readonly requests: () => number;
};

async function scriptedAgent(t: TestContext, script: Script, store = new InMemoryStore()): Promise<Scripted> {
  const server = await fake(t, { script });
  const executions: string[] = [];
  const record = async (_args: unknown, ctx: { readonly idempotencyKey: string }): Promise<string> => {
    executions.push(ctx.idempotencyKey);
    return "ok";
  };
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [
      tool({ name: "plain", description: "Plain", execute: record }),
      tool({ name: "guarded", description: "Guarded", requiresApproval: true, execute: record }),
    ],
    store,
    providers: openaiAt(server.url),
  });
  return { agent, store, executions, requests: () => server.requests.length };
}

async function loaded(store: InMemoryStore, runId: string): Promise<Journal> {
  const stored = await store.load(DEFAULT_TENANT, runId);
  assert.ok(stored !== undefined, `run ${runId} has no journal`);
  return stored;
}

async function resumeThroughApprovals(agent: Agent, runId: string): Promise<RunResult> {
  let result = await agent.resume(runId);
  while (result.status === "suspended" && result.pendingApprovals.length > 0) {
    result = await agent.approve(runId, result.pendingApprovals[0].callId);
  }
  return result;
}

test("unknown run and not pending approval", async (t) => {
  const { agent, store, executions } = await scriptedAgent(t, GUARDED_STEP);
  const suspended = await agent.run("clean up");
  const before = await loaded(store, suspended.runId);

  await assert.rejects(agent.resume("missing-run"), RunNotFound);
  await assert.rejects(agent.approve("missing-run", "call_0_0"), RunNotFound);
  await assert.rejects(agent.deny("missing-run", "call_0_0"), RunNotFound);
  await assert.rejects(agent.approve(suspended.runId, "call_9_9"), ApprovalNotPending);
  await assert.rejects(agent.deny(suspended.runId, "call_9_9", { reason: "no" }), ApprovalNotPending);

  assert.deepEqual(await store.load(DEFAULT_TENANT, suspended.runId), before);
  assert.equal(await store.load(DEFAULT_TENANT, "missing-run"), undefined);
  assert.deepEqual(executions, []);
});

test("agent mismatch and journal error", async (t) => {
  const { agent, store, requests } = await scriptedAgent(t, GUARDED_STEP);
  const suspended = await agent.run("clean up");
  const before = await loaded(store, suspended.runId);
  const requestsBefore = requests();
  const server = await fake(t, { script: GUARDED_STEP });
  const withoutGuarded = new Agent({ name: "assistant", model: "gpt-5.5", store, providers: openaiAt(server.url) });

  await assert.rejects(withoutGuarded.resume(suspended.runId), AgentMismatch);
  await assert.rejects(withoutGuarded.approve(suspended.runId, "call_0_0"), AgentMismatch);

  const [runStarted, modelCalled, modelResponded, approvalRequested] = before.entries;
  const corrupted: Readonly<Record<string, readonly string[]>> = {
    "reordered-decision": [runStarted, modelCalled, approvalRequested, modelResponded],
    "no-run-started": [modelCalled],
    "not-json": [runStarted, "{"],
  };
  for (const [runId, entries] of Object.entries(corrupted)) {
    await store.create(DEFAULT_TENANT, runId, entries, JOURNAL_VERSION, false, undefined);

    await assert.rejects(agent.resume(runId), JournalError, runId);
    await assert.rejects(agent.approve(runId, "call_0_0"), JournalError, runId);

    assert.deepEqual(
      await store.load(DEFAULT_TENANT, runId),
      { entries, epoch: 1, journalVersion: JOURNAL_VERSION, closed: false, parent: undefined },
      runId,
    );
  }
  assert.deepEqual(await store.load(DEFAULT_TENANT, suspended.runId), before);
  assert.equal(requests() + server.requests.length, requestsBefore);
});

test("claim committed with its acknowledgement lost ends as StoreUnavailable and the approval can be retried", async (t) => {
  class ClaimAckDroppedStore extends InMemoryStore {
    #dropped = false;

    override async claim(...args: Parameters<Store["claim"]>): Promise<number> {
      const epoch = await super.claim(...args);
      if (this.#dropped) {
        return epoch;
      }
      this.#dropped = true;
      throw new StoreUnavailable("acknowledgement lost after commit");
    }
  }
  const { agent, executions } = await scriptedAgent(t, GUARDED_STEP, new ClaimAckDroppedStore());
  const suspended = await agent.run("clean up");
  const [{ callId }] = suspended.pendingApprovals;

  await assert.rejects(agent.approve(suspended.runId, callId), (error: unknown) => {
    assert.ok(error instanceof StoreUnavailable, String(error));
    assert.ok(error.message.includes(suspended.runId), error.message);
    return true;
  });
  assert.deepEqual(executions, []);

  const completed = await agent.approve(suspended.runId, callId);

  assert.equal(completed.status, "completed");
  assert.equal(executions.length, 1);
});

test("read-only resume claims nothing", async (t) => {
  for (const [script, expectedStatus] of [
    [{ steps: [], final: "done", usage: SCRIPT_USAGE }, "completed"],
    [GUARDED_STEP, "suspended"],
  ] as const) {
    const { agent, store, requests } = await scriptedAgent(t, script);
    const ended = await agent.run("go");
    const before = await loaded(store, ended.runId);
    const requestsBefore = requests();

    const resumed = await agent.resume(ended.runId);

    assert.equal(resumed.status, expectedStatus);
    assert.deepEqual(resumed, ended);
    assert.deepEqual(await store.load(DEFAULT_TENANT, ended.runId), before);
    assert.equal(requests(), requestsBefore);
  }
});

test("every journal prefix resumes to the uninterrupted journal", async (t) => {
  const reference = await scriptedAgent(t, PLAIN_AND_GUARDED_STEP);
  const suspended = await reference.agent.run("clean up", { runId: "prefix-run" });
  const completed = await reference.agent.approve(suspended.runId, suspended.pendingApprovals[0].callId);
  const { entries } = await loaded(reference.store, suspended.runId);
  assert.equal(completed.status, "completed");
  assert.deepEqual(new Set(reference.executions).size, 2);

  for (let length = 1; length <= entries.length; length += 1) {
    const { agent, store, executions } = await scriptedAgent(t, PLAIN_AND_GUARDED_STEP);
    await store.create(DEFAULT_TENANT, suspended.runId, entries.slice(0, length), JOURNAL_VERSION, false, undefined);
    const journaledKeys = entries
      .slice(0, length)
      .map((entry) => JSON.parse(entry) as { type: string; effect?: number })
      .filter((entry) => entry.type === "tool_returned")
      .map((entry) => `${DEFAULT_TENANT}/${suspended.runId}/${entry.effect}`);

    const result = await resumeThroughApprovals(agent, suspended.runId);

    assert.deepEqual(result, completed, `prefix ${length}`);
    assert.deepEqual((await loaded(store, suspended.runId)).entries, entries, `prefix ${length}`);
    assert.deepEqual(
      executions.filter((key) => journaledKeys.includes(key)),
      [],
      `prefix ${length} re-ran a journaled tool`,
    );
    assert.equal(new Set(executions).size, executions.length, `prefix ${length} ran a tool twice`);
  }
});

const OPERATIONS_ON_A_SUSPENDED_RUN: readonly (readonly [string, (agent: Agent, runId: string, callId: string) => Promise<RunResult>])[] = [
  ["approve", (agent, runId, callId) => agent.approve(runId, callId)],
  ["closeRun", (agent, runId) => agent.closeRun(runId)],
];

for (const [name, operate] of OPERATIONS_ON_A_SUSPENDED_RUN) {
  test(`${name} on a journal cut inside a step completes the journal first`, async (t) => {
    const reference = await scriptedAgent(t, GUARDED_STEP);
    const suspended = await reference.agent.run("clean up", { runId: "cut-run" });
    const { callId } = suspended.pendingApprovals[0];
    const uncut = await loaded(reference.store, "cut-run");
    const expected = await operate(reference.agent, "cut-run", callId);
    const cut = await scriptedAgent(t, GUARDED_STEP);
    await cut.store.create(DEFAULT_TENANT, "cut-run", uncut.entries.slice(0, -1), JOURNAL_VERSION, false, undefined);

    const result = await operate(cut.agent, "cut-run", callId);

    assert.deepEqual(result, expected);
    assert.deepEqual((await loaded(cut.store, "cut-run")).entries, (await loaded(reference.store, "cut-run")).entries);
  });
}

test("approve leaves other approvals pending, deny reaches the model", async (t) => {
  const server = await fake(t, { script: TWO_GUARDED_STEP });
  const executions: unknown[] = [];
  const guarded = tool({
    name: "guarded",
    description: "Guarded",
    requiresApproval: true,
    execute: async ({ id }) => {
      executions.push(id);
      return "deleted";
    },
  });
  const store = new InMemoryStore();
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [guarded], store, providers: openaiAt(server.url) });
  const suspended = await agent.run("clean up");
  assert.deepEqual(
    suspended.pendingApprovals.map((approval) => approval.callId),
    ["call_0_0", "call_0_1"],
  );

  const stillSuspended = await agent.approve(suspended.runId, "call_0_0");

  assert.equal(stillSuspended.status, "suspended");
  assert.deepEqual(stillSuspended.pendingApprovals, [{ callId: "call_0_1", tool: "guarded", arguments: { id: 2 } }]);
  assert.deepEqual(executions, [1]);
  await assert.rejects(agent.approve(suspended.runId, "call_0_0"), ApprovalNotPending);

  const completed = await agent.deny(suspended.runId, "call_0_1", { reason: "too risky" });

  assert.equal(completed.status, "completed");
  assert.deepEqual(executions, [1]);
  assert.deepEqual(openaiToolContents(server.requests[1]), [
    "deleted",
    JSON.stringify({ error: "Tool call denied: too risky" }),
  ]);
  const decisions = (await journal(store, suspended.runId)).filter((entry) => entry.type === "approval_decided");
  assert.deepEqual(
    decisions.map((entry) => [entry.approved, entry.reason]),
    [
      [true, undefined],
      [false, "too risky"],
    ],
  );
});

test("resume after exhausted restarts chain head", async (t) => {
  const exhaustedChain = Array<typeof OVERLOADED_REPLY>(2 * ATTEMPTS_PER_MODEL).fill(OVERLOADED_REPLY);
  const server = await fake(t, { replies: [...exhaustedChain, { body: fixture("openai-text.json") }] });
  const store = new InMemoryStore();
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    fallback: ["gpt-6-luna"],
    store,
    providers: openaiAt(server.url),
  });
  const exhausted = await agent.run("hello");
  assert.deepEqual([exhausted.status, exhausted.reason], ["suspended", "models_exhausted"]);
  const lengthBefore = (await loaded(store, exhausted.runId)).entries.length;

  const resumed = await agent.resume(exhausted.runId);

  assert.equal(resumed.status, "completed");
  const appended = (await journal(store, exhausted.runId)).slice(lengthBefore);
  assert.deepEqual(
    appended.map((entry) => entry.type),
    ["run_continued", "model_called", "model_responded", "run_completed"],
  );
  assert.deepEqual([appended[1].model, appended[1].attempt], ["gpt-5.5", 0]);
  assert.equal((await loaded(store, exhausted.runId)).epoch, CLAIMED_ONCE_EPOCH);
});

test("provider check precedes claim", async (t) => {
  const server = await fake(t, { replies: [OVERLOADED_REPLY] });
  const store = new InMemoryStore();
  const exhausted = await new Agent({ name: "assistant", model: "gpt-5.5", store, providers: openaiAt(server.url) }).run(
    "hello",
  );
  const before = await loaded(store, exhausted.runId);
  const offLoopback = new Providers({ openai: { baseUrl: "http://provider.invalid", apiKey: API_KEY } });
  const misconfigured = new Agent({ name: "assistant", model: "gpt-5.5", store, providers: offLoopback });

  await assert.rejects(misconfigured.resume(exhausted.runId), StartError);

  assert.deepEqual(await store.load(DEFAULT_TENANT, exhausted.runId), before);
});

test("resume re-sleeps an outstanding model call delay", async (t) => {
  const rateLimited = await fake(t, {
    replies: [
      { status: 429, headers: { "retry-after": "2" }, body: fixture("openai-error-rate-limit.json") },
      { body: fixture("openai-text.json") },
    ],
  });
  const reference = new InMemoryStore();
  const uninterrupted = await new Agent({
    name: "assistant",
    model: "gpt-5.5",
    store: reference,
    providers: openaiAt(rateLimited.url),
  }).run("hello");
  const { entries } = await loaded(reference, uninterrupted.runId);
  assert.deepEqual(await entryTypes(reference, uninterrupted.runId), [
    "run_started",
    "model_called",
    "model_failed",
    "model_called",
    "model_responded",
    "run_completed",
  ]);
  const killedDuringRetryDelay = new InMemoryStore();
  await killedDuringRetryDelay.create(DEFAULT_TENANT, uninterrupted.runId, entries.slice(0, 4), JOURNAL_VERSION, false, undefined);
  const server = await fake(t, { replies: [{ body: fixture("openai-text.json") }] });
  const clock = recordingClock();
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    store: killedDuringRetryDelay,
    providers: openaiAt(server.url, clock),
  });

  const resumed = await agent.resume(uninterrupted.runId);

  assert.equal(resumed.status, "completed");
  assert.deepEqual(clock.sleeps, [2_000]);
  assert.deepEqual((await loaded(killedDuringRetryDelay, uninterrupted.runId)).entries, entries);
});
