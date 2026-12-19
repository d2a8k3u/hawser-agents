import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";

import { Agent, InMemoryStore, tool } from "../src/index.ts";
import type { AgentOptions } from "../src/agent.ts";
import { DEFAULT_TENANT, type Store } from "../src/stores/store.ts";
import type { FakeProvider, FakeReply } from "./fake-provider.ts";
import { entriesOfType, fake, journal, openaiAt, openaiReply } from "./agent-helpers.ts";
import { logCapture } from "./telemetry.ts";

const SOURCE = "source-run";
const HOP_CAP = 8;
const LOWERED_HOP_CAP = 3;

type Fixture = { readonly store: Store; readonly server: FakeProvider };

async function replying(t: TestContext, replies: readonly FakeReply[]): Promise<Fixture> {
  return { store: new InMemoryStore(), server: await fake(t, { replies }) };
}

function agent({ store, server }: Fixture, options: Partial<AgentOptions> & { readonly name: string }): Agent {
  return new Agent({ model: "gpt-5.5", store, providers: openaiAt(server.url), ...options });
}

function handingTo(target: string): FakeReply {
  return openaiReply({ calls: [{ name: `handoff__${target}`, arguments: {} }] });
}

function allowingHandoff(target: string): AgentOptions["permissions"] {
  return { allow: [{ tool: `handoff__${target}` }] };
}

test("handoff end to end", async (t) => {
  const fixture = await replying(t, [handingTo("specialist"), openaiReply({ text: "specialist answer" })]);
  const specialist = agent(fixture, { name: "specialist" });
  const router = agent(fixture, { name: "router", handoffs: [specialist], permissions: allowingHandoff("specialist") });

  const result = await router.run("help", { runId: SOURCE });

  assert.equal(result.status, "completed");
  assert.equal(result.output, "specialist answer");
  assert.equal(result.handedOffTo.length, 1);
  const [targetId] = result.handedOffTo;
  assert.match(targetId, /^c-[0-9a-f]{32}$/);
  assert.equal(result.runId, targetId);
  const source = await fixture.store.load(DEFAULT_TENANT, SOURCE);
  assert.equal(source?.closed, true);
  assert.equal(entriesOfType(await journal(fixture.store, SOURCE), "handed_off").length, 1);
  assert.deepEqual((await fixture.store.load(DEFAULT_TENANT, targetId))?.parent?.runId, SOURCE);
  assert.deepEqual(await router.get(SOURCE), result);
  assert.equal(fixture.server.requests.length, 2);
});

test("approve on a handed-off source follows the chain", async (t) => {
  const fixture = await replying(t, [
    handingTo("specialist"),
    openaiReply({ calls: [{ name: "guarded", arguments: {} }] }),
    openaiReply({ text: "specialist done" }),
  ]);
  const guarded = tool({ name: "guarded", description: "Needs a human", requiresApproval: true, execute: async () => "ok" });
  const specialist = agent(fixture, { name: "specialist", tools: [guarded] });
  const router = agent(fixture, { name: "router", handoffs: [specialist], permissions: allowingHandoff("specialist") });
  const suspended = await router.run("help", { runId: SOURCE });
  assert.equal(suspended.status, "suspended");
  assert.deepEqual(await router.resume(SOURCE), suspended);

  const approved = await router.approve(SOURCE, suspended.pendingApprovals[0].callId);

  assert.equal(approved.status, "completed");
  assert.equal(approved.output, "specialist done");
  assert.deepEqual(approved.handedOffTo, suspended.handedOffTo);
  assert.deepEqual(await router.get(SOURCE), approved);
});

test("a handoff target row not linked to its source is never followed", async (t) => {
  const fixture = await replying(t, [handingTo("specialist"), openaiReply({ text: "specialist answer" })]);
  const routerOn = (store: Store): Agent => {
    const specialist = agent({ ...fixture, store }, { name: "specialist" });
    return agent({ ...fixture, store }, { name: "router", handoffs: [specialist], permissions: allowingHandoff("specialist") });
  };
  const result = await routerOn(fixture.store).run("help", { runId: SOURCE });
  const [targetId] = result.handedOffTo;
  const [sourceRow, targetRow] = await Promise.all(
    [SOURCE, targetId].map((runId) => fixture.store.load(DEFAULT_TENANT, runId)),
  );
  assert.ok(sourceRow !== undefined && targetRow !== undefined);
  const relinked = new InMemoryStore();
  await relinked.create(DEFAULT_TENANT, SOURCE, sourceRow.entries, sourceRow.journalVersion, true, undefined);
  await relinked.create(DEFAULT_TENANT, targetId, targetRow.entries, targetRow.journalVersion, true, undefined);
  const router = routerOn(relinked);
  const notTarget = { name: "JournalError", message: `run ${targetId} is not the handoff target of run ${SOURCE}` };

  await assert.rejects(router.get(SOURCE), notTarget);
  await assert.rejects(router.resume(SOURCE), notTarget);
  await assert.rejects(router.approve(SOURCE, "call_any"), notTarget);
  assert.equal(fixture.server.requests.length, 2);
});

const HOP_CAPS: readonly (readonly [string, { readonly maxHops?: number }, number])[] = [
  ["unset", {}, HOP_CAP],
  ["lowered", { maxHops: LOWERED_HOP_CAP }, LOWERED_HOP_CAP],
];

for (const [name, caps, hopCap] of HOP_CAPS) {
  test(`handoff loop stops at hop cap: ${name}`, async (t) => {
    await loopStopsAtHopCap(t, caps, hopCap);
  });
}

async function loopStopsAtHopCap(t: TestContext, caps: { readonly maxHops?: number }, hopCap: number): Promise<void> {
  const fixture = await replying(t, [handingTo("B"), handingTo("A")]);
  const b = agent(fixture, { name: "B", handoffs: ["A"], permissions: allowingHandoff("A"), ...caps });
  const a = agent(fixture, { name: "A", handoffs: [b], permissions: allowingHandoff("B"), ...caps });
  const logs = logCapture(t);

  const result = await a.run("loop", { runId: SOURCE });

  assert.equal(result.status, "stopped");
  assert.equal(result.reason, "handoff_limit");
  assert.equal(result.handedOffTo.length, hopCap);
  const chain = [SOURCE, ...result.handedOffTo];
  for (const [index, runId] of chain.entries()) {
    const row = await fixture.store.load(DEFAULT_TENANT, runId);
    assert.ok(row !== undefined, runId);
    assert.equal(row.parent?.runId, index === 0 ? undefined : chain[index - 1], runId);
    const entries = await journal(fixture.store, runId);
    const isLast = index === chain.length - 1;
    assert.equal(entriesOfType(entries, "handed_off").length, isLast ? 0 : 1, runId);
    if (isLast) {
      const stopped = entries.at(-1);
      const seq = stopped?.seq;
      assert.deepEqual(stopped, { ...stopped, type: "run_stopped", reason: "handoff_limit" });
      assert.deepEqual(
        logs.filter((message) => message.event === "handoff_limit"),
        [{ event: "handoff_limit", level: "info", run_id: runId, seq, tenant: DEFAULT_TENANT }],
      );
    }
  }
  assert.equal(fixture.server.requests.length, hopCap + 1);
}
