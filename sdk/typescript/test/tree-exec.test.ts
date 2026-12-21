import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  Agent,
  AmbiguousApproval,
  ApprovalNotPending,
  InMemoryStore,
  McpHttp,
  RunConflict,
  RunNotFound,
  SqliteStore,
  tool,
} from "../src/index.ts";
import type { AgentOptions, Permissions } from "../src/agent.ts";
import type { JsonObject } from "../src/core.ts";
import { DEFAULT_TENANT, type Store } from "../src/stores/store.ts";
import type { FakeProvider, FakeReply } from "./fake-provider.ts";
import { fake, journal, openaiAt, openaiReply, openaiToolContents, type Call } from "./agent-helpers.ts";
import { FakeMcpHttp, textTool } from "./fake-mcp.ts";
import { logCapture } from "./telemetry.ts";

const ROOT = "root-run";

type Fixture = { readonly store: Store; readonly server: FakeProvider };

async function replying(t: TestContext, replies: readonly FakeReply[]): Promise<Fixture> {
  return { store: new InMemoryStore(), server: await fake(t, { replies }) };
}

function agent({ store, server }: Fixture, options: Partial<AgentOptions> & { readonly name: string }): Agent {
  return new Agent({ model: "gpt-5.5", store, providers: openaiAt(server.url), ...options });
}

function calling(...calls: readonly Call[]) {
  return openaiReply({ calls });
}

function answering(text: string) {
  return openaiReply({ text });
}

function allowing(...tools: readonly string[]): Permissions {
  return { allow: tools.map((name) => ({ tool: name })) };
}

function adder(ran: { count: number }) {
  return tool({
    name: "add",
    description: "Add two numbers",
    execute: async ({ a, b }: { a: number; b: number }) => {
      ran.count += 1;
      return a + b;
    },
  });
}

function countingLoads(store: Store): { count: number } {
  const counter = { count: 0 };
  const load = store.load.bind(store);
  store.load = async (tenant, runId) => {
    counter.count += 1;
    return load(tenant, runId);
  };
  return counter;
}

async function entryTypesOf(store: Store, runId: string, type: string): Promise<string[]> {
  return (await journal(store, runId)).map((entry) => String(entry.type)).filter((entryType) => entryType === type);
}

async function childRunId(store: Store, runId: string): Promise<string> {
  const loaded = await store.load(DEFAULT_TENANT, runId);
  const started = loaded?.entries.map((entry) => JSON.parse(entry) as JsonObject).find((entry) => entry.type === "child_started");
  assert.ok(started !== undefined, `run ${runId} started no child`);
  return String(started.run_id);
}

test("as-tool end to end", async (t) => {
  const fixture = await replying(t, [
    calling({ name: "ask_child", arguments: { input: "2+3" } }),
    calling({ name: "add", arguments: { a: 2, b: 3 } }),
    answering("5"),
    answering("the sum is 5"),
  ]);
  const ran = { count: 0 };
  const child = agent(fixture, { name: "child", tools: [adder(ran)] });
  const parent = agent(fixture, {
    name: "parent",
    tools: [child.asTool({ name: "ask_child", description: "d" })],
    permissions: allowing("ask_child"),
  });

  const result = await parent.run("sum 2 and 3", { runId: ROOT });

  assert.equal(result.status, "completed");
  assert.equal(result.output, "the sum is 5");
  assert.deepEqual(openaiToolContents(fixture.server.requests[3]), ["5"]);
  assert.equal(ran.count, 1);
  const childId = await childRunId(fixture.store, ROOT);
  const childRow = await fixture.store.load(DEFAULT_TENANT, childId);
  assert.deepEqual(childRow?.parent, { runId: ROOT, effect: result.children[0].effect });
  assert.equal(childRow?.closed, true);
  assert.deepEqual(result.children, [
    { runId: childId, effect: result.children[0].effect, agent: "child", mode: "tool", status: "completed", approvals: [] },
  ]);
  assert.deepEqual(result.handedOffTo, []);
});

const LOWERED_CHILDREN_CAP = 2;

test("children beyond maxChildren wait for a returned child", async (t) => {
  const questions = Array.from({ length: LOWERED_CHILDREN_CAP + 1 }, (_, index) => ({
    name: "ask_child",
    arguments: { input: `question ${index}` },
  }));
  const fixture = await replying(t, [
    calling(...questions),
    ...questions.map(() => answering("answer")),
    answering("handled"),
  ]);
  const parent = asking(fixture, agent(fixture, { name: "child" }), { maxChildren: LOWERED_CHILDREN_CAP });

  const result = await parent.run("ask", { runId: ROOT });

  assert.equal(result.status, "completed");
  assert.equal(result.output, "handled");
  const childEntries = (await journal(fixture.store, ROOT))
    .map((entry) => String(entry.type))
    .filter((type) => type === "child_started" || type === "child_returned");
  assert.deepEqual(childEntries, [
    "child_started",
    "child_started",
    "child_returned",
    "child_started",
    "child_returned",
    "child_returned",
  ]);
});

test("maxChildren above the fixed cap fails the start without rows", async (t) => {
  const fixture = await replying(t, [answering("never sent")]);
  const parent = asking(fixture, agent(fixture, { name: "child" }), { maxChildren: 17 });

  await assert.rejects(parent.run("ask", { runId: ROOT }), {
    name: "StartError",
    message: /agent\.max_children: must be 1 to 16/,
  });

  assert.equal(await fixture.store.load(DEFAULT_TENANT, ROOT), undefined);
});

function asking(fixture: Fixture, child: Agent, options: Partial<AgentOptions> = {}): Agent {
  return agent(fixture, {
    name: "parent",
    tools: [child.asTool({ name: "ask_child", description: "d" })],
    permissions: allowing("ask_child"),
    ...options,
  });
}

const ASK = calling({ name: "ask_child", arguments: { input: "go" } });

function guardedTool(ran: { count: number }) {
  return tool({
    name: "guarded",
    description: "Needs a human",
    requiresApproval: true,
    execute: async () => {
      ran.count += 1;
      return "approved work";
    },
  });
}

function toolError(code: string): string {
  return JSON.stringify({ error: code });
}

test("child stopped → error code", async (t) => {
  const fixture = await replying(t, [ASK, calling({ name: "add", arguments: { a: 1, b: 1 } }), answering("parent done")]);
  const child = agent(fixture, { name: "child", tools: [adder({ count: 0 })], budgets: { modelCalls: 1 } });

  const result = await asking(fixture, child).run("go", { runId: ROOT });

  assert.equal(result.status, "completed");
  assert.equal(fixture.server.requests.length, 3);
  assert.deepEqual(openaiToolContents(fixture.server.requests[2]), [toolError("budget_model_calls")]);
  assert.equal(result.children[0].status, "stopped");
});

test("tenant cap refuses child", async (t) => {
  const directory = mkdtempSync(join(tmpdir(), "hawser-agents-tree-"));
  const store = new SqliteStore(join(directory, "journal.db"), { tenantRunCap: 1 });
  t.after(() => {
    store.close();
    rmSync(directory, { recursive: true, force: true });
  });
  const server = await fake(t, { replies: [ASK, answering("parent done")] });
  const fixture = { store, server };
  const parent = asking(fixture, agent(fixture, { name: "child" }));

  const result = await parent.run("go", { runId: ROOT });

  assert.equal(result.status, "completed");
  assert.deepEqual(openaiToolContents(server.requests[1]), [toolError("tenant_run_cap")]);
  assert.equal(await store.load(DEFAULT_TENANT, result.children[0].runId), undefined);
  assert.equal(result.children[0].status, "refused");
  assert.deepEqual(await parent.treeRunIds(ROOT), [ROOT]);
});

function sameIdCall(name: string, id: string): FakeReply {
  const toolCalls = [{ id, type: "function", function: { name, arguments: "{}" } }];
  const message = { role: "assistant", content: null, refusal: null, tool_calls: toolCalls };
  return {
    body: JSON.stringify({
      id: "chatcmpl-same-id",
      object: "chat.completion",
      created: 0,
      model: "gpt-5.5",
      choices: [{ index: 0, message, logprobs: null, finish_reason: "tool_calls" }],
    }),
  };
}

test("child approval from another process", async (t) => {
  const ran = { count: 0 };
  const guardedTree = (fixture: Fixture): Agent =>
    asking(fixture, agent(fixture, { name: "child", tools: [guardedTool(ran)] }));
  const fixture = await replying(t, [ASK, calling({ name: "guarded", arguments: {} }), answering("child done"), answering("parent done")]);

  for (const via of ["root", "child"] as const) {
    const runId = `${ROOT}-${via}`;
    const suspended = await guardedTree(fixture).run("go", { runId });
    assert.equal(suspended.status, "suspended");
    assert.deepEqual(suspended.pendingApprovals, []);
    const [child] = suspended.children;
    assert.equal(child.status, "suspended");
    assert.equal(child.approvals.length, 1);
    assert.equal(child.approvals[0].runId, child.runId);
    const entriesOfTree = async (): Promise<readonly (readonly string[] | undefined)[]> =>
      Promise.all([runId, child.runId].map(async (id) => (await fixture.store.load(DEFAULT_TENANT, id))?.entries));
    const written = await entriesOfTree();
    assert.deepEqual(await guardedTree(fixture).resume(runId), suspended, via);
    assert.deepEqual(await entriesOfTree(), written, via);

    const approved = await guardedTree(fixture).approve(via === "root" ? runId : child.runId, child.approvals[0].callId);

    assert.equal(approved.runId, runId, via);
    assert.equal(approved.status, "completed", via);
    assert.equal(approved.output, "parent done", via);
    assert.equal(approved.children[0].status, "completed", via);
  }
  assert.equal(ran.count, 2);
});

test("same call id in two children is AmbiguousApproval", async (t) => {
  const fixture = await replying(t, [
    calling({ name: "ask_child", arguments: { input: "a" } }, { name: "ask_child", arguments: { input: "b" } }),
    sameIdCall("guarded", "call_same"),
  ]);
  const ran = { count: 0 };
  const parent = asking(fixture, agent(fixture, { name: "child", tools: [guardedTool(ran)] }));
  const suspended = await parent.run("go", { runId: ROOT });
  const before = await Promise.all(suspended.children.map((child) => fixture.store.load(DEFAULT_TENANT, child.runId)));

  await assert.rejects(parent.approve(ROOT, "call_same"), (error: unknown) => {
    assert.ok(error instanceof AmbiguousApproval);
    assert.equal(error.callId, "call_same");
    assert.deepEqual(error.runIds, suspended.children.map((child) => child.runId));
    return true;
  });

  const after = await Promise.all(suspended.children.map((child) => fixture.store.load(DEFAULT_TENANT, child.runId)));
  assert.deepEqual(after, before);
  assert.equal(ran.count, 0);
});

test("closeRun closes live children", async (t) => {
  const fixture = await replying(t, [ASK, calling({ name: "guarded", arguments: {} })]);
  const ran = { count: 0 };
  const parent = asking(fixture, agent(fixture, { name: "child", tools: [guardedTool(ran)] }));
  const suspended = await parent.run("go", { runId: ROOT });
  const [child] = suspended.children;

  const closed = await parent.closeRun(ROOT, { actor: "ops" });

  assert.equal(closed.status, "stopped");
  assert.equal(closed.reason, "closed");
  assert.deepEqual(
    closed.children.map(({ runId, status }) => ({ runId, status })),
    [{ runId: child.runId, status: "stopped" }],
  );
  const childAfter = await parent.get(child.runId);
  assert.equal(childAfter.status, "stopped");
  assert.equal(childAfter.reason, "closed");
  assert.equal((await fixture.store.load(DEFAULT_TENANT, ROOT))?.closed, true);
  assert.equal((await fixture.store.load(DEFAULT_TENANT, child.runId))?.closed, true);
  assert.equal(ran.count, 0);
  assert.deepEqual(await parent.closeRun(ROOT), closed);
});

test("a recorded child whose row is not linked to its parent is never adopted", async (t) => {
  const fixture = await replying(t, [ASK, calling({ name: "guarded", arguments: {} })]);
  const ran = { count: 0 };
  const tree = (store: Store): Agent =>
    asking({ ...fixture, store }, agent({ ...fixture, store }, { name: "child", tools: [guardedTool(ran)] }));
  const suspended = await tree(fixture.store).run("go", { runId: ROOT });
  const [child] = suspended.children;
  const original = await Promise.all([ROOT, child.runId].map((runId) => fixture.store.load(DEFAULT_TENANT, runId)));
  const [rootRow, childRow] = original;
  assert.ok(rootRow !== undefined && childRow !== undefined);
  const relinked = new InMemoryStore();
  await relinked.create(DEFAULT_TENANT, ROOT, rootRow.entries, rootRow.journalVersion, false, undefined);
  const elsewhere = { runId: "elsewhere", effect: child.effect };
  await relinked.create(DEFAULT_TENANT, child.runId, childRow.entries, childRow.journalVersion, false, elsewhere);
  const logs = logCapture(t);

  await assert.rejects(tree(relinked).approve(ROOT, child.approvals[0].callId), ApprovalNotPending);
  const closed = await tree(relinked).closeRun(ROOT);

  assert.equal(ran.count, 0);
  assert.deepEqual((await relinked.load(DEFAULT_TENANT, child.runId))?.entries, childRow.entries);
  assert.equal(closed.status, "stopped");
  assert.equal(closed.children[0].status, "refused");
  assert.deepEqual(
    logs.filter((message) => message.event === "child_conflict"),
    [{ event: "child_conflict", level: "warn", run_id: ROOT, child_run_id: child.runId, tenant: DEFAULT_TENANT }],
  );
});

class StoreOutage extends Error {}

test("resuming a closing parent only closes its live child", async (t) => {
  const fixture = await replying(t, [ASK, calling({ name: "guarded", arguments: {} })]);
  const ran = { count: 0 };
  const tree = (): Agent => asking(fixture, agent(fixture, { name: "child", tools: [guardedTool(ran)] }));
  const suspended = await tree().run("go", { runId: ROOT });
  const childId = suspended.children[0].runId;
  const { store } = fixture;
  const claim = store.claim.bind(store);
  const create = store.create.bind(store);
  let unreachable: string | undefined = childId;
  const childCreates: string[] = [];
  store.claim = async (tenant, runId, epoch, length) => {
    if (runId === unreachable) {
      unreachable = undefined;
      throw new StoreOutage(runId);
    }
    return claim(tenant, runId, epoch, length);
  };
  await assert.rejects(tree().closeRun(ROOT), StoreOutage);
  store.create = async (tenant, runId, entries, version, closes, parent) => {
    childCreates.push(runId);
    return create(tenant, runId, entries, version, closes, parent);
  };

  const resumed = await tree().resume(ROOT);

  assert.deepEqual([resumed.status, resumed.reason], ["stopped", "closed"]);
  const rootTypes = (await journal(store, ROOT)).map((entry) => entry.type);
  assert.deepEqual(rootTypes.slice(rootTypes.indexOf("close_child") + 1), ["child_returned", "run_stopped"]);
  const childEntries = await journal(store, childId);
  assert.deepEqual([childEntries.at(-1)?.type, childEntries.at(-1)?.reason], ["run_stopped", "closed"]);
  assert.deepEqual(childCreates, []);
  assert.equal(ran.count, 0);
});

test("stop while a child runs closes it", async (t) => {
  const fixture = await replying(t, [
    calling({ name: "leaky", arguments: {} }, { name: "ask_child", arguments: { input: "go" } }),
    calling({ name: "wait", arguments: {} }),
  ]);
  const waiting = Promise.withResolvers<AbortSignal>();
  const wait = tool({
    name: "wait",
    description: "Wait until aborted",
    execute: async (_args, { signal }) => {
      waiting.resolve(signal);
      await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
      return "aborted";
    },
  });
  const leaky = tool({
    name: "leaky",
    description: "Returns what its redaction cannot mark",
    redact: ["/ssn"],
    execute: async () => {
      await waiting.promise;
      return "not an object";
    },
  });
  const child = agent(fixture, { name: "child", tools: [wait] });
  const parent = asking(fixture, child, {
    tools: [leaky, child.asTool({ name: "ask_child", description: "d" })],
    permissions: allowing("ask_child", "leaky"),
  });

  const result = await parent.run("go", { runId: ROOT });

  assert.equal(result.status, "stopped");
  assert.equal(result.reason, "redaction_failed");
  assert.equal((await waiting.promise).aborted, true);
  const [child0] = result.children;
  assert.equal(child0.status, "stopped");
  const childEntries = await journal(fixture.store, child0.runId);
  assert.deepEqual(
    [childEntries.at(-1)?.type, childEntries.at(-1)?.reason],
    ["run_stopped", "closed"],
  );
  const returned = (await journal(fixture.store, ROOT)).filter((entry) => entry.type === "child_returned");
  assert.deepEqual(
    returned.map(({ status, code }) => ({ status, code })),
    [{ status: "stopped", code: "closed" }],
  );
});

test("treeRunIds", async (t) => {
  const fixture = await replying(t, [
    ASK,
    calling({ name: "ask_grand", arguments: { input: "deeper" } }),
    answering("grand done"),
    answering("child done"),
    calling({ name: "handoff__target", arguments: {} }),
    calling({ name: "ask_target_child", arguments: { input: "help" } }),
    answering("target child done"),
    answering("target done"),
  ]);
  const grand = agent(fixture, { name: "grand" });
  const child = agent(fixture, {
    name: "child",
    tools: [grand.asTool({ name: "ask_grand", description: "d" })],
    permissions: allowing("ask_grand"),
  });
  const targetChild = agent(fixture, { name: "target_child" });
  const target = agent(fixture, {
    name: "target",
    tools: [targetChild.asTool({ name: "ask_target_child", description: "d" })],
    permissions: allowing("ask_target_child"),
  });
  const root = asking(fixture, child, { handoffs: [target], permissions: allowing("ask_child", "handoff__target") });
  const result = await root.run("go", { runId: ROOT });
  assert.equal(result.output, "target done");
  const childId = await childRunId(fixture.store, ROOT);
  const [targetId] = result.handedOffTo;
  const grandId = await childRunId(fixture.store, childId);
  const targetChildId = await childRunId(fixture.store, targetId);
  const loads = countingLoads(fixture.store);

  const ids = await root.treeRunIds(ROOT);

  assert.equal(ids[0], ROOT);
  assert.deepEqual(new Set(ids), new Set([ROOT, childId, targetId, grandId, targetChildId]));
  assert.equal(ids.length, new Set(ids).size);
  assert.equal(loads.count, 0);
  await assert.rejects(root.treeRunIds(ROOT, { tenant: "b" }), RunNotFound);
});

test("tree budget", async (t) => {
  const rootModelCalls = 10;
  const fixture = await replying(t, [ASK, calling({ name: "add", arguments: { a: 1, b: 1 } })]);
  const child = agent(fixture, { name: "child", tools: [adder({ count: 0 })] });

  const result = await asking(fixture, child, { budgets: { modelCalls: rootModelCalls } }).run("go", { runId: ROOT });

  assert.equal(result.status, "stopped");
  assert.equal(result.reason, "budget_model_calls");
  assert.equal(fixture.server.requests.length, rootModelCalls);
  const rootEntries = await journal(fixture.store, ROOT);
  assert.equal(rootEntries.at(-1)?.type, "run_stopped");
});

test("grants not inherited", async (t) => {
  const ran = { count: 0 };
  const fixture = await replying(t, [
    ASK,
    calling({ name: "add", arguments: { a: 1, b: 1 } }),
    answering("child done"),
    answering("parent done"),
  ]);
  const child = agent(fixture, { name: "child", tools: [adder(ran)], permissions: { allow: [] } });
  const parent = asking(fixture, child, {
    tools: [adder(ran), child.asTool({ name: "ask_child", description: "d" })],
    permissions: allowing("ask_child", "add"),
  });

  const result = await parent.run("go", { runId: ROOT });

  assert.equal(result.status, "completed");
  assert.equal(ran.count, 0);
  assert.deepEqual(await entryTypesOf(fixture.store, result.children[0].runId, "tool_denied"), ["tool_denied"]);
});

test("child secrets masked", async (t) => {
  const secret = "child-own-secret-canary-58";
  const fixture = await replying(t, [
    ASK,
    calling({ name: "reveal", arguments: {} }),
    answering(`the secret is ${secret}`),
    answering("parent done"),
  ]);
  const reveal = tool({ name: "reveal", description: "Reveal", execute: async () => secret });
  const child = agent(fixture, { name: "child", tools: [reveal], secrets: { token: secret } });

  const result = await asking(fixture, child).run("go", { runId: ROOT });

  const placeholder = "[REDACTED:token]";
  const childText = JSON.stringify(await journal(fixture.store, result.children[0].runId));
  const rootText = JSON.stringify(await journal(fixture.store, ROOT));
  assert.equal(childText.includes(secret) || rootText.includes(secret), false);
  assert.equal(childText.includes(placeholder), true);
  assert.equal(rootText.includes(placeholder), true);
});

async function bearerServer(t: TestContext, env: string, bearer: string): Promise<FakeMcpHttp> {
  const saved = process.env[env];
  process.env[env] = bearer;
  const server = await FakeMcpHttp.start({ tools: [textTool("search")] });
  t.after(async () => {
    await server.close();
    if (saved === undefined) {
      delete process.env[env];
    } else {
      process.env[env] = saved;
    }
  });
  return server;
}

test("each MCP server gets its own bearer", async (t) => {
  const parentBearer = "parent-bearer-canary-12";
  const childBearer = "child-bearer-canary-58";
  const a = await bearerServer(t, "TREE_A_TOKEN", parentBearer);
  const b = await bearerServer(t, "TREE_B_TOKEN", childBearer);
  const fixture = await replying(t, [
    calling({ name: "a__search", arguments: { q: "x" } }),
    ASK,
    calling({ name: "b__search", arguments: { q: "y" } }),
    answering("child done"),
    answering("parent done"),
  ]);
  const child = agent(fixture, {
    name: "child",
    mcp: [McpHttp({ name: "b", url: b.url, bearerEnv: "TREE_B_TOKEN" })],
    permissions: { allow: [{ tool: "b/*" }] },
  });
  const parent = asking(fixture, child, {
    mcp: [McpHttp({ name: "a", url: a.url, bearerEnv: "TREE_A_TOKEN" })],
    permissions: { allow: [{ tool: "ask_child" }, { tool: "a/*" }] },
  });
  t.after(async () => {
    await parent.close();
    await child.close();
  });

  const result = await parent.run("go", { runId: ROOT });

  assert.equal(result.status, "completed");
  const authorizations = (server: FakeMcpHttp): Set<unknown> =>
    new Set(server.records.filter((record) => record.headers !== undefined).map((record) => record.headers?.authorization));
  assert.equal(a.records.some((record) => record.method === "tools/call"), true);
  assert.equal(b.records.some((record) => record.method === "tools/call"), true);
  assert.deepEqual(authorizations(a), new Set([`Bearer ${parentBearer}`]));
  assert.deepEqual(authorizations(b), new Set([`Bearer ${childBearer}`]));
});

test("parent overhead per child", async (t) => {
  const childModelCalls = 400;
  const busy = calling({ name: "add", arguments: { a: 1, b: 1 } });
  const childTurns = Array.from({ length: childModelCalls - 1 }, () => busy);
  const fixture = await replying(t, [ASK, ...childTurns, answering("child done"), answering("parent done")]);
  const generous = { modelCalls: childModelCalls + 1, steps: childModelCalls + 1, toolCallsPerTool: childModelCalls };
  const child = agent(fixture, { name: "child", tools: [adder({ count: 0 })], budgets: generous });

  const parentBudgets = { ...generous, modelCalls: 2 * childModelCalls, steps: 2 * childModelCalls };

  const result = await asking(fixture, child, { budgets: parentBudgets }).run("go", { runId: ROOT });

  assert.equal(result.status, "completed");
  const childRow = await fixture.store.load(DEFAULT_TENANT, result.children[0].runId);
  assert.ok((childRow?.entries.length ?? 0) >= 1_000);
  const rootRow = await fixture.store.load(DEFAULT_TENANT, ROOT);
  const childEntries = (rootRow?.entries ?? []).filter((entry) => /"type":"child_(started|returned)"/.test(entry));
  assert.equal(childEntries.length, 2);
  assert.ok(Buffer.byteLength(childEntries.join("")) <= 1_024);
});

test("foreign row never adopted", async (t) => {
  const probe = await replying(t, [ASK, answering("child done"), answering("parent done")]);
  await asking(probe, agent(probe, { name: "child" })).run("go", { runId: ROOT });
  const childId = await childRunId(probe.store, ROOT);
  const fixture = await replying(t, [ASK, answering("parent done")]);
  const foreign = ['{"type":"foreign"}'];
  await fixture.store.create(DEFAULT_TENANT, childId, foreign, 2, false, undefined);
  const logs = logCapture(t);

  const parent = asking(fixture, agent(fixture, { name: "child" }));

  const result = await parent.run("go", { runId: ROOT });

  assert.equal(result.status, "completed");
  assert.deepEqual(openaiToolContents(fixture.server.requests[1]), [toolError("child_conflict")]);
  assert.deepEqual((await fixture.store.load(DEFAULT_TENANT, childId))?.entries, foreign);
  assert.deepEqual(
    logs.filter((message) => message.event === "child_conflict"),
    [{ event: "child_conflict", level: "warn", run_id: ROOT, child_run_id: childId, tenant: DEFAULT_TENANT }],
  );
  assert.deepEqual(await parent.treeRunIds(ROOT), [ROOT]);
});

class ChildCreateConflictsWithoutRowStore extends InMemoryStore {
  override create(...args: Parameters<Store["create"]>): Promise<number> {
    const [, runId, , , , parent] = args;
    if (parent !== undefined) {
      return Promise.reject(new RunConflict(`create conflict on run ${runId}`));
    }
    return super.create(...args);
  }
}

test("child create conflict without a row refuses the child", async (t) => {
  const fixture = { ...(await replying(t, [ASK, answering("parent done")])), store: new ChildCreateConflictsWithoutRowStore() };
  const logs = logCapture(t);

  const result = await asking(fixture, agent(fixture, { name: "child" })).run("go", { runId: ROOT });

  assert.equal(result.status, "completed");
  assert.equal(result.children[0].status, "refused");
  assert.deepEqual(openaiToolContents(fixture.server.requests[1]), [toolError("child_conflict")]);
  assert.equal(fixture.server.requests.length, 2);
  assert.deepEqual(
    logs.filter((message) => message.event === "child_conflict"),
    [{ event: "child_conflict", level: "warn", run_id: ROOT, child_run_id: result.children[0].runId, tenant: DEFAULT_TENANT }],
  );
});
