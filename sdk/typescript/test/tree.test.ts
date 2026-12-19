import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";

import { Agent, AgentCycle, AgentTool, InMemoryStore, McpHttp, Memory, Providers, StartError, tool } from "../src/index.ts";
import type { AgentOptions } from "../src/agent.ts";
import { CoreRun, type JsonObject } from "../src/core.ts";
import { startCore } from "../src/core-calls.ts";
import { DEFAULT_TENANT, type Store } from "../src/stores/store.ts";
import { API_KEY, fake, journal, openaiAt, openaiReply, recordingClock, withoutProviderEnv } from "./agent-helpers.ts";
import { FakeMcpHttp, textTool } from "./fake-mcp.ts";
import { ExactMemory } from "./memory-port.ts";

const RUN_ID = "tree-run";
const DEFAULT_AS_TOOL_PARAMETERS = {
  type: "object",
  properties: { input: { type: "string" } },
  required: ["input"],
  additionalProperties: false,
};
const VERSION_1_RUN_STARTED =
  '{"agent":{"instructions":"Help.","model":"gpt-5.5","name":"assistant","runtime":{"budgets":{"model_calls":50,' +
  '"steps":25,"tool_calls_per_tool":20},"chain":[{"context_window":1050000,"max_output_tokens":8192,"model":"gpt-5.5",' +
  '"provider":"openai","reasoning_effort":"none"}],"retry":{"base_ms":500,"cap_ms":30000,"max_retries":3},' +
  '"trim_margin_pct":15},"tools":[{"description":"Look up a city","name":"lookup","parameters":{"type":"object"},' +
  '"requires_approval":false}]},"input":"hi","run_id":"tree-run","seq":0,"tenant":"default","type":"run_started","v":1}';
const PARENT_ANTHROPIC_KEY = "sk-ant-parent-canary-41";
const CHILD_ANTHROPIC_KEY = "sk-ant-child-canary-97";
const PARENT_BEARER = "parent-bearer-canary-12";
const CHILD_BEARER = "child-bearer-canary-58";
const PARENT_USER_SECRET = "user-secret-parent-33";
const CHILD_USER_SECRET = "user-secret-child-71";

const lookup = tool({ name: "lookup", description: "Look up a city", execute: async () => ({ temperature: 21 }) });
const guarded = tool({ name: "guarded", description: "Guarded", requiresApproval: true, execute: async () => "ok" });

type Fixture = { readonly store: Store; readonly providers: Providers };

async function answering(t: TestContext, replies = [openaiReply({ text: "done" })]): Promise<Fixture> {
  const server = await fake(t, { replies });
  return { store: new InMemoryStore(), providers: openaiAt(server.url) };
}

function agent(fixture: Fixture, options: Partial<AgentOptions> & { readonly name: string }): Agent {
  return new Agent({ model: "gpt-5.5", ...fixture, ...options });
}

function memory(): Memory {
  return new Memory({ name: "notes", adapter: new ExactMemory(), embed: async (texts) => texts.map(() => [1, 0]) });
}

async function runStarted(store: Store, tenant = DEFAULT_TENANT): Promise<JsonObject> {
  const loaded = await store.load(tenant, RUN_ID);
  assert.ok(loaded !== undefined, "run was not stored");
  return JSON.parse(loaded.entries[0]) as JsonObject;
}

async function assertNoRun(store: Store, tenants: readonly string[] = [DEFAULT_TENANT]): Promise<void> {
  for (const tenant of tenants) {
    assert.equal(await store.load(tenant, RUN_ID), undefined);
  }
}

function anthropicKeyed(baseUrl: string, anthropicKey: string): Providers {
  return new Providers({
    openai: { baseUrl, apiKey: API_KEY },
    anthropic: { apiKey: anthropicKey },
    clock: recordingClock(),
  });
}

test("version 1 unchanged without composition", async (t) => {
  const fixture = await answering(t);
  const assistant = agent(fixture, { name: "assistant", instructions: "Help.", tools: [lookup] });

  await assistant.run("hi", { runId: RUN_ID });

  const loaded = await fixture.store.load(DEFAULT_TENANT, RUN_ID);
  assert.equal(loaded?.entries[0], VERSION_1_RUN_STARTED);
  assert.equal(loaded?.journalVersion, 1);
});

test("asTool start doc", async (t) => {
  const fixture = await answering(t);
  const child = agent(fixture, { name: "child", budgets: { steps: 3 } });
  const target = agent(fixture, { name: "target" });
  const asTool = child.asTool({ description: "d" });
  const parent = agent(fixture, { name: "parent", tools: [lookup, asTool], handoffs: [target] });

  const result = await parent.run("hi", { runId: RUN_ID });

  assert.ok(asTool instanceof AgentTool);
  assert.equal(result.status, "completed");
  const started = await runStarted(fixture.store);
  const root = started.agent as JsonObject;
  const agents = started.agents as Readonly<Record<string, JsonObject>>;
  assert.equal(started.v, 2);
  assert.deepEqual(
    (root.tools as readonly JsonObject[]).map((declared) => declared.name),
    ["lookup"],
  );
  assert.deepEqual(root.as_tools, [
    { agent: "child", name: "child", description: "d", parameters: DEFAULT_AS_TOOL_PARAMETERS },
  ]);
  assert.deepEqual(root.handoffs, ["target"]);
  assert.deepEqual(Object.keys(agents).sort(), ["child", "target"]);
  assert.equal(((agents.child.runtime as JsonObject).budgets as JsonObject).steps, 3);
  assert.equal(result.journalVersion, 2);
});

test("handoff back by name", async (t) => {
  const fixture = await answering(t);
  const billing = agent(fixture, { name: "billing", handoffs: ["triage"] });
  const triage = agent(fixture, { name: "triage", handoffs: [billing] });

  assert.equal((await triage.run("hi", { runId: RUN_ID })).status, "completed");

  const started = await runStarted(fixture.store);
  const agents = started.agents as Readonly<Record<string, JsonObject>>;
  assert.deepEqual(Object.keys(agents).sort(), ["billing", "triage"]);
  assert.deepEqual(agents.billing.handoffs, ["triage"]);
  assert.deepEqual(agents.triage, started.agent);

  const store = new InMemoryStore();
  const unresolved = agent({ ...fixture, store }, { name: "triage", handoffs: [agent(fixture, { name: "x", handoffs: ["ghost"] })] });
  await assert.rejects(unresolved.run("hi", { runId: RUN_ID }), /must name an agents entry/);
  await assertNoRun(store);
});

test("handoff item type", () => {
  assert.throws(() => new Agent({ name: "triage", model: "gpt-5.5", handoffs: [42 as never] }), {
    name: "TypeError",
    message: "handoffs[0] must be an Agent or an agent name",
  });
});

test("duplicate agent name", async (t) => {
  const fixture = await answering(t);
  const first = agent(fixture, { name: "x" });
  const second = agent(fixture, { name: "x", instructions: "Other." });
  const rootNamed = agent(fixture, { name: "parent" });
  const parentKeyed = agent(fixture, { name: "x", secrets: { token: PARENT_USER_SECRET } });
  const childKeyed = agent(fixture, { name: "x", secrets: { token: CHILD_USER_SECRET } });
  const rejected: readonly (readonly [string, Partial<AgentOptions>])[] = [
    ["as-tool and handoff", { tools: [first.asTool({ name: "ask_x", description: "d" })], handoffs: [second] }],
    ["same doc, other secrets", { tools: [parentKeyed.asTool({ name: "ask_x", description: "d" })], handoffs: [childKeyed] }],
    ["child named as root", { tools: [rootNamed.asTool({ name: "ask_parent", description: "d" })] }],
  ];
  for (const [name, options] of rejected) {
    const store = new InMemoryStore();
    const parent = agent({ ...fixture, store }, { name: "parent", ...options });

    await assert.rejects(
      parent.run("hi", { runId: RUN_ID }),
      { name: "StartError", message: /^agent name '\w+' names two different agents$/ },
      name,
    );

    await assertNoRun(store);
  }

  const sameObject = agent(fixture, {
    name: "parent",
    tools: [first.asTool({ name: "ask_x", description: "d" })],
    handoffs: [first],
  });
  assert.equal((await sameObject.run("hi", { runId: RUN_ID })).status, "completed");
});

test("cycle is AgentCycle", () => {
  const runtime = {
    budgets: { model_calls: 50, steps: 25, tool_calls_per_tool: 20 },
    fallback: [],
    models: {},
    retry: { base_ms: 500, cap_ms: 30_000, max_retries: 3 },
    trim_margin_pct: 15,
  };
  const calling = (name: string, callee: string): JsonObject => ({
    name,
    model: "gpt-5.5",
    instructions: "",
    runtime,
    tools: [],
    as_tools: [{ agent: callee, name: `ask_${callee}`, description: "d", parameters: DEFAULT_AS_TOOL_PARAMETERS }],
  });
  const a = calling("a", "b");

  assert.throws(
    () =>
      startCore(new CoreRun(), {
        v: 2,
        run_id: RUN_ID,
        tenant: DEFAULT_TENANT,
        input: "hi",
        agent: a,
        agents: { a, b: calling("b", "a") },
      }),
    (error: unknown) => error instanceof AgentCycle && error instanceof StartError && /as-tool cycle/.test(error.message),
  );
});

test("depth 6", async (t) => {
  const fixture = await answering(t);
  let callee = agent(fixture, { name: "level6" });
  for (let level = 5; level >= 1; level -= 1) {
    callee = agent(fixture, { name: `level${level}`, tools: [callee.asTool({ description: "d" })] });
  }
  const root = agent(fixture, { name: "root", tools: [callee.asTool({ description: "d" })] });

  await assert.rejects(root.run("hi", { runId: RUN_ID }), (error: unknown) => {
    assert.ok(error instanceof StartError);
    assert.match(error.message, /agent_depth_limit/);
    return true;
  });
  await assertNoRun(fixture.store);
});

test("reserved run id", async (t) => {
  const fixture = await answering(t);
  const assistant = agent(fixture, { name: "assistant" });

  await assert.rejects(assistant.run("hi", { runId: "c-123" }), /reserved_run_id/);

  assert.equal(await fixture.store.load(DEFAULT_TENANT, "c-123"), undefined);
});

test("memory needs tenant", async (t) => {
  const fixture = await answering(t);
  const child = agent(fixture, { name: "child", memory: memory() });
  const parent = agent(fixture, { name: "parent", tools: [child.asTool({ description: "d" })] });

  await assert.rejects(parent.run("hi", { runId: RUN_ID }), (error: unknown) => {
    assert.ok(error instanceof StartError);
    assert.match(error.message, /memory_requires_tenant: agents\.child\.memory needs a tenant/);
    return true;
  });
  await assertNoRun(fixture.store);

  const result = await parent.run("hi", { runId: RUN_ID, tenant: "a", memoryNamespace: "users.7" });

  assert.equal(result.status, "completed");
  const started = await runStarted(fixture.store, "a");
  assert.equal(started.memory_namespace, "users.7");
  assert.deepEqual((started.agents as Readonly<Record<string, JsonObject>>).child.memory, {
    name: "notes",
    namespace: "default",
  });
});

test("tenantless start reports the tenant before any MCP work", async (t) => {
  const BEARER_ENV = "TREE_TENANTLESS_BEARER";
  for (const bearerSet of [false, true]) {
    await t.test(bearerSet ? "bearer set" : "bearer unset", async (t) => {
      if (bearerSet) {
        process.env[BEARER_ENV] = PARENT_BEARER;
      } else {
        delete process.env[BEARER_ENV];
      }
      t.after(() => {
        delete process.env[BEARER_ENV];
      });
      const server = await FakeMcpHttp.start({ tools: [textTool("search")] });
      t.after(() => server.close());
      const fixture = await answering(t);
      const child = agent(fixture, {
        name: "child",
        memory: memory(),
        mcp: [McpHttp({ name: "docs", url: server.url, bearerEnv: BEARER_ENV })],
      });
      const parent = agent(fixture, { name: "parent", tools: [child.asTool({ description: "d" })] });

      await assert.rejects(parent.run("hi", { runId: RUN_ID }), /memory_requires_tenant/);

      assert.deepEqual(server.records, []);
      t.after(() => parent.close());
    });
  }
});

test("memoryNamespace invalid", async (t) => {
  const fixture = await answering(t);
  const assistant = agent(fixture, { name: "assistant" });

  await assert.rejects(assistant.run("hi", { runId: RUN_ID, memoryNamespace: "a/b" }), StartError);

  await assertNoRun(fixture.store);
});

test("secret_conflict", async (t) => {
  withoutProviderEnv(t);
  const server = await fake(t, { replies: [openaiReply({ text: "done" })] });
  process.env.PARENT_SEARCH_BEARER = PARENT_BEARER;
  process.env.CHILD_SEARCH_BEARER = CHILD_BEARER;
  t.after(() => {
    delete process.env.PARENT_SEARCH_BEARER;
    delete process.env.CHILD_SEARCH_BEARER;
  });
  const search = (bearerEnv: string) => McpHttp({ name: "search", url: "http://127.0.0.1:9/mcp", bearerEnv });
  const conflicts: readonly (readonly [Partial<AgentOptions>, Partial<AgentOptions>, string])[] = [
    [
      { providers: anthropicKeyed(server.url, PARENT_ANTHROPIC_KEY) },
      { providers: anthropicKeyed(server.url, CHILD_ANTHROPIC_KEY) },
      "secret_conflict: providers.anthropic",
    ],
    [{ mcp: [search("PARENT_SEARCH_BEARER")] }, { mcp: [search("CHILD_SEARCH_BEARER")] }, "secret_conflict: mcp.search"],
    [{ secrets: { token: PARENT_USER_SECRET } }, { secrets: { token: CHILD_USER_SECRET } }, "secret_conflict: user.token"],
  ];
  const values = [PARENT_ANTHROPIC_KEY, CHILD_ANTHROPIC_KEY, PARENT_BEARER, CHILD_BEARER, PARENT_USER_SECRET, CHILD_USER_SECRET];
  for (const [parentOptions, childOptions, expected] of conflicts) {
    const fixture = { store: new InMemoryStore(), providers: openaiAt(server.url) };
    const child = agent(fixture, { name: "child", ...childOptions });
    const parent = agent(fixture, { name: "parent", tools: [child.asTool({ description: "d" })], ...parentOptions });

    await assert.rejects(parent.run("hi", { runId: RUN_ID }), (error: unknown) => {
      assert.ok(error instanceof StartError);
      assert.equal(error.message, expected);
      assert.deepEqual(
        values.filter((value) => String(error.stack).includes(value)),
        [],
      );
      return true;
    });
    await assertNoRun(fixture.store);
  }
  assert.equal(server.requests.length, 0);
});

test("same name same value", async (t) => {
  const fixture = await answering(t);
  const child = agent(fixture, { name: "child", secrets: { token: PARENT_USER_SECRET } });
  const parent = agent(fixture, {
    name: "parent",
    tools: [child.asTool({ description: "d" })],
    secrets: { token: PARENT_USER_SECRET },
  });

  assert.equal((await parent.run("hi", { runId: RUN_ID })).status, "completed");
});

test("secret_conflict at resume", async (t) => {
  withoutProviderEnv(t);
  const server = await fake(t, { replies: [openaiReply({ calls: [{ name: "guarded", arguments: {} }] })] });
  const store = new InMemoryStore();
  const built = (childKey: string): Agent => {
    const child = new Agent({ name: "child", model: "gpt-5.5", store, providers: anthropicKeyed(server.url, childKey) });
    return new Agent({
      name: "parent",
      model: "gpt-5.5",
      tools: [guarded, child.asTool({ description: "d" })],
      store,
      providers: anthropicKeyed(server.url, PARENT_ANTHROPIC_KEY),
    });
  };
  const suspended = await built(PARENT_ANTHROPIC_KEY).run("hi", { runId: RUN_ID });
  assert.equal(suspended.status, "suspended");
  const before = await journal(store, RUN_ID);

  await assert.rejects(
    built(CHILD_ANTHROPIC_KEY).approve(RUN_ID, suspended.pendingApprovals[0].callId),
    (error: unknown) => {
      assert.ok(error instanceof StartError);
      assert.equal(error.message, "secret_conflict: providers.anthropic");
      return true;
    },
  );

  assert.deepEqual(await journal(store, RUN_ID), before);
  assert.equal(server.requests.length, 1);
});
