import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import { Agent } from "../src/agent.ts";
import { AgentMismatch, TenantRunCap } from "../src/errors.ts";
import { Providers } from "../src/providers.ts";
import type { TreeRuns } from "../src/runs.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { DEFAULT_TENANT, type Journal, type Store } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { agentStep, Workflow } from "../src/workflow.ts";
import { fake, openaiAt } from "./agent-helpers.ts";
import { CHILD_BUDGET_MS } from "./child-process.ts";
import { PARKED_SIGNAL, SCENARIO_PROVIDERS, scenarioAgent } from "./crash-child.ts";
import { SCRIPT_USAGE, type Script } from "./fake-provider.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

const CHILD_ENTRY = fileURLToPath(new URL("./crash-child.ts", import.meta.url));
const AGENT_YAML = "schema_version: 1\nname: assistant\nmodel: gpt-5.5\n";
const WORKFLOW_YAML = [
  "schema_version: 2",
  "agents:",
  "  auditor:",
  "    model: gpt-5.5",
  "workflows:",
  "  audit:",
  "    steps:",
  "      - kind: agent",
  "        id: check",
  "        agent: auditor",
  "        input: /input/text",
  "",
].join("\n");
const GUARDED_STEP: Script = { steps: [[{ name: "guarded", arguments: { id: 7 } }]], final: "done", usage: SCRIPT_USAGE };
const GUARDED_CALL_ID = "call_0_0";
const JOURNAL_VERSION_1 = 1;

const guarded = tool({ name: "guarded", description: "Guarded", requiresApproval: true, execute: async () => "ok" });

type Scripted = { readonly agent: Agent; readonly store: InMemoryStore; readonly requests: () => number };

async function scriptedAgent(t: TestContext, options: { readonly tenantRunCap?: number } = {}): Promise<Scripted> {
  const server = await fake(t, { script: GUARDED_STEP });
  const store = new InMemoryStore(options);
  const providers = openaiAt(server.url);
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [guarded], store, providers });
  return { agent, store, requests: () => server.requests.length };
}

async function stored(store: Store, runId: string, tenant = DEFAULT_TENANT): Promise<Journal> {
  const journal = await store.load(tenant, runId);
  assert.ok(journal !== undefined, `run ${runId} has no journal`);
  return journal;
}

function entryTypesOf(journal: Journal): string[] {
  return journal.entries.map((entry) => String((JSON.parse(entry) as { readonly type: unknown }).type));
}

type Abandoned = {
  readonly path: string;
  readonly runId: string;
  readonly providerUrl: string;
  readonly executionLog: string;
};

async function runKilledMidTool(t: TestContext): Promise<Abandoned> {
  const directory = temporaryDirectory(t);
  const server = await fake(t, SCENARIO_PROVIDERS.two_tools);
  const abandoned = {
    path: join(directory, "journal.db"),
    runId: "abandoned",
    providerUrl: server.url,
    executionLog: join(directory, "executions.log"),
  };
  const child = spawn(
    process.execPath,
    [
      CHILD_ENTRY,
      "--action=run",
      `--store=sqlite:${abandoned.path}`,
      `--run-id=${abandoned.runId}`,
      `--provider-url=${abandoned.providerUrl}`,
      `--execution-log=${abandoned.executionLog}`,
      "--park-execution=1",
    ],
    { timeout: CHILD_BUDGET_MS, killSignal: "SIGKILL" },
  );
  const closed = once(child, "close");
  let stdout = "";
  for await (const chunk of child.stdout) {
    stdout += String(chunk);
    if (stdout.split("\n").includes(PARKED_SIGNAL)) {
      break;
    }
  }
  child.kill("SIGKILL");
  const [code, signal] = (await closed) as [number | null, NodeJS.Signals | null];
  assert.deepEqual([code, signal], [null, "SIGKILL"], "child was not killed while parked in its tool");
  return abandoned;
}

function sqliteStore(t: TestContext, path: string, options: { readonly tenantRunCap?: number } = {}): SqliteStore {
  const store = new SqliteStore(path, options);
  t.after(() => store.close());
  return store;
}

test("get is read only", async (t) => {
  const { agent, store, requests } = await scriptedAgent(t);
  const suspended = await agent.run("clean up");
  const before = await stored(store, suspended.runId);
  const requestsBefore = requests();

  const read = await agent.get(suspended.runId);

  assert.deepEqual(read, suspended);
  assert.equal(read.journalVersion, JOURNAL_VERSION_1);
  assert.deepEqual(await stored(store, suspended.runId), before);
  assert.equal(requests(), requestsBefore);

  const abandoned = await runKilledMidTool(t);
  const durable = sqliteStore(t, abandoned.path);
  const inFlight = await stored(durable, abandoned.runId);
  const { providerUrl, executionLog } = abandoned;
  const reader = scenarioAgent({ store: durable, providerUrl, executionLog });

  const running = await reader.get(abandoned.runId);

  assert.deepEqual(
    { status: running.status, output: running.output, pendingApprovals: running.pendingApprovals },
    { status: "running", output: undefined, pendingApprovals: [] },
  );
  assert.deepEqual(await stored(durable, abandoned.runId), inFlight);
});

test("closeRun after kill frees slot", async (t) => {
  const abandoned = await runKilledMidTool(t);
  const durable = sqliteStore(t, abandoned.path, { tenantRunCap: 1 });
  const server = await fake(t, SCENARIO_PROVIDERS.two_tools);
  const agent = scenarioAgent({ store: durable, providerUrl: server.url, executionLog: abandoned.executionLog });
  await assert.rejects(agent.run("do the task", { runId: "next" }), TenantRunCap);

  const closed = await agent.closeRun(abandoned.runId);

  assert.deepEqual(
    { status: closed.status, reason: closed.reason, journalVersion: closed.journalVersion },
    { status: "stopped", reason: "closed", journalVersion: JOURNAL_VERSION_1 },
  );
  const afterClose = await stored(durable, abandoned.runId);
  assert.equal(afterClose.closed, true);
  assert.deepEqual(entryTypesOf(afterClose).slice(-2), ["close_requested", "run_stopped"]);
  assert.deepEqual(await agent.get(abandoned.runId), closed);
  assert.deepEqual(await agent.resume(abandoned.runId), closed);
  assert.deepEqual(await agent.closeRun(abandoned.runId), closed);
  assert.deepEqual(await stored(durable, abandoned.runId), afterClose);
  assert.equal((await agent.run("do the task", { runId: "next" })).status, "completed");
});

test("closeRun by an agent lacking a journaled tool is AgentMismatch", async (t) => {
  const { agent, store } = await scriptedAgent(t);
  const suspended = await agent.run("clean up");
  const before = await stored(store, suspended.runId);
  const server = await fake(t, { script: GUARDED_STEP });
  const withoutGuarded = new Agent({ name: "assistant", model: "gpt-5.5", store, providers: openaiAt(server.url) });

  await assert.rejects(withoutGuarded.closeRun(suspended.runId), AgentMismatch);

  assert.deepEqual(await stored(store, suspended.runId), before);
});

test("closeRun terminal zero writes", async (t) => {
  const { agent, store, requests } = await scriptedAgent(t);
  const suspended = await agent.run("clean up");
  const completed = await agent.approve(suspended.runId, GUARDED_CALL_ID);
  const before = await stored(store, suspended.runId);
  const requestsBefore = requests();

  assert.deepEqual(await agent.closeRun(suspended.runId), completed);

  assert.deepEqual(await stored(store, suspended.runId), before);
  assert.equal(requests(), requestsBefore);
});

function agentFile(t: TestContext, content = AGENT_YAML): string {
  const path = join(temporaryDirectory(t), "agent.yaml");
  writeFileSync(path, content);
  return path;
}

const PROVIDER_OWNERSHIP_CASES: readonly [string, (t: TestContext) => TreeRuns, number][] = [
  ["Agent without providers", () => new Agent({ name: "assistant", model: "gpt-5.5" }), 1],
  ["Agent with providers", () => new Agent({ name: "assistant", model: "gpt-5.5", providers: new Providers() }), 0],
  ["Agent.fromFile without providers", (t) => Agent.fromFile(agentFile(t)), 1],
  ["Agent.fromFile with providers", (t) => Agent.fromFile(agentFile(t), { providers: new Providers() }), 0],
  [
    "Workflow",
    () =>
      new Workflow({
        name: "flow",
        steps: [agentStep("draft", new Agent({ name: "writer", model: "gpt-5.5", providers: new Providers() }))],
      }),
    0,
  ],
  [
    "Workflow.fromFile without providers",
    (t) => Workflow.fromFile(agentFile(t, WORKFLOW_YAML), { workflow: "audit" }),
    1,
  ],
  [
    "Workflow.fromFile with providers",
    (t) => Workflow.fromFile(agentFile(t, WORKFLOW_YAML), { workflow: "audit", providers: new Providers() }),
    0,
  ],
];

test("close closes only the providers the SDK created", async (t) => {
  for (const [name, create, expectedCloses] of PROVIDER_OWNERSHIP_CASES) {
    await t.test(name, async (t) => {
      const closeProviders = t.mock.method(Providers.prototype, "close");
      const runs = create(t);

      await runs.close();

      assert.equal(closeProviders.mock.callCount(), expectedCloses);
    });
  }
});

test("close twice is harmless", async () => {
  const agent = new Agent({ name: "assistant", model: "gpt-5.5" });

  await agent.close();
  await agent.close();
});
