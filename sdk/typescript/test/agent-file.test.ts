import { after, test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import { Agent, type AgentOptions } from "../src/agent.ts";
import { AgentFileError } from "../src/errors.ts";
import { McpHttp, type McpServer } from "../src/mcp.ts";
import { Memory } from "../src/memory.ts";
import { Providers } from "../src/providers.ts";
import type { RunResult } from "../src/result.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { agentStep, branch, forEach, parallel, toolStep, whenCase, Workflow } from "../src/workflow.ts";
import { API_KEY, fake, openaiReply, recordingClock, type Call } from "./agent-helpers.ts";
import { FakeMcpHttp, textTool } from "./fake-mcp.ts";
import { fixture, type FakeProvider, type FakeReply } from "./fake-provider.ts";
import { ExactMemory } from "./memory-port.ts";

const AGENTS = fileURLToPath(new URL("../../../conformance/governance/agents/", import.meta.url));
const FIXTURES = fileURLToPath(new URL("./fixtures/", import.meta.url));
const SCRATCH = mkdtempSync(join(tmpdir(), "hawser-agents-agent-file-"));
const RUN_ID = "agent-file-run";
const MODEL = "gpt-5.5";
const FILE_MAX_BYTES = 1024 * 1024;
const DEPTH_MAX = 64;
const DEPTH_ABOVE_ARGS = 4;
const ORDER_ARGS = { type: "object", properties: { order_id: { type: "string" } }, required: ["order_id"] };
const INTERNAL_ORDER_ARGS = { type: "object", properties: { order_id: { enum: ["internal"] } } };
const DEEP_ARGS_PATH = "permissions.allow[0].args" + ".items".repeat(60);
const DUPLICATE_JSON = '{"schema_version":1,"name":"a","model":"gpt-5.5","name":"b"}';
const DUPLICATE_YAML = "schema_version: 1\nname: a\nmodel: gpt-5.5\nname: b\n";
const NOT_UTF8 = Buffer.from([0x7b, 0x22, 0xff, 0x22, 0x7d]);
let scratchFiles = 0;

after(() => rmSync(SCRATCH, { recursive: true, force: true }));

const lookupOrder = tool({
  name: "lookup_order",
  description: "Look up an order",
  parameters: ORDER_ARGS,
  execute: async ({ order_id }) => order_id,
});
const searchDocs = tool({ name: "search_docs", description: "Search the docs", execute: async ({ query }) => query });
const unused = tool({ name: "unused", description: "Never named by a file", execute: async () => "unused" });
const HOST_TOOLS = [searchDocs, unused, lookupOrder];

type Document = Record<string, unknown>;

function minimal(members: Document = {}): Document {
  return { schema_version: 1, name: "helper", model: MODEL, ...members };
}

function scratchPath(name: string): string {
  scratchFiles += 1;
  return join(SCRATCH, `${scratchFiles}-${name}`);
}

function writeFile(name: string, content: string | Buffer): string {
  const path = scratchPath(name);
  writeFileSync(path, content);
  return path;
}

function scratchDirectory(name: string): string {
  const path = scratchPath(name);
  mkdirSync(path);
  return path;
}

function jsonFile(document: Document, name = "agent.json"): string {
  return writeFile(name, JSON.stringify(document));
}

function nestedItems(depth: number): Document {
  let schema: Document = {};
  for (let level = 1; level < depth; level += 1) {
    schema = { items: schema };
  }
  return schema;
}

function withArgsDepth(depth: number): Document {
  const rule = { tool: "search_docs", args: nestedItems(depth - DEPTH_ABOVE_ARGS) };
  return minimal({ permissions: { allow: [rule], deny: [] } });
}

function sized(sizeBytes: number): string {
  const overhead = JSON.stringify(minimal({ instructions: "" })).length;
  return JSON.stringify(minimal({ instructions: "a".repeat(sizeBytes - overhead) }));
}

function providersAt(provider: FakeProvider): Providers {
  const config = { baseUrl: provider.url, apiKey: API_KEY };
  return new Providers({ openai: config, anthropic: config, clock: recordingClock() });
}

async function mcpServer(t: TestContext, name: string): Promise<{ server: McpServer; fake: FakeMcpHttp }> {
  const fakeServer = await FakeMcpHttp.start({ tools: [textTool("search")] });
  t.after(() => fakeServer.close());
  return { server: McpHttp({ name, url: fakeServer.url }), fake: fakeServer };
}

async function run(agent: Agent): Promise<void> {
  try {
    await agent.run("Where is my order?", { runId: RUN_ID });
  } finally {
    await agent.close();
  }
}

async function entries(store: InMemoryStore): Promise<readonly string[]> {
  const loaded = await store.load(DEFAULT_TENANT, RUN_ID);
  assert.ok(loaded !== undefined);
  return loaded.entries;
}

async function sameJournal(
  t: TestContext,
  reply: FakeReply,
  codeOptions: AgentOptions,
  fileAgent: (store: InMemoryStore, providers: Providers) => Agent,
): Promise<void> {
  const provider = await fake(t, { replies: [reply, reply] });
  const codeStore = new InMemoryStore();
  const fileStore = new InMemoryStore();
  await run(new Agent({ ...codeOptions, store: codeStore, providers: providersAt(provider) }));
  await run(fileAgent(fileStore, providersAt(provider)));
  assert.deepEqual(await entries(fileStore), await entries(codeStore));
}

for (const fileName of ["full.json", "full.yaml"]) {
  test(`file agent journal equals code agent: ${fileName}`, async (t) => {
    const { server: docs } = await mcpServer(t, "docs");

    await sameJournal(
      t,
      { body: fixture("anthropic-text.json") },
      {
        name: "support-agent",
        model: "anthropic:claude-sonnet-5",
        instructions: "Answer support questions from the docs.\nCite the page you used.",
        tools: [lookupOrder, searchDocs],
        fallback: ["openai:gpt-5.5"],
        permissions: {
          allow: [{ tool: "search_docs" }, { tool: "lookup_order", args: ORDER_ARGS }, { tool: "docs/*" }],
          deny: [{ tool: "lookup_order", args: INTERNAL_ORDER_ARGS }],
        },
        budgets: { modelCalls: 20, steps: 10, toolCallsPerTool: 5, tokens: 200_000 },
        retry: { baseMs: 250, capMs: 8000, maxRetries: 2 },
        trimMarginPct: 20,
        models: { "openai:gpt-5.5": { contextWindow: 400_000, maxOutputTokens: 16_000 } },
        mcp: [docs],
      },
      (store, providers) => Agent.fromFile(join(AGENTS, fileName), { tools: HOST_TOOLS, mcp: [docs], store, providers }),
    );
  });
}

const ROUND_TRIPS: readonly (readonly [string, Document, AgentOptions])[] = [
  ["absent keys take defaults", {}, { name: "helper", model: MODEL }],
  [
    "partial sections keep defaults",
    {
      tools: ["search_docs"],
      permissions: { allow: [{ tool: "search_docs" }], deny: [] },
      budgets: { steps: 5 },
      retry: { max_retries: 1 },
      models: { [MODEL]: { max_output_tokens: 4096 } },
    },
    {
      name: "helper",
      model: MODEL,
      tools: [searchDocs],
      permissions: { allow: [{ tool: "search_docs" }] },
      budgets: { steps: 5 },
      retry: { maxRetries: 1 },
      models: { [MODEL]: { maxOutputTokens: 4096 } },
    },
  ],
  [
    "tree caps",
    { schema_version: 2, max_children: 4, max_hops: 2 },
    { name: "helper", model: MODEL, maxChildren: 4, maxHops: 2 },
  ],
];

for (const [name, members, codeOptions] of ROUND_TRIPS) {
  test(`every field round trips: ${name}`, async (t) => {
    const path = jsonFile(minimal(members));

    await sameJournal(t, openaiReply({ text: "Done." }), codeOptions, (store, providers) =>
      Agent.fromFile(path, { tools: HOST_TOOLS, store, providers }),
    );
  });
}

const FR18_CASES: readonly (readonly [string, string, string | Buffer, string])[] = [
  [
    "unknown version",
    "agent.json",
    JSON.stringify(minimal({ schema_version: 3 })),
    "schema_version: unsupported version; supported: 1, 2",
  ],
  ["unknown key", "agent.json", JSON.stringify(minimal({ color: "blue" })), "color: unknown field"],
  ["url", "agent.json", JSON.stringify(minimal({ url: "https://example.com/mcp" })), "url: unknown field"],
  ["bearer_env", "agent.json", JSON.stringify(minimal({ bearer_env: "DOCS_TOKEN" })), "bearer_env: unknown field"],
  ["api_key", "agent.json", JSON.stringify(minimal({ api_key: "x" })), "api_key: unknown field"],
  [
    "missing tool",
    "agent.json",
    JSON.stringify(minimal({ tools: ["search_docs", "drop_tables"] })),
    "tools[1]: must name a host tool",
  ],
  [
    "missing server",
    "agent.json",
    JSON.stringify(minimal({ mcp_servers: ["files"] })),
    "mcp_servers[0]: must name a host MCP server",
  ],
  ["duplicate key json", "agent.json", DUPLICATE_JSON, "name: duplicate key"],
  ["duplicate key yaml", "agent.yaml", DUPLICATE_YAML, "name: duplicate key"],
  ["over 1 MiB", "agent.json", sized(FILE_MAX_BYTES + 1), "larger than 1 MiB"],
  [
    "depth 65",
    "agent.yml",
    JSON.stringify(withArgsDepth(DEPTH_MAX + 1)),
    `${DEEP_ARGS_PATH}: exceeds 64 nesting levels`,
  ],
  ["bad suffix", "agent.txt", JSON.stringify(minimal()), "must end in .json, .yaml or .yml"],
  ["not UTF-8", "agent.json", NOT_UTF8, "must be UTF-8 text"],
];

for (const [name, fileName, content, problem] of FR18_CASES) {
  test(`fr18 case: ${name}`, () => {
    const path = writeFile(fileName, content);

    assert.throws(
      () => Agent.fromFile(path, { tools: HOST_TOOLS }),
      (error: unknown) =>
        error instanceof AgentFileError && error.path === path && error.problem.startsWith(problem),
    );
  });
}

const UNREADABLE_CASES: readonly (readonly [string, () => string, string])[] = [
  ["missing file", () => join(SCRATCH, "absent.yaml"), "ENOENT"],
  ["directory path", () => scratchDirectory("agent.json"), "EISDIR"],
];

for (const [name, unreadablePath, code] of UNREADABLE_CASES) {
  test(`${name} is AgentFileError`, () => {
    const path = unreadablePath();

    assert.throws(
      () => Agent.fromFile(path),
      (error: unknown) =>
        error instanceof AgentFileError &&
        error.path === path &&
        error.problem === "cannot be read" &&
        (error.cause as NodeJS.ErrnoException).code === code,
    );
  });
}

test("file of exactly 1 MiB loads", () => {
  const path = writeFile("agent.json", sized(FILE_MAX_BYTES));

  assert.ok(Agent.fromFile(path) instanceof Agent);
});

test("bearer_env key: zero MCP requests", async (t) => {
  const { server: docs, fake: docsFake } = await mcpServer(t, "docs");
  const path = jsonFile(minimal({ mcp_servers: ["docs"], bearer_env: "DOCS_TOKEN" }));

  assert.throws(() => Agent.fromFile(path, { mcp: [docs] }), AgentFileError);
  assert.deepEqual(docsFake.records, []);
});

test("unattached server not used", async (t) => {
  const { server: docs } = await mcpServer(t, "docs");
  const { server: files, fake: filesFake } = await mcpServer(t, "files");
  const provider = await fake(t, { replies: [openaiReply({ text: "Done." })] });
  const path = jsonFile(minimal({ mcp_servers: ["docs"], permissions: { allow: [{ tool: "docs/*" }], deny: [] } }));
  const store = new InMemoryStore();

  await run(Agent.fromFile(path, { mcp: [files, docs], store, providers: providersAt(provider) }));

  const [runStarted] = await entries(store);
  assert.ok(runStarted !== undefined);
  const started = JSON.parse(runStarted) as { agent: { mcp_servers: unknown } };
  assert.deepEqual(started.agent.mcp_servers, ["docs"]);
  assert.deepEqual(filesFake.records, []);
});

const QUESTION = "Where is my order?";
const TRIAGE_INPUT = { topic: "rust", tags: [{ text: "a" }] };

const shout = tool({
  name: "shout",
  description: "Upper-case a text",
  execute: async ({ text }) => String(text).toUpperCase(),
});

async function embed(texts: readonly string[]): Promise<number[][]> {
  return texts.map(() => [1, 0]);
}

function calling(name: string, args: Call["arguments"] = {}): FakeReply {
  return openaiReply({ calls: [{ name, arguments: args }] });
}

function answering(text: string): FakeReply {
  return openaiReply({ text });
}

type TreeRun = { readonly result: RunResult; readonly journals: readonly (readonly string[])[] };

async function treeJournals(runs: Agent | Workflow, store: InMemoryStore): Promise<string[][]> {
  const journals: string[][] = [];
  for (const runId of await runs.treeRunIds(RUN_ID)) {
    const loaded = await store.load(DEFAULT_TENANT, runId);
    assert.ok(loaded !== undefined);
    journals.push([...loaded.entries]);
  }
  return journals;
}

async function agentTree(agent: Agent, store: InMemoryStore): Promise<TreeRun> {
  try {
    const result = await agent.run(QUESTION, { runId: RUN_ID, tenant: DEFAULT_TENANT });
    return { result, journals: await treeJournals(agent, store) };
  } finally {
    await agent.close();
  }
}

async function workflowTree(workflow: Workflow, store: InMemoryStore): Promise<TreeRun> {
  try {
    const result = await workflow.run(TRIAGE_INPUT, { runId: RUN_ID });
    return { result, journals: await treeJournals(workflow, store) };
  } finally {
    await workflow.close();
  }
}

function startedName(journal: readonly string[]): unknown {
  const [runStarted] = journal;
  assert.ok(runStarted !== undefined);
  return (JSON.parse(runStarted) as { agent: { name: unknown } }).agent.name;
}

function v2(members: Document = {}): Document {
  return { schema_version: 2, name: "helper", model: MODEL, ...members };
}

test("v2 system runs its tree and journals like its code twin", async (t) => {
  const replies = [
    calling("researcher", { input: QUESTION }),
    answering("Order 7 shipped."),
    calling("handoff__closer"),
    answering("Closed."),
  ];
  const provider = await fake(t, { replies: [...replies, ...replies] });
  const notes = new Memory({ name: "notes", adapter: new ExactMemory(), embed });
  const codeStore = new InMemoryStore();
  const fileStore = new InMemoryStore();
  const providers = providersAt(provider);
  const researcher = new Agent({
    name: "researcher",
    model: MODEL,
    instructions: "You research.",
    tools: [searchDocs],
    store: codeStore,
    providers,
  });
  const closer = new Agent({ name: "closer", model: MODEL, instructions: "You close.", store: codeStore, providers });
  const router = new Agent({
    name: "router",
    model: MODEL,
    instructions: "You route requests.",
    tools: [researcher.asTool({ description: "Ask the researcher" })],
    handoffs: [closer],
    memory: new Memory({ name: "notes", adapter: notes.adapter, embed, namespace: "support" }),
    permissions: { allow: [{ tool: "researcher" }, { tool: "handoff__closer" }] },
    store: codeStore,
    providers,
  });

  const code = await agentTree(router, codeStore);
  const file = await agentTree(
    Agent.fromFile(join(FIXTURES, "system_v2.yaml"), {
      tools: HOST_TOOLS,
      memories: [notes],
      store: fileStore,
      providers: providersAt(provider),
    }),
    fileStore,
  );

  assert.deepEqual([file.result.status, file.result.output], ["completed", "Closed."]);
  assert.deepEqual(file.result.handedOffTo, [file.result.runId]);
  assert.deepEqual(file.journals.map(startedName), ["router", "researcher", "closer"]);
  assert.deepEqual(file.journals, code.journals);
});

test("handoff loop in file journals like its code twin", async (t) => {
  const path = jsonFile({
    schema_version: 2,
    name: "A",
    model: MODEL,
    instructions: "You are A.",
    handoffs: ["B"],
    permissions: { allow: [{ tool: "handoff__B" }], deny: [] },
    agents: {
      B: {
        model: MODEL,
        instructions: "You are B.",
        handoffs: ["A"],
        permissions: { allow: [{ tool: "handoff__A" }], deny: [] },
      },
    },
  });
  const replies = [calling("handoff__B"), answering("Done.")];
  const provider = await fake(t, { replies: [...replies, ...replies] });
  const codeStore = new InMemoryStore();
  const fileStore = new InMemoryStore();
  const providers = providersAt(provider);
  const b = new Agent({
    name: "B",
    model: MODEL,
    instructions: "You are B.",
    handoffs: ["A"],
    permissions: { allow: [{ tool: "handoff__A" }] },
    store: codeStore,
    providers,
  });
  const a = new Agent({
    name: "A",
    model: MODEL,
    instructions: "You are A.",
    handoffs: [b],
    permissions: { allow: [{ tool: "handoff__B" }] },
    store: codeStore,
    providers,
  });

  const code = await agentTree(a, codeStore);
  const file = await agentTree(Agent.fromFile(path, { store: fileStore, providers: providersAt(provider) }), fileStore);

  assert.deepEqual([file.result.output, file.result.handedOffTo], ["Done.", [file.result.runId]]);
  assert.deepEqual(file.journals, code.journals);
});

test("agent reached twice in file is built once", async (t) => {
  const path = jsonFile({
    schema_version: 2,
    name: "A",
    model: MODEL,
    instructions: "You are A.",
    as_tools: [{ agent: "C", description: "Ask C" }],
    handoffs: ["B"],
    permissions: { allow: [{ tool: "C" }, { tool: "handoff__B" }], deny: [] },
    agents: {
      B: {
        model: MODEL,
        instructions: "You are B.",
        handoffs: ["C"],
        permissions: { allow: [{ tool: "handoff__C" }], deny: [] },
      },
      C: { model: MODEL, instructions: "You are C." },
    },
  });
  const provider = await fake(t, {
    replies: [
      calling("C", { input: QUESTION }),
      answering("Asked."),
      calling("handoff__B"),
      calling("handoff__C"),
      answering("Done."),
    ],
  });
  const store = new InMemoryStore();

  const { result } = await agentTree(Agent.fromFile(path, { store, providers: providersAt(provider) }), store);

  assert.deepEqual([result.status, result.output], ["completed", "Done."]);
  assert.equal(result.handedOffTo.length, 2);
});

test("workflow file runs and journals like its code twin", async (t) => {
  const { server: files, fake: filesFake } = await mcpServer(t, "files");
  const drafts = [answering("A draft."), answering("A draft."), answering("A draft.")];
  const provider = await fake(t, { replies: [...drafts, ...drafts] });
  const codeStore = new InMemoryStore();
  const fileStore = new InMemoryStore();
  const providers = providersAt(provider);
  const writer = new Agent({ name: "writer", model: MODEL, instructions: "You write drafts.", store: codeStore, providers });
  const reviewer = new Agent({
    name: "reviewer",
    model: MODEL,
    instructions: "You review drafts.",
    store: codeStore,
    providers,
  });
  const triage = new Workflow({
    name: "triage",
    steps: [
      agentStep("draft", writer, { input: "/input/topic" }),
      branch("route", {
        cases: [
          whenCase({ type: "string" }, [agentStep("review", reviewer, { input: "/input/topic" })], { at: "/input/topic" }),
        ],
      }),
      parallel("checks", [forEach("tags", "/input/tags", toolStep("tag", shout, { input: "/item" }))]),
      agentStep("polish", writer, { input: "/input/topic" }),
    ],
    maxConcurrency: 4,
    onFailure: "collect",
    store: codeStore,
  });

  const code = await workflowTree(triage, codeStore);
  const file = await workflowTree(
    Workflow.fromFile(join(FIXTURES, "workflow_v2.json"), {
      workflow: "triage",
      tools: [searchDocs, shout],
      mcp: [files],
      store: fileStore,
      providers: providersAt(provider),
    }),
    fileStore,
  );

  assert.equal(file.result.status, "completed");
  assert.deepEqual(file.journals, code.journals);
  assert.deepEqual(filesFake.records, []);
});

const AS_TOOL_CYCLE = v2({
  as_tools: [{ agent: "b", description: "Ask b" }],
  agents: {
    a: { model: MODEL, as_tools: [{ agent: "b", description: "Ask b" }] },
    b: { model: MODEL, as_tools: [{ agent: "a", description: "Ask a" }] },
  },
});
const WORKFLOW_FILE = readFileSync(join(FIXTURES, "workflow_v2.json"), "utf8");

function notesMemory(name: string): Memory {
  return new Memory({ name, adapter: new ExactMemory(), embed });
}

const V2_REJECTIONS: readonly (readonly [string, string, (path: string) => unknown, string])[] = [
  [
    "unbound memory",
    JSON.stringify(v2({ memory: { name: "notes" } })),
    (path) => Agent.fromFile(path, { memories: [notesMemory("other")] }),
    "memory.name: must name a host memory",
  ],
  [
    "dsn in file",
    JSON.stringify(v2({ memory: { name: "notes", dsn: "postgres://db/notes" } })),
    (path) => Agent.fromFile(path, { memories: [notesMemory("notes")] }),
    "memory.dsn: unknown field",
  ],
  [
    "cycle in file",
    JSON.stringify(AS_TOOL_CYCLE),
    (path) => Agent.fromFile(path),
    "agents.a.as_tools[0].agent: as-tool cycle",
  ],
  ["no root agent", WORKFLOW_FILE, (path) => Agent.fromFile(path, { tools: [shout] }), "file defines no root agent"],
  [
    "unknown workflow",
    WORKFLOW_FILE,
    (path) => Workflow.fromFile(path, { workflow: "absent", tools: [shout] }),
    "defines no workflow 'absent'",
  ],
  [
    "inherited workflow name",
    WORKFLOW_FILE,
    (path) => Workflow.fromFile(path, { workflow: "toString", tools: [shout] }),
    "defines no workflow 'toString'",
  ],
];

for (const [name, content, load, problem] of V2_REJECTIONS) {
  test(`v2 file rejection is AgentFileError: ${name}`, () => {
    const path = writeFile("system.json", content);

    assert.throws(
      () => load(path),
      (error: unknown) =>
        error instanceof AgentFileError && error.path === path && error.problem.startsWith(problem),
    );
  });
}
