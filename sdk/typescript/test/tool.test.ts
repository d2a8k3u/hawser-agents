import { test } from "node:test";
import assert from "node:assert/strict";

import { Agent } from "../src/agent.ts";
import { CoreRun, type JsonObject } from "../src/core.ts";
import { StartError } from "../src/errors.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { tool, type ArgsOf, type Tool, type ToolContext } from "../src/tool.ts";
import { toolStep } from "../src/workflow.ts";
import { entriesOfType, fake, journal, openaiAt, requestBody } from "./agent-helpers.ts";
import { SCRIPT_USAGE, type FakeProvider } from "./fake-provider.ts";

type Equal<X, Y> = (<T>() => T extends X ? 1 : 2) extends <T>() => T extends Y ? 1 : 2 ? true : false;
type Expect<T extends true> = T;
type Open = { readonly [name: string]: unknown };

type NameSchema = {
  readonly type: "object";
  readonly properties: { readonly name: { readonly type: "string" }; readonly age: { readonly type: "integer" } };
  readonly required: readonly ["name"];
};
type Closed<S> = S & { readonly additionalProperties: false };
type Nested<S> = {
  readonly type: "object";
  readonly properties: { readonly inner: S };
  readonly required: readonly ["inner"];
  readonly additionalProperties: false;
};

export type Checks = [
  Expect<Equal<ArgsOf<{ readonly type: "string" }>, string>>,
  Expect<Equal<ArgsOf<{ readonly type: "integer" }>, number>>,
  Expect<Equal<ArgsOf<{ readonly type: "number" }>, number>>,
  Expect<Equal<ArgsOf<{ readonly type: "boolean" }>, boolean>>,
  Expect<Equal<ArgsOf<{ readonly type: "null" }>, null>>,
  Expect<Equal<ArgsOf<{ readonly type: readonly ["string", "null"] }>, string | null>>,
  Expect<Equal<ArgsOf<{ readonly enum: readonly ["a", "b"] }>, "a" | "b">>,
  Expect<Equal<ArgsOf<Closed<NameSchema>>, { name: string; age?: number }>>,
  Expect<Equal<ArgsOf<{ readonly type: "array"; readonly items: { readonly type: "string" } }>, string[]>>,
  Expect<Equal<ArgsOf<{ readonly type: "array" }>, unknown[]>>,
  Expect<Equal<ArgsOf<{ readonly description: "anything" }>, unknown>>,
  Expect<Equal<ArgsOf<NameSchema>, { name: string; age?: number } & Open>>,
  Expect<Equal<ArgsOf<NameSchema & { readonly additionalProperties: true }>, { name: string; age?: number } & Open>>,
  Expect<
    Equal<
      ArgsOf<NameSchema & { readonly additionalProperties: { readonly type: "string" } }>,
      { name: string; age?: number } & Open
    >
  >,
  Expect<
    Equal<
      ArgsOf<Nested<Nested<Nested<Nested<Closed<NameSchema>>>>>>,
      { inner: { inner: { inner: { inner: { name: string; age?: number } } } } }
    >
  >,
  Expect<Equal<Equal<ArgsOf<Closed<NameSchema>>, { name?: string; age?: number }>, false>>,
  Expect<Equal<Equal<ArgsOf<Closed<NameSchema>>["name"], any>, false>>,
];

const CONTEXT: ToolContext = { runId: "tool-test", idempotencyKey: "tool-test:1", signal: new AbortController().signal };

test("tool types execute args from a literal object schema and keeps JsonObject otherwise", async () => {
  const untypedSchema: JsonObject = { type: "object" };
  const literal = tool({
    name: "literal",
    description: "Literal schema",
    parameters: {
      type: "object",
      properties: { query: { type: "string" }, limit: { type: "integer" } },
      required: ["query"],
      additionalProperties: false,
    },
    execute: async (args) => {
      const typed: Expect<Equal<typeof args, { query: string; limit?: number }>> = true;
      return { typed, args };
    },
  });
  const fromVariable = tool({
    name: "from_variable",
    description: "Schema typed as JsonObject",
    parameters: untypedSchema,
    execute: async (args) => {
      const typed: Expect<Equal<typeof args, JsonObject>> = true;
      return { typed, args };
    },
  });
  const absent = tool({
    name: "absent",
    description: "No schema",
    execute: async (args) => {
      const typed: Expect<Equal<typeof args, JsonObject>> = true;
      return { typed, args };
    },
  });
  const notObject = tool({
    name: "not_object",
    description: "Schema without type object",
    parameters: { properties: { query: { type: "string" } } },
    execute: async (args) => {
      const typed: Expect<Equal<typeof args, JsonObject>> = true;
      return { typed, args };
    },
  });

  for (const subject of [literal, fromVariable, absent, notObject]) {
    assert.deepEqual(await subject.execute({ query: "q" }, CONTEXT), { typed: true, args: { query: "q" } });
  }
});

test("typed tool fits every Tool consumer without a cast", () => {
  const typed = tool({
    name: "lookup",
    description: "Look up a record",
    parameters: { type: "object", properties: { id: { type: "string" } }, required: ["id"] },
    execute: async ({ id }) => id.toUpperCase(),
  });
  const asTool: Tool = typed;
  const inner = new Agent({ name: "inner", model: "gpt-5.5", tools: [typed] });
  const step = toolStep("s", typed, { input: "/x" });

  assert.doesNotThrow(
    () => new Agent({ name: "outer", model: "gpt-5.5", tools: [asTool, inner.asTool({ description: "Ask inner" })] }),
  );
  assert.deepEqual(step.tools, [typed]);
});

test("typed tool keeps the frozen runtime shape", () => {
  const parameters = { type: "object", properties: { token: { type: "string" } }, required: ["token"] } as const;
  const typed = tool({
    name: "secret_lookup",
    description: "Look up by token",
    parameters,
    requiresApproval: true,
    redact: ["/token"],
    execute: async ({ token }) => token.length,
  });
  const untyped = tool({ name: "plain", description: "Plain", execute: async () => null });

  assert.ok(Object.isFrozen(typed));
  assert.deepEqual(Object.keys(typed), Object.keys(untyped));
  assert.equal(typed.requiresApproval, true);
  assert.deepEqual(typed.redact, ["/token"]);
  assert.ok(Object.isFrozen(typed.redact));
  assert.equal(typed.parameters, parameters);

  const doc = new CoreRun().start({
    run_id: "typed-tool-test",
    agent: {
      name: "assistant",
      model: "gpt-5.5",
      instructions: "",
      runtime: {},
      tools: [{ name: typed.name, description: typed.description, parameters: typed.parameters }],
    },
    input: "Find the record",
  });
  assert.equal(doc.status, "running");
});

test("tool defaults parameters to object schema and core accepts it", () => {
  const search = tool({
    name: "search_database",
    description: "Search internal database",
    execute: async ({ query }) => ({ query }),
  });

  assert.deepEqual(search.parameters, { type: "object" });
  assert.equal(search.requiresApproval, false);

  const doc = new CoreRun().start({
    run_id: "tool-test",
    agent: {
      name: "assistant",
      model: "gpt-5.5",
      instructions: "",
      runtime: {},
      tools: [{ name: search.name, description: search.description, parameters: search.parameters }],
    },
    input: "Find customers",
  });
  assert.equal(doc.status, "running");
});

function lookupOrder(name: string): Tool {
  return tool({ name, description: "Look up an order", execute: async ({ order_id }) => `order ${String(order_id)}` });
}

function scriptedAgent(server: FakeProvider, tools: readonly Tool[], store?: InMemoryStore): Agent {
  return new Agent({
    name: "assistant",
    model: "gpt-5.5",
    providers: openaiAt(server.url),
    tools,
    store,
    permissions: { allow: [{ tool: "lookup_order" }] },
  });
}

test("tool name reaches request, journal and permissions", async (t) => {
  const server = await fake(t, {
    script: { steps: [[{ name: "lookup_order", arguments: { order_id: "o-1" } }]], final: "done", usage: SCRIPT_USAGE },
  });
  const store = new InMemoryStore();

  const result = await scriptedAgent(server, [lookupOrder("lookup_order")], store).run("Where is my order?");

  const offered = (requestBody(server.requests[0]).tools ?? []) as readonly { function: { name: string } }[];
  assert.deepEqual(
    offered.map((entry) => entry.function.name),
    ["lookup_order"],
  );
  const entries = await journal(store, result.runId);
  assert.deepEqual(
    entriesOfType(entries, "tool_called").map((entry) => entry.tool),
    ["lookup_order"],
  );
  assert.deepEqual(
    entriesOfType(entries, "tool_returned").map((entry) => entry.output),
    ["order o-1"],
  );
});

test("empty and duplicate tool names fail start before any provider call", async (t) => {
  const cases = [
    { tools: [lookupOrder("")], message: /tools\[0\]\.name/ },
    { tools: [lookupOrder("x"), lookupOrder("x")], message: /duplicate tool name/ },
  ];
  for (const { tools, message } of cases) {
    const server = await fake(t, { script: { steps: [], final: "done", usage: SCRIPT_USAGE } });

    await assert.rejects(scriptedAgent(server, tools).run("hi"), (error: unknown) => {
      assert.ok(error instanceof StartError);
      assert.match(error.message, message);
      return true;
    });
    assert.equal(server.requests.length, 0);
  }
});

export const deepTools: readonly Tool[] = [
  tool({
    name: "deep_01",
    description: "Deep 1",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "string" } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.toUpperCase(),
  }),
  tool({
    name: "deep_02",
    description: "Deep 2",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "integer" } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.toFixed(0),
  }),
  tool({
    name: "deep_03",
    description: "Deep 3",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "number" } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.toFixed(2),
  }),
  tool({
    name: "deep_04",
    description: "Deep 4",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "boolean" } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.valueOf(),
  }),
  tool({
    name: "deep_05",
    description: "Deep 5",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { enum: ["low", "high"] } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.toUpperCase(),
  }),
  tool({
    name: "deep_06",
    description: "Deep 6",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "array", items: { type: "string" } } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.join(","),
  }),
  tool({
    name: "deep_07",
    description: "Deep 7",
    parameters: { type: "object", required: ["a"], additionalProperties: false, properties: { a: { type: "object", required: ["b"], additionalProperties: false, properties: { b: { type: "object", required: ["c"], additionalProperties: false, properties: { c: { type: "object", required: ["d"], additionalProperties: false, properties: { d: { type: "object", required: ["v"], additionalProperties: false, properties: { v: { type: "string" } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.trim(),
  }),
  tool({
    name: "deep_08",
    description: "Deep 8",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: ["string", "null"] } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v?.toUpperCase() ?? null,
  }),
  tool({
    name: "deep_09",
    description: "Deep 9",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", properties: { v: { type: "string" } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v?.toUpperCase(),
  }),
  tool({
    name: "deep_10",
    description: "Deep 10",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "array", items: { type: "integer" } } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.reduce((total, value) => total + value, 0),
  }),
  tool({
    name: "deep_11",
    description: "Deep 11",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v", "w"], properties: { v: { type: "string" }, w: { type: "integer" } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.repeat(a.b.c.d.w),
  }),
  tool({
    name: "deep_12",
    description: "Deep 12",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { enum: [1, 2, 3] } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.toFixed(0),
  }),
  tool({
    name: "deep_13",
    description: "Deep 13",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "string", description: "Leaf" } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.toLowerCase(),
  }),
  tool({
    name: "deep_14",
    description: "Deep 14",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "number", default: 1 } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.toPrecision(3),
  }),
  tool({
    name: "deep_15",
    description: "Deep 15",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "array", items: { type: "boolean" } } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.every((flag) => flag.valueOf()),
  }),
  tool({
    name: "deep_16",
    description: "Deep 16",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], additionalProperties: { type: "string" }, properties: { v: { type: "string" } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.length,
  }),
  tool({
    name: "deep_17",
    description: "Deep 17",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: ["integer", "null"] } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v?.toFixed(0) ?? null,
  }),
  tool({
    name: "deep_18",
    description: "Deep 18",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "string", title: "Leaf" } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.at(0),
  }),
  tool({
    name: "deep_19",
    description: "Deep 19",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { enum: ["x", "y", "z"] } } } } } } } } } } },
    execute: async ({ a }) => a.b.c.d.v.charCodeAt(0),
  }),
  tool({
    name: "deep_20",
    description: "Deep 20",
    parameters: { type: "object", required: ["a"], properties: { a: { type: "object", required: ["b"], properties: { b: { type: "object", required: ["c"], properties: { c: { type: "object", required: ["d"], properties: { d: { type: "object", required: ["v"], properties: { v: { type: "array", items: { type: "number" } } } } } } } } } } } },
    execute: async ({ a }) => Math.max(...a.b.c.d.v),
  }),
];
