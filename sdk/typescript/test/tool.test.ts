import { test } from "node:test";
import assert from "node:assert/strict";

import { CoreRun } from "../src/core.ts";
import { tool } from "../src/tool.ts";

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
