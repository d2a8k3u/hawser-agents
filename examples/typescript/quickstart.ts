import { Agent, tool } from "hawser-agents";

const model = process.env.HAWSER_AGENTS_EXAMPLE_MODEL ?? "gpt-5.5";

const db = {
  search: async (query: unknown): Promise<string[]> => [
    `${String(query)}: Ada Lovelace`,
    `${String(query)}: Grace Hopper`,
  ],
};

const searchDatabase = tool({
  name: "search_database",
  description: "Search internal database",
  parameters: {
    type: "object",
    properties: { query: { type: "string" } },
    required: ["query"],
    additionalProperties: false,
  },
  execute: async ({ query }) => db.search(query),
});

const agent = new Agent({
  name: "Research Agent",
  model,
  instructions: "Research the requested topic.",
  tools: [searchDatabase],
});

const result = await agent.run("Find information about our customers");

console.log(result.output);
