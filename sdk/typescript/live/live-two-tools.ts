import { TWO_TOOLS_INPUT, finish, journalEntries, liveAgent, openStore, report, twoToolsProblems } from "./live-common.ts";
import { runWithTimeout } from "./live-guards.ts";

const model = process.env["HAWSER_AGENTS_EXAMPLE_MODEL"];
const contextWindow = process.env["HAWSER_AGENTS_EXAMPLE_CONTEXT_WINDOW"];

if (model === undefined) {
  throw new Error("HAWSER_AGENTS_EXAMPLE_MODEL is required");
}

const store = openStore();
const models = contextWindow ? { [model]: { contextWindow: Number(contextWindow) } } : {};
const agent = liveAgent(model, store, models);

try {
  const result = await runWithTimeout(() => agent.run(TWO_TOOLS_INPUT));
  const entries = await journalEntries(store, result.runId);
  report(result, entries);
  finish(twoToolsProblems(result, entries));
} finally {
  store.close();
}
