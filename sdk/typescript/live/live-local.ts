import { Providers } from "hawser-agents";

import { TWO_TOOLS_INPUT, finish, journalEntries, liveAgent, openStore, report, twoToolsProblems } from "./live-common.ts";
import { runWithTimeout } from "./live-guards.ts";

const model = process.env["HAWSER_AGENTS_EXAMPLE_MODEL"] ?? "local:gpt-oss:120b";
const baseUrl = process.env["HAWSER_AGENTS_LOCAL_BASE_URL"] ?? "https://ollama.com/v1";
const contextWindow = Number(process.env["HAWSER_AGENTS_EXAMPLE_CONTEXT_WINDOW"] ?? "131072");
const apiKey = process.env["OLLAMA_API_KEY"];

if (apiKey === undefined) {
  throw new Error("OLLAMA_API_KEY is required");
}

const store = openStore();
const providers = new Providers({ local: { baseUrl, apiKey } });
const agent = liveAgent(model, store, { [model]: { contextWindow } }, providers);

try {
  const result = await runWithTimeout(() => agent.run(TWO_TOOLS_INPUT));
  const entries = await journalEntries(store, result.runId);
  report(result, entries);
  finish(twoToolsProblems(result, entries));
} finally {
  store.close();
}
