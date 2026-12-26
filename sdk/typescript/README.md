# hawser-agents for TypeScript

Run agents against OpenAI, Anthropic, Gemini or a local model and resume them after a crash, a restart or an approval. Every step of a run is written to a store before its effects start, so a run always continues from where it stopped.

The [Python SDK](https://pypi.org/project/hawser-agents/) has the same API with snake_case names; the differences are listed below.

## Install

```
npm install hawser-agents
```

You need Node.js 24.20 or newer. The package is ESM only. `PostgresStore` and `PostgresMemory` take a `pg` pool; install `pg` in your project.

The native addon comes as a platform package that npm installs with it: Linux x64 and arm64 (glibc 2.17 or newer) and macOS arm64. Other platforms are not supported.

The SDK follows [Semantic Versioning](https://semver.org/). A later 1.x release resumes the unfinished runs of an earlier 1.x release while your code's inputs stay the same. [Versioning](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/versioning.md) says what each kind of release can change.

## Quickstart

```ts
import { Agent, tool } from "hawser-agents";

const searchDatabase = tool({
  name: "search_database",
  description: "Search internal database",
  parameters: {
    type: "object",
    properties: { query: { type: "string" } },
    required: ["query"],
    additionalProperties: false,
  },
  execute: async ({ query }) => [`${String(query)}: Ada Lovelace`, `${String(query)}: Grace Hopper`],
});

const agent = new Agent({
  name: "Research Agent",
  model: "gpt-5.5",
  instructions: "Research the requested topic.",
  tools: [searchDatabase],
});

const result = await agent.run("Find information about our customers");
console.log(result.output);
```

```
export OPENAI_API_KEY=...
node quickstart.ts
```

`agent.run` resolves to a `RunResult`.

## Resume a run

Without a `store`, a run lives in memory and is gone when the process exits. With a `SqliteStore` or a `PostgresStore`, a run that stops for an approval, a provider failure or a crash waits in the store until you continue it.

```ts
import { Agent, SqliteStore, tool } from "hawser-agents";

const refund = tool({
  name: "refund",
  description: "Refund an order",
  parameters: {
    type: "object",
    properties: { orderId: { type: "string" } },
    required: ["orderId"],
    additionalProperties: false,
  },
  requiresApproval: true,
  execute: async ({ orderId }) => `refunded ${String(orderId)}`,
});

const agent = new Agent({
  name: "Support Agent",
  model: "gpt-5.5",
  instructions: "Refund the order the user names.",
  tools: [refund],
  store: new SqliteStore("runs.db"),
});

async function start(): Promise<void> {
  const result = await agent.run("Refund order 1234", { runId: "refund-1234" });
  console.log(result.status, result.pendingApprovals);
}

async function approve(): Promise<void> {
  const run = await agent.get("refund-1234");
  const result = await agent.approve(run.runId, run.pendingApprovals[0].callId, { actor: "ops-7" });
  console.log(result.status, result.output);
}
```

`start` prints `suspended`: the model asked for `refund`, and the run waits in `runs.db` before the tool is called. `approve` can run in another process or after a restart, as long as it builds the same agent on the same store; it calls `refund` and the run continues to the model's answer. `deny` sends the model a reason instead. When a process dies in the middle of a run, `resume("refund-1234")` continues it from the last step in the store.

[Stores, resume and approvals](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/stores.md) covers Postgres, store failures and closing runs that nobody continues.

## Documentation

The guides cover both SDKs, with Python and TypeScript examples side by side:

- [Agents, tools and permissions](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/agents.md)
- [Providers and models](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/providers.md)
- [Stores, resume and approvals](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/stores.md)
- [Streaming and cancellation](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/streaming.md)
- [Tenancy and MCP servers](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/mcp.md)
- [Composing agents and workflows](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/composition.md)
- [Long-term memory](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/memory.md)
- [Agent files](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/agent-files.md)
- [Journal contents and redaction](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/journal.md)
- [Tracing and logs](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/observability.md)
- [Errors](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/errors.md)
- [Versioning](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/versioning.md)

## Differences from the Python SDK

- Names are `camelCase` here and `snake_case` there. `SqliteStore` is `SQLiteStore` there, `closeRun` is `close_run` and `close()` is `aclose()`.
- Tools take a JSON schema; Python builds it from type hints. Tools are async functions that receive `ctx.signal`, so there is no thread pool and no `syncToolThreads`.
- Cancel with an `AbortSignal`, which rejects with `RunCancelled`, or by leaving a `for await` loop over `stream`. Python cancels the awaiting task.
- `connectTimeoutS` is `connect_timeout_s` there, and `Providers.close()` is `Providers.aclose()`. Here a connect timeout is one budget for DNS, TCP, a proxy tunnel and TLS; Python gives TCP and TLS each `connect_timeout_s`. TypeScript reads only `HTTPS_PROXY` and `NO_PROXY`; Python also reads `ALL_PROXY` and the operating system's proxy settings.
- `McpHttp` and `McpStdio` are functions here and classes there.
- Logs go to `diagnostics_channel` here and through `logging` there. When a run stops with `handoff_limit` or `step_failed`, both SDKs emit `run_stopped` as well as that event.
- Steps, `Memory` and `PostgresMemory` take option objects here and positional and keyword arguments there: `new Memory({ name, adapter, embed })` is `Memory("notes", adapter, embed=embed)`, and `whenCase` is `case`, which is reserved in JavaScript.
- Memory calls outside their limits reject with `RangeError` here and raise `ValueError` there. `PostgresMemory` takes a `pg` pool here and an `asyncpg.Pool` there.
- The migrate command is `npx hawser-agents-migrate` here and `hawser-agents-migrate` there.

## Development

See [CONTRIBUTING.md](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/CONTRIBUTING.md) for building from the repository and running the tests.
