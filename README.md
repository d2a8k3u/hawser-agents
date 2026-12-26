# hawser-agents

[![PyPI](https://img.shields.io/pypi/v/hawser-agents)](https://pypi.org/project/hawser-agents/)
[![npm](https://img.shields.io/npm/v/hawser-agents)](https://www.npmjs.com/package/hawser-agents)
[![CI](https://github.com/d2a8k3u/hawser-agents/actions/workflows/ci.yml/badge.svg)](https://github.com/d2a8k3u/hawser-agents/actions/workflows/ci.yml)
[![License](https://img.shields.io/github/license/d2a8k3u/hawser-agents)](LICENSE)

Run agents against OpenAI, Anthropic, Gemini or a local model and resume them after a crash, a restart or an approval. Every step of a run is written to a store before its effects start, so a run always continues from where it stopped.

There is a Python and a TypeScript SDK with the same API, both built on one Rust core.

## Install

```
pip install hawser-agents
npm install hawser-agents
```

| | Python | TypeScript |
| --- | --- | --- |
| Runtime | Python 3.11 or newer, `asyncio` | Node.js 24.20 or newer, ESM only |
| Prebuilt for | Linux x64 and arm64 (glibc 2.28 or newer), macOS arm64 | Linux x64 and arm64 (glibc 2.17 or newer), macOS arm64 |
| Postgres store | `pip install "hawser-agents[postgres]"` | `npm install pg` |
| Journal encryption | `pip install "hawser-agents[encryption]"` | nothing to install |

On other platforms, pip builds the Python package from source, which needs a Rust toolchain.

Both SDKs follow [Semantic Versioning](https://semver.org/). A later 1.x release resumes the unfinished runs of an earlier 1.x release while your code's inputs stay the same. [Versioning](docs/versioning.md) says what each kind of release can change.

## Quickstart

Set a provider key, then run one of the scripts.

```python
import asyncio

from hawser_agents import Agent, tool


@tool
def search_database(query: str) -> list[str]:
    """Search internal database."""
    return [f"{query}: Ada Lovelace", f"{query}: Grace Hopper"]


agent = Agent(
    name="Research Agent",
    model="gpt-5.5",
    instructions="Research the requested topic.",
    tools=[search_database],
)


async def main() -> None:
    result = await agent.run("Find information about our customers")
    print(result.output)


asyncio.run(main())
```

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
python quickstart.py
node quickstart.ts
```

## Resume a run

Without a `store`, a run lives in memory and is gone when the process exits. With a `SQLiteStore` (`SqliteStore` in TypeScript) or a `PostgresStore`, a run that stops for an approval, a provider failure or a crash waits in the store until you continue it.

```python
from hawser_agents import Agent, SQLiteStore, tool


@tool(requires_approval=True)
def refund(order_id: str) -> str:
    """Refund an order."""
    return f"refunded {order_id}"


agent = Agent(
    name="Support Agent",
    model="gpt-5.5",
    instructions="Refund the order the user names.",
    tools=[refund],
    store=SQLiteStore("runs.db"),
)


async def start() -> None:
    result = await agent.run("Refund order 1234", run_id="refund-1234")
    print(result.status, result.pending_approvals)


async def approve() -> None:
    run = await agent.get("refund-1234")
    call_id = run.pending_approvals[0].call_id
    result = await agent.approve(run.run_id, call_id, actor="ops-7")
    print(result.status, result.output)
```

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

[Stores, resume and approvals](docs/stores.md) covers Postgres, store failures and closing runs that nobody continues.

[Hawser Support Desk](https://github.com/d2a8k3u/hawser-support-desk) is a complete example in both languages: a support agent whose refunds a person approves, with a scenario that kills the process in the middle of a refund and resumes the run.

## Documentation

- [Agents, tools and permissions](docs/agents.md): options, run methods, results and outcomes, tools, approvals, permissions.
- [Providers and models](docs/providers.md): model names, local model servers, keys, timeouts, retries, throughput.
- [Stores, resume and approvals](docs/stores.md): SQLite and Postgres, failures, resume, abandoned runs, schema migration.
- [Streaming and cancellation](docs/streaming.md)
- [Tenancy and MCP servers](docs/mcp.md)
- [Composing agents and workflows](docs/composition.md): agents as tools, handoffs, workflows.
- [Long-term memory](docs/memory.md): memory tools, pgvector, erasing a user's memory.
- [Agent files](docs/agent-files.md): agents and workflows in JSON or YAML.
- [Journal contents and redaction](docs/journal.md): what is stored, secrets, redaction.
- [Tracing and logs](docs/observability.md)
- [Errors](docs/errors.md)
- [Versioning](docs/versioning.md): what a patch, minor and major release can change.

The [Python](sdk/python/README.md) and [TypeScript](sdk/typescript/README.md) READMEs list what differs between the two SDKs.

## Repository

| Path | Contents |
| --- | --- |
| `crates/hawser-agents-core` | The Rust core: run state machine, journal, provider codecs, workflows. |
| `crates/hawser-agents-py`, `crates/hawser-agents-node` | The native bindings for each SDK. |
| `sdk/python`, `sdk/typescript` | The SDKs. |
| `conformance` | Scenarios with golden journals that both SDKs must reproduce. |
| `schemas` | JSON schemas of the agent file formats. |
| `examples` | The quickstart scripts. |

[CONTRIBUTING.md](CONTRIBUTING.md) explains how to build and test. To report a vulnerability, see [SECURITY.md](SECURITY.md). Changes per release are in [CHANGELOG.md](CHANGELOG.md).

## License

Apache-2.0. See [LICENSE](LICENSE) and [THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES) for the Rust crates compiled into the packages.
