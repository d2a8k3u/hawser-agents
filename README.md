# hawser-agents

Run agents against OpenAI, Anthropic, Gemini or a local model and resume them after a crash, a restart or an approval. Every step of a run is written to a store before its effects start, so a run always continues from where it stopped.

There is a Python and a TypeScript SDK with the same API, both built on one Rust core. Version 0.1.0 is a beta.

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

On other platforms, pip builds the Python package from source, which needs a Rust toolchain.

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

Without a `store`, a run lives in memory and is gone when the process exits. Pass a `SQLiteStore` (`SqliteStore` in TypeScript) or a `PostgresStore` for runs you want to resume.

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
