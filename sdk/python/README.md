# hawser-agents for Python

Run agents against OpenAI, Anthropic, Gemini or a local model and resume them after a crash, a restart or an approval. Every step of a run is written to a store before its effects start, so a run always continues from where it stopped.

The [TypeScript SDK](https://www.npmjs.com/package/hawser-agents) has the same API with camelCase names; the differences are listed below.

## Install

```
pip install hawser-agents
```

You need Python 3.11 or newer. The SDK runs on `asyncio` only. The import name is `hawser_agents`. `PostgresStore` and `PostgresMemory` need `asyncpg`, which the `postgres` extra installs: `pip install "hawser-agents[postgres]"`.

Wheels are built for Linux x64 and arm64 (glibc 2.28 or newer) and macOS arm64. On other platforms pip builds from source, which needs a Rust toolchain.

## Quickstart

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

```
export OPENAI_API_KEY=...
python quickstart.py
```

`agent.run` returns a `RunResult`. Without a `store`, a run lives in memory and is gone when the process exits; pass a `SQLiteStore` or `PostgresStore` for runs you want to resume.

## Documentation

The guides cover both SDKs, with Python and TypeScript examples side by side:

- [Agents, tools and permissions](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/agents.md)
- [Providers and models](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/providers.md)
- [Stores, resume and approvals](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/stores.md)
- [Streaming and cancellation](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/streaming.md)
- [Tenancy and MCP servers](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/mcp.md)
- [Composing agents and workflows](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/composition.md)
- [Long-term memory](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/memory.md)
- [Agent files](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/agent-files.md)
- [Journal contents and redaction](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/journal.md)
- [Tracing and logs](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/observability.md)
- [Errors](https://github.com/d2a8k3u/hawser-agents/blob/main/docs/errors.md)

## Differences from the TypeScript SDK

- Names are `snake_case` here and `camelCase` there. `SQLiteStore` is `SqliteStore` there, `close_run` is `closeRun` and `aclose()` is `close()`.
- Tools are decorated functions whose schema comes from the type hints; TypeScript tools take a JSON schema. Plain `def` tools run on the agent's thread pool, sized by `sync_tool_threads`, which TypeScript does not have.
- Cancel with asyncio: cancel the task or leave the `stream()` loop. TypeScript takes an `AbortSignal` and rejects with `RunCancelled`, and its tools receive `ctx.signal`.
- `ProviderConfig.connect_timeout_s`, `McpHttp.connect_timeout_s` and `Providers.aclose()` exist only here.
- `McpHttp` and `McpStdio` are classes here and functions there.
- Logs go through `logging` here and to `diagnostics_channel` there. When a run stops with `handoff_limit` or `step_failed`, Python logs only that event, while TypeScript also publishes `run_stopped`.
- Steps, `Memory` and `PostgresMemory` take positional and keyword arguments here and option objects there: `Memory("notes", adapter, embed=embed)` is `new Memory({ name, adapter, embed })`, and `case` is `whenCase`, because `case` is reserved in JavaScript.
- Memory calls outside their limits raise `ValueError` here and `RangeError` there. `PostgresMemory` takes an `asyncpg.Pool` here and a `pg` pool there.
- The migrate command is `hawser-agents-migrate` here and `npx hawser-agents-migrate` there.

## Development

See [CONTRIBUTING.md](https://github.com/d2a8k3u/hawser-agents/blob/main/CONTRIBUTING.md) for building from the repository and running the tests.
