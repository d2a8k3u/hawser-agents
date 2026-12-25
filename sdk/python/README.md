# hawser-agents for Python

Run agents against OpenAI, Anthropic, Gemini or a local model and resume them after a crash, a restart or an approval. Every step of a run is written to a store before its effects start, so a run always continues from where it stopped.

The [TypeScript SDK](https://www.npmjs.com/package/hawser-agents) has the same API with camelCase names; the differences are listed below.

## Install

```
pip install hawser-agents
```

You need Python 3.11 or newer. The SDK runs on `asyncio` only. The import name is `hawser_agents`. `PostgresStore` and `PostgresMemory` need `asyncpg`, which the `postgres` extra installs: `pip install "hawser-agents[postgres]"`. Journal encryption needs `cryptography`, which the `encryption` extra installs: `pip install "hawser-agents[encryption]"`.

Wheels are built for Linux x64 and arm64 (glibc 2.28 or newer) and macOS arm64. On other platforms pip builds from source, which needs a Rust toolchain.

The SDK follows [Semantic Versioning](https://semver.org/). A later 1.x release resumes the unfinished runs of an earlier 1.x release while your code's inputs stay the same. [Versioning](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/docs/versioning.md) says what each kind of release can change.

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

`agent.run` returns a `RunResult`.

## Resume a run

Without a `store`, a run lives in memory and is gone when the process exits. With a `SQLiteStore` or a `PostgresStore`, a run that stops for an approval, a provider failure or a crash waits in the store until you continue it.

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

## Differences from the TypeScript SDK

- Names are `snake_case` here and `camelCase` there. `SQLiteStore` is `SqliteStore` there, `close_run` is `closeRun` and `aclose()` is `close()`.
- Tools are decorated functions whose schema comes from the type hints; TypeScript tools take a JSON schema. Plain `def` tools run on the agent's thread pool, sized by `sync_tool_threads`, which TypeScript does not have.
- Cancel with asyncio: cancel the task or leave the `stream()` loop. TypeScript takes an `AbortSignal` and rejects with `RunCancelled`, and its tools receive `ctx.signal`.
- `connect_timeout_s` is `connectTimeoutS` there, and `Providers.aclose()` is `Providers.close()`. A TypeScript connect timeout is one budget for DNS, TCP, a proxy tunnel and TLS; here TCP and TLS each get `connect_timeout_s`. Python also reads `ALL_PROXY` and the operating system's proxy settings; TypeScript reads only `HTTPS_PROXY` and `NO_PROXY`.
- `McpHttp` and `McpStdio` are classes here and functions there.
- Logs go through `logging` here and to `diagnostics_channel` there. When a run stops with `handoff_limit` or `step_failed`, both SDKs emit `run_stopped` as well as that event.
- Steps, `Memory` and `PostgresMemory` take positional and keyword arguments here and option objects there: `Memory("notes", adapter, embed=embed)` is `new Memory({ name, adapter, embed })`, and `case` is `whenCase`, because `case` is reserved in JavaScript.
- Memory calls outside their limits raise `ValueError` here and `RangeError` there. `PostgresMemory` takes an `asyncpg.Pool` here and a `pg` pool there.
- The migrate command is `hawser-agents-migrate` here and `npx hawser-agents-migrate` there.

## Development

See [CONTRIBUTING.md](https://github.com/d2a8k3u/hawser-agents/blob/v1.0.0/CONTRIBUTING.md) for building from the repository and running the tests.
