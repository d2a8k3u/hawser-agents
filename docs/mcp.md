# Tenancy and MCP servers

## Tenancy

A tenant is a namespace for runs inside one store. Pass `tenant` on every call. It defaults to `"default"`, except when an agent has `memory` (see [Memory](memory.md)), and must be 1 to 128 characters of `A-Z a-z 0-9 . _ -`, else the call raises `InvalidTenant` before it touches the store. A run of another tenant is reported as `RunNotFound`, the same as a run that does not exist. Run ids only have to be unique within a tenant.

The SDK does not authenticate anyone. Derive `tenant` from your own authentication, never from client input you have not checked.

```python
from hawser_agents import Agent, SQLiteStore

store = SQLiteStore("agent.db", tenant_run_cap=5)
agent = Agent("Support Agent", "gpt-5.5", store=store)
result = await agent.run("Where is my order?", tenant="acme")
result = await agent.resume(result.run_id, tenant="acme")
```

```ts
import { Agent, SqliteStore } from "hawser-agents";

const store = new SqliteStore("agent.db", { tenantRunCap: 5 });
const agent = new Agent({ name: "Support Agent", model: "gpt-5.5", store });
const result = await agent.run("Where is my order?", { tenant: "acme" });
await agent.resume(result.runId, { tenant: "acme" });
```

`tenant_run_cap` (`tenantRunCap`, an integer of at least 1) limits how many unfinished runs one tenant can hold. `run`, `stream` and `stream_events` (`streamEvents`) raise `TenantRunCap` when the tenant is at the cap, before anything is written. A run frees its slot when it completes or stops, including by `close_run`; a run created already finished never takes one. The cap lives in the store, so every process that uses the same SQLite file or Postgres database shares it, while an `InMemoryStore` counts within its own process. Without a cap there is no limit.

MCP servers belong to the `Agent`, not to a tenant. One stdio process, HTTP endpoint, bearer token and tool listing serves every tenant of that agent, and the tenant is never sent to a server, so a server that keeps state between calls shares it across tenants. Create one `Agent`, with its own server objects, per tenant when a server is stateful or must not mix tenants.

Calls to one server are queued per tenant and served round-robin, so a tenant with many waiting calls does not starve the others. The wait counts against the call's timeout.

## MCP tools

Pass servers with `mcp`:

| Python | TypeScript |
| --- | --- |
| `McpHttp(name, url, *, bearer_env, tools, connect_timeout_s=10, call_timeout_s=60, max_in_flight=16)` | `McpHttp({ name, url, bearerEnv, tools, connectTimeoutS, callTimeoutS, maxInFlight })` |
| `McpStdio(name, command, args=(), *, env, tools, call_timeout_s=60, max_in_flight=16)` | `McpStdio({ name, command, args, env, tools, callTimeoutS, maxInFlight })` |

In TypeScript, `McpHttp` and `McpStdio` are functions; an object literal is rejected. `McpServer` is the type of either. A server name is 1 to 32 characters of `A-Za-z0-9-`.

```python
from hawser_agents import Agent, McpHttp, McpStdio, McpToolSettings, Permissions, Rule

docs = McpHttp("docs", "https://docs.example.com/mcp", bearer_env="DOCS_MCP_TOKEN")
files = McpStdio(
    "files",
    "mcp-files",
    ["--root", "/srv/data"],
    tools={"delete_file": McpToolSettings(requires_approval=True)},
)

agent = Agent(
    "Helper",
    "claude-sonnet-5",
    mcp=[docs, files],
    permissions=Permissions(
        allow=[Rule("docs/*"), Rule("files__read_file"), Rule("files__delete_file")]
    ),
)
```

```ts
import { Agent, McpHttp, McpStdio } from "hawser-agents";

const docs = McpHttp({ name: "docs", url: "https://docs.example.com/mcp", bearerEnv: "DOCS_MCP_TOKEN" });
const files = McpStdio({
  name: "files",
  command: "mcp-files",
  args: ["--root", "/srv/data"],
  tools: { delete_file: { requiresApproval: true } },
});

const agent = new Agent({
  name: "Helper",
  model: "claude-sonnet-5",
  mcp: [docs, files],
  permissions: { allow: [{ tool: "docs/*" }, { tool: "files__read_file" }, { tool: "files__delete_file" }] },
});
```

Each run lists the tools of the servers it uses and offers them to the model as `{server}__{tool}`, with characters outside `A-Za-z0-9_-` replaced by `_`. The name may be at most 64 characters, else the start fails with `StartError`.

MCP tools are never granted by default: without an allow rule (see [Permissions](agents.md#permissions)) the model is not offered them and a call is refused. A server's own hints, such as a read-only annotation, never grant anything.

`tools` settings are keyed by the tool's name on the server: `requires_approval` suspends the run before the call, `redact` marks fields of the result (see [Journal](journal.md#redact-tool-output)), `idempotent` allows more [retries](#retries), and `at_most_once` (`atMostOnce`) keeps a call from [running again after a crash](agents.md#run-a-tool-at-most-once). `idempotent` and `at_most_once` exclude each other. An `at_most_once` call that never reached the server is still sent again within the run. A key that names no tool the server lists fails the start with `StartError`, so a typo never turns approval or redaction off.

### Tool listing

The listing is read before the run is stored. It covers up to 10 pages and 500 tools, each page within 10 s, and is cached per server for the time the server states. A tool whose definition is unusable (a name that is not a string of at most 128 characters, an input schema that is not accepted or larger than 65,536 bytes, a description above 16 KiB, an invalid `x-mcp-header`) is left out and logged as `mcp_tool_dropped`; the other tools stay available.

A server that cannot be reached raises `McpServerUnavailable`, and a server that speaks none of the supported [protocol versions](#protocol-versions) raises `McpLegacyServer`. Both are `StartError`s, and nothing is stored.

### Tool calls

A call has `call_timeout_s` (`callTimeoutS`, default 60) from the moment it is queued, and at most `max_in_flight` (`maxInFlight`, default 16) calls run at once per server.

The result is the server's `structuredContent` when present, else its text blocks joined by newlines; other block types become `[unsupported content: TYPE]`. A failure, a timeout, an `isError` result and a malformed or oversized result go back to the model as a tool error. Over HTTP, a response body over 2 MiB or a single server-sent event over 1 MiB counts as oversized.

A tool the server no longer lists when you resume a run returns the error `tool_unavailable`. A run whose journal names an MCP server the agent does not have raises `AgentMismatch`.

### Retries

A request that never reached the server is sent again, for every tool and for the tool listing. That covers a failed DNS lookup, connection, TLS handshake or proxy, a connect timeout, and a stdio process that did not start or had already exited.

When the server may have received the request (the connection or stream broke, the stdio process exited, or the server answered with a non-2xx status and no JSON-RPC reply), a call is sent again only for a tool set to `McpToolSettings(idempotent=True)` (`{ idempotent: true }`). The listing is retried in this case too, and also after a page that takes longer than 10 s or is answered with a JSON-RPC error.

A call or a listing gets at most 3 attempts, after waits of 0.5 s and 1 s. A call's attempts all fit inside `call_timeout_s`, and a retry whose wait is longer than the time left is skipped. Each retry is logged as `mcp_retried`.

A call is not retried after a JSON-RPC error, an `isError` result, an invalid or oversized result, or its own timeout. The exception is error `-32020` (header mismatch) on the first attempt: any tool's call is sent once more if the headers rebuilt from a fresh listing differ. The SDK ignores the server's `idempotentHint` and `Retry-After`.

Set `idempotent` only on a tool that is safe to run twice. On a tool with side effects, a retry can repeat them.

A run keeps the `at_most_once` (`atMostOnce`) setting it started with. When the tool is later changed to `idempotent`, the calls of that run are still not sent again once the server may have received them.

### Protocol versions

The SDK speaks MCP 2026-07-28 and 2025-11-25, over stdio and streamable HTTP, and picks the version for each server. A server that speaks neither, such as one that offers only the older HTTP+SSE transport, raises `McpLegacyServer`. A stdio server that does not answer `server/discover` within 10 s is treated as 2025-11-25.

With a 2025-11-25 server:

- The SDK offers no sampling, elicitation or roots. It answers `ping` and refuses every other request from the server with error `-32601`. Over HTTP, a reply stream with more than 16 server requests fails.
- The SDK does not resume a reply stream and opens no standalone `GET` stream. A server that closes a stream before it sends the reply counts as unavailable.
- Over HTTP, an agent keeps one session per bearer token (one in all without `bearer_env`) and at most two per server. Every run and tenant of that agent with the same token shares the session, so state the server keeps in it crosses tenants (see [Tenancy](#tenancy)). When a third token needs a session, for example after you rotate it twice, the SDK ends the least recently used session with a `DELETE` once that session's requests have finished. When the server drops a session that has already answered a request (HTTP 404), the SDK opens a new one and sends the request again. `aclose()` (`close()` in TypeScript) ends the sessions the agent holds with a `DELETE`.

### HTTP servers

`McpHttp` accepts `https`, or `http` on loopback only, and does not follow redirects. `bearer_env` (`bearerEnv`) names an environment variable that holds the bearer token. The SDK reads it when a run starts, never journals it and redacts it; when the variable is unset the run fails to start with `StartError` naming it.

`connect_timeout_s` (`connectTimeoutS`, default 10) limits opening the connection to the server. In TypeScript it is one budget for the DNS lookup, the TCP connection, a proxy tunnel and the TLS handshake. In Python it applies to the TCP connection and to the TLS handshake separately, so opening a connection can take up to twice that.

TypeScript sends `https` calls through the proxy named by `HTTPS_PROXY` or `https_proxy`, unless the host matches `NO_PROXY` or `no_proxy`, and reads no other proxy variable. As in Python, a set lowercase variable wins over its uppercase twin, and an empty one means none. Both SDKs accept only `http://` and `https://` proxies; any other scheme, such as `socks5://`, fails the run's start with `StartError` instead of connecting direct. `NO_PROXY` matches exact hosts, IP addresses and ranges, not CIDR blocks, so list loopback as `localhost,127.0.0.1,::1`. Python also reads `ALL_PROXY` and the operating system's proxy settings. Neither SDK sends a plain `http` call through a proxy, so the bearer token is never sent to a proxy in clear text.

### Stdio servers

`McpStdio` starts `command` on the machine that runs your code, so it executes code: build it from configuration you control, never from model output, user input or an agent file. The process starts on first use, receives only `PATH`, `HOME` and `LANG` from your environment plus `env`, and is restarted with a growing delay when it exits. `aclose()` (`close()` in TypeScript) stops it.
