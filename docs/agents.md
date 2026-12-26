# Agents, tools and permissions

An agent pairs a model and instructions with tools. One `Agent` serves many concurrent runs, and each run is written to a store step by step, so you can resume, approve or read it later.

Names are `snake_case` in Python and `camelCase` in TypeScript. Where they differ, tables show the Python name first.

## Define an agent

```python
from hawser_agents import Agent, Budgets, SQLiteStore, tool


@tool
def lookup_order(order_id: str) -> str:
    """Look up an order."""
    return f"order {order_id} has shipped"


agent = Agent(
    "Support Agent",
    "gpt-5.5",
    instructions="Answer questions about orders. State only what the tools returned.",
    tools=[lookup_order],
    fallback=["claude-sonnet-4-5"],
    store=SQLiteStore("runs.db"),
    budgets=Budgets(steps=10),
)
```

```ts
import { Agent, SqliteStore, tool } from "hawser-agents";

const lookupOrder = tool({
  name: "lookup_order",
  description: "Look up an order",
  execute: async () => ({}),
});

const agent = new Agent({
  name: "Support Agent",
  model: "gpt-5.5",
  instructions: "Answer questions about orders. State only what the tools returned.",
  tools: [lookupOrder],
  fallback: ["claude-sonnet-4-5"],
  store: new SqliteStore("runs.db"),
  budgets: { steps: 10 },
});
```

Python takes `name`, `model`, `instructions` and `tools` by position and everything else by keyword. TypeScript takes one options object in which only `name` and `model` are required.

| Option | Default | Described in |
| --- | --- | --- |
| `instructions` | empty | |
| `tools` | none | [Tools](#tools), [Composition](composition.md) |
| `fallback` | none | [Providers](providers.md) |
| `store` | in memory, gone when the process exits | [Stores](stores.md) |
| `providers` | a `Providers` built from environment variables | [Providers](providers.md) |
| `budgets` | 25 steps, 50 model calls, 20 calls per tool, no token limit | [Run outcomes](#run-outcomes) |
| `retry` | 3 retries, 500 ms base, 30,000 ms cap | [Providers](providers.md) |
| `models` | none | [Providers](providers.md) |
| `trim_margin_pct` (`trimMarginPct`) | 15 | [History trimming](#history-trimming) |
| `tool_timeout_s` (`toolTimeoutS`) | 60 | [Tool timeouts](#tool-timeouts) |
| `sync_tool_threads` (Python only) | 32 | [Tool timeouts](#tool-timeouts) |
| `tracer`, `capture_content` (`captureContent`) | no tracer, `False` | [Observability](observability.md) |
| `permissions` | every code tool, no MCP tool | [Permissions](#permissions) |
| `secrets` | none | [Journal](journal.md) |
| `approval_authorizer` (`approvalAuthorizer`) | none, anyone who can reach the store can approve | [Who may approve](stores.md#who-may-approve) |
| `mcp` | none | [MCP](mcp.md) |
| `handoffs`, `max_children` (`maxChildren`), `max_hops` (`maxHops`) | none, no limit, 8 hops | [Composition](composition.md) |
| `memory` | none | [Memory](memory.md) |

Budgets are `Budgets(steps, model_calls, tool_calls_per_tool, tokens)` in Python and `{ steps, modelCalls, toolCallsPerTool, tokens }` in TypeScript; retry is `Retry(max_retries, base_ms, cap_ms)` and `{ maxRetries, baseMs, capMs }`.

## Run an agent

Every method is a coroutine in Python and returns a promise in TypeScript.

| Python | TypeScript | What it does |
| --- | --- | --- |
| `run(input, *, run_id, tenant, memory_namespace)` | `run(input, { runId, tenant, memoryNamespace, signal })` | Starts a run. |
| `stream(input, ...)` | `stream(input, { ... })` | Starts a run and yields its text as it arrives. See [Streaming](streaming.md). |
| `stream_events(input, ..., children)` | `streamEvents(input, { ..., children })` | Like `stream`, plus tool calls and, with `children`, the events of child agents. See [Streaming](streaming.md#stream-tool-calls-and-child-agents). |
| `resume(run_id, *, tenant)` | `resume(runId, { tenant, signal })` | Continues a run from its journal. |
| `approve(run_id, call_id, *, tenant, actor)` | `approve(runId, callId, { tenant, actor, signal })` | Approves a pending tool call. |
| `deny(run_id, call_id, reason, *, tenant, actor)` | `deny(runId, callId, { reason, tenant, actor, signal })` | Denies a pending tool call; the model gets `reason`. |
| `get(run_id, *, tenant)` | `get(runId, { tenant })` | Reads a run's current result without writing or calling anything. |
| `close_run(run_id, *, tenant, actor)` | `closeRun(runId, { tenant, actor, signal })` | Stops an unfinished run. See [Abandoned runs](stores.md#abandoned-runs). |
| `tree_run_ids(run_id, *, tenant)` | `treeRunIds(runId, { tenant })` | Returns the run id and every run it started below it, the root first. See [Memory](memory.md#erase-a-users-memory). |
| `list_runs(*, tenant, state, root_only, after, limit)` | `listRuns({ tenant, state, rootOnly, after, limit })` | Lists a tenant's runs, a page at a time. See [List, delete and purge runs](stores.md#list-delete-and-purge-runs). |
| `delete_tree(run_id, *, tenant)` | `deleteTree(runId, { tenant })` | Deletes a closed root run and every run below it. See [List, delete and purge runs](stores.md#list-delete-and-purge-runs). |
| `purge_runs(closed_before, *, tenant, batch_size)` | `purgeRuns(closedBefore, { tenant, batchSize, signal })` | Deletes the run trees of a tenant that were closed before a time. See [List, delete and purge runs](stores.md#list-delete-and-purge-runs). |
| `aclose()` | `close()` | Stops the MCP server processes the agent started and closes the `Providers` the SDK created for it. Call it when you are done with an agent that uses `McpStdio` or that you built without passing `providers`. |

`run_id` defaults to a random hex string. It must not start with `c-`, which is reserved for the runs of child agents, and starting a run id that exists raises `RunConflict`.

`tenant` defaults to `"default"`, except when the agent or one of its child agents has `memory`: then you must pass it. It must be 1 to 128 characters of `A-Z a-z 0-9 . _ -`, else the call raises `InvalidTenant` before it touches the store. See [Tenancy](mcp.md#tenancy).

`actor` (1 to 256 characters, no control characters) is written to the journal and never logged. An invalid one is rejected before anything is written. The SDK does not check who the actor is: see [Who may approve](stores.md#who-may-approve).

In TypeScript, `signal` takes an `AbortSignal` that cancels the call. Python cancels with asyncio. See [Streaming and cancellation](streaming.md).

In TypeScript, each options object has an exported type, such as `AgentOptions`, `RunOptions`, `TenantOptions`, `DecisionOptions`, `DenyOptions`, `CancelOptions`, `ListRunsOptions` and `PurgeOptions`. `streamEvents` takes `RunOptions` plus `children`.

### Many runs in one Python process

With about 1000 concurrent runs in one process and a young-generation threshold of 50,000, CPython's young-generation collections paused the event loop for 21 to 50 ms, 8 times in about 14 seconds (SDK benchmark, CPython 3.11). Every run waits out each pause. If your process handles bursts of many concurrent runs, freeze the objects it holds once it has started and set these thresholds:

```python
import gc

gc.collect()
gc.freeze()
gc.set_threshold(5000, 1000, 1000)
```

In the same benchmark the pauses then stayed at about 6 ms at most. Keep the default thresholds for other workloads. With these thresholds the older generations are collected rarely, so cyclic garbage stays in memory longer: check the process's memory after you set them.

## Run results

Every run method returns a `RunResult`.

| Field | Meaning |
| --- | --- |
| `run_id` (`runId`) | The id to pass to `resume`, `approve`, `deny`, `get` and `close_run`. |
| `status` | `"completed"`, `"suspended"` or `"stopped"`. `get` also returns `"running"` for a run whose work is in flight or was interrupted. |
| `journal_version` (`journalVersion`) | `1` for a single agent, `2` for a run that uses child agents, handoffs, a workflow, memory, `max_children` or `max_hops`. |
| `output` | The final text when `status` is `"completed"`, otherwise usually empty. For a workflow it is the JSON text of the workflow's output value. |
| `reason` | Why the run is suspended or stopped. |
| `usage` | A `Usage` with the input and output tokens summed over the run. |
| `pending_approvals` (`pendingApprovals`) | One `PendingApproval` (call id, tool, arguments) per tool call of this run waiting for a decision. |
| `children` | One `ChildRun` (run id, effect, agent, mode, status, approvals) per direct child. `mode` is `"tool"`, `"handoff"` or `"step"`; `approvals` lists a `ChildApproval` (run id, call id) for each call waiting in that child. |
| `handed_off_to` (`handedOffTo`) | The run ids of the agents the conversation was handed to, in order. |
| `failure` | A `ProviderFailure` with `status`, `code` and `text` when a model failure suspended the run (`models_exhausted`, `provider_rejected`, `provider_response_invalid` or `refused`), otherwise `None` (`undefined`). Each field is `None` when the provider gave none. |

`failure.text` is the provider's error message with registered secrets redacted, limited to printable ASCII (other characters are replaced) and to 512 bytes. Only the result returned by the call that hit the failure carries it. `get` and later reads return `status` and `code` without `text`. The text is chosen by the provider and can echo values from your request, including end-user input. Escape it for the place you write it to, and never render it as HTML or markdown or put it into a prompt.

## Run outcomes

| status | reason | What to do |
| --- | --- | --- |
| `completed` | none | Read `output`. |
| `suspended` | none, pending approvals not empty | Call `approve` or `deny` for each call id. |
| `suspended` | `models_exhausted` | Every model in the chain failed after its retries. `failure` describes the last failure. Fix the cause, then `resume`, which starts again from the first model. |
| `suspended` | `provider_rejected` | The provider answered with a non-retryable error or a redirect. `failure` holds its status, code and text. Fix the request or the key, then `resume`. |
| `suspended` | `provider_response_invalid` | The reply could not be parsed, was too large (16 MiB, or 1 MiB for one streamed event), or had a tool call with an empty or repeated call id. Not retried, not sent to a fallback. |
| `suspended` | `refused` | The last model in the chain refused. A refusal moves to the next fallback first. |
| `stopped` | `budget_steps`, `budget_model_calls`, `budget_tokens`, `budget_tool_calls` | A budget was reached. Start a new run with larger budgets. |
| `stopped` | `context_too_large` | The input does not fit the model's window after trimming. |
| `stopped` | `output_truncated` | The model hit its output token limit. Raise `max_output_tokens` for the model and start a new run. |
| `stopped` | `redaction_failed` | A tool output could not be redacted as marked. See [Journal](journal.md). |
| `stopped` | `closed` | `close_run` ended the run. |
| `stopped` | `handoff_limit` | The conversation was handed over as often as `max_hops` allows (8 by default) and the agent tried again. See [Composition](composition.md#handoffs). |
| `stopped` | `step_failed` | A workflow step failed with `on_failure` set to `"fail_fast"`. See [Workflows](composition.md#workflows). |

A stopped run is final.

### History trimming

When the history grows past the model's context window, the SDK removes the model's earlier reasoning (thinking and encrypted reasoning), then drops the oldest messages if the request still does not fit, and emits `history_trimmed`. Its `dropped` count is 0 when removing the reasoning was enough. Instructions and tool definitions are never dropped. The window available for input is the context window minus the output tokens, reduced by `trim_margin_pct` percent.

Claude models share the output token limit between thinking and the reply, and OpenAI models on the [Responses API](providers.md#choose-a-model) between reasoning and the reply, so long reasoning can stop a run with `output_truncated`.

## Tools

In Python, decorate a function with `@tool`. The JSON schema comes from the type hints and the description from the first paragraph of the docstring.

```python
from typing import Literal

from hawser_agents import ToolContext, tool


async def send_refund(order_id: str, *, idempotency_key: str) -> dict[str, str]:
    return {"order_id": order_id, "idempotency_key": idempotency_key}


@tool(requires_approval=True)
async def refund(
    order_id: str, reason: Literal["damaged", "late"], ctx: ToolContext
) -> dict[str, str]:
    """Refund an order."""
    return await send_refund(order_id, idempotency_key=ctx.idempotency_key)
```

Supported hints are `str`, `int`, `float`, `bool`, `None`, `list[T]`, `dict[str, T]`, `T | None` and `Literal[...]` of strings, integers, booleans and `None`. Every parameter needs a hint, and any other annotation raises `TypeError` when the decorator runs. A parameter annotated `ToolContext` is filled in by the SDK and is not part of the schema. The tool name is the function name unless you pass `name` to `@tool`.

To write the description the model sees yourself, pass `description` to `@tool`. It is used as written instead of the docstring, and an empty string is allowed. A `description` that is not a `str` raises `TypeError` when the decorator runs.

```python
from hawser_agents import tool


@tool(description="Look up an order by its id.")
def lookup_order(order_id: str) -> dict[str, str]:
    return {"order_id": order_id, "status": "shipped"}
```

In TypeScript, call `tool` with a name, a description, an optional JSON schema and `execute`.

```ts
import { tool } from "hawser-agents";

const refund = tool({
  name: "refund",
  description: "Refund an order",
  parameters: {
    type: "object",
    properties: { orderId: { type: "string" }, reason: { enum: ["damaged", "late"] } },
    required: ["orderId", "reason"],
    additionalProperties: false,
  },
  requiresApproval: true,
  execute: async ({ orderId }, ctx) => {
    const response = await fetch("https://payments.example.com/refunds", {
      method: "POST",
      headers: { "Idempotency-Key": ctx.idempotencyKey },
      body: JSON.stringify({ orderId }),
      signal: ctx.signal,
    });
    return response.json();
  },
});
```

`execute` receives the arguments and a `ToolContext` with `runId`, `idempotencyKey` and `signal`. When `parameters` is an object literal written in the `tool` call, as above, TypeScript infers the argument types from it: `orderId` is a `string` and `reason` is `"damaged" | "late"`, so you annotate nothing. This needs TypeScript 5.0 or later in your project. A schema kept in a variable typed `JsonObject`, or no `parameters`, gives `execute` plain `JsonObject` arguments, and an annotation you write on `execute` yourself is not checked against the schema. Without `parameters` the tool accepts any object. Supported schema keywords are `type`, `properties`, `required`, `items`, `enum` and `additionalProperties` (a boolean or a schema); `description`, `title` and `default` are ignored, and any other keyword raises `StartError` when the run starts.

In both SDKs a tool name must match `^[a-zA-Z0-9_-]{1,64}$`, else the run fails to start with `StartError`. The SDK checks the model's arguments against the schema before it calls the tool.

### Tool errors and approvals

Arguments that do not match the schema, an exception raised by the tool, a timeout and a result that is not JSON all go back to the model as a tool error, and the run continues. The error message is sent to the provider and written to the journal, so keep secrets out of it.

A tool marked `requires_approval` (`requiresApproval`) suspends the run before it is called, until you call `approve` or `deny`. A denied call goes back to the model with the reason you pass.

### Tools run at least once

A run that crashes between starting a tool and journaling its result runs that tool again on `resume`, unless the tool is marked to [run at most once](#run-a-tool-at-most-once). Make tools idempotent and pass the idempotency key from `ToolContext` to the system they change. The key is stable for a given call: `{tenant}/{run_id}/{seq}`, so two tenants that use the same run id never share a key.

Resuming a run that is still alive in another process can also run a tool twice. The newer `resume` takes ownership and the older process stops with `RunConflict` at its next journal write, but a tool call it already started still finishes.

### Run a tool at most once

Mark a tool whose effect must not happen twice and that has no idempotency key to pass on. Use `at_most_once` on `@tool`, `atMostOnce` on `tool`, or the same setting on an [MCP tool](mcp.md#mcp-tools).

```python
from hawser_agents import tool


@tool(at_most_once=True)
def send_payout(account_id: str, cents: int) -> str:
    """Pay out to an account."""
    return f"paid {cents} cents to {account_id}"
```

```ts
import { tool } from "hawser-agents";

const sendPayout = tool({
  name: "send_payout",
  description: "Pay out to an account",
  atMostOnce: true,
  execute: async () => "paid",
});
```

After a crash between the start of a call and its journaled result, the tool is not run again. The model gets an error that the call was interrupted and may or may not have taken effect, and the SDK logs `tool_interrupted` at WARNING. A workflow tool step fails, and `on_failure` decides what happens next.

- The effect can be lost, also when the process stopped just before the tool began. Check the target system before you repeat the action yourself.
- The limit is per call. The model can ask for the same action again in a new call, so add `requires_approval` (`requiresApproval`) if a person should look first.
- The setting is read from the journal, so it applies to runs started with it.
- Agents used as tools, handoffs and memory tools cannot be marked.

### Tool timeouts

`tool_timeout_s` (`toolTimeoutS`, default 60) is the time a tool call may take. When it passes, the model gets a tool error.

In Python, `async def` tools run on the event loop and are cancelled at the timeout. One that is still running a second after the cancel is logged as `tool_task_running`. Plain `def` tools run on a thread pool that belongs to the `Agent`, sized by `sync_tool_threads` (default 32) and separate from the default executor, so a stuck tool cannot block DNS lookups or other agents. The timeout counts from the moment the call is submitted, so waiting for a free thread counts against it. A timed-out thread cannot be killed: it keeps its slot until the function returns, and the SDK logs `tool_thread_running`. Size the pool for the sync tool calls you expect at once, and give blocking calls their own timeouts.

In TypeScript, tools are async functions on the event loop. At the timeout `ctx.signal` aborts with a `TimeoutError`; a tool that ignores the signal keeps running in the background, so pass `ctx.signal` to `fetch` and other cancellable calls. A tool that blocks the loop with synchronous work stalls every run in the process, including the timers that enforce the timeout. Move heavy synchronous work to a worker thread or another process.

## Permissions

Without `permissions`, every tool you pass to the agent is available and MCP tools are not (see [MCP tools](mcp.md#mcp-tools)). With `permissions`, the model is offered only the tools an allow rule grants, and a call to anything else is refused.

```python
from hawser_agents import Agent, Permissions, Rule, tool


@tool
def search_docs(query: str) -> list[str]:
    """Search the docs."""
    return [f"{query}: see the returns policy"]


@tool
def lookup_order(order_id: str) -> str:
    """Look up an order."""
    return f"order {order_id} has shipped"


agent = Agent(
    "Support Agent",
    "gpt-5.5",
    tools=[search_docs, lookup_order],
    permissions=Permissions(
        allow=[
            Rule("search_docs"),
            Rule(
                "lookup_order",
                args={
                    "type": "object",
                    "properties": {"order_id": {"type": "string"}},
                    "required": ["order_id"],
                },
            ),
        ],
        deny=[
            Rule(
                "lookup_order",
                args={
                    "type": "object",
                    "properties": {"order_id": {"enum": ["internal"]}},
                },
            )
        ],
    ),
)
```

```ts
import { Agent, tool } from "hawser-agents";

const searchDocs = tool({ name: "search_docs", description: "Search the docs", execute: async () => [] });
const lookupOrder = tool({ name: "lookup_order", description: "Look up an order", execute: async () => ({}) });

const agent = new Agent({
  name: "Support Agent",
  model: "gpt-5.5",
  tools: [searchDocs, lookupOrder],
  permissions: {
    allow: [
      { tool: "search_docs" },
      {
        tool: "lookup_order",
        args: { type: "object", properties: { order_id: { type: "string" } }, required: ["order_id"] },
      },
    ],
    deny: [{ tool: "lookup_order", args: { type: "object", properties: { order_id: { enum: ["internal"] } } } }],
  },
});
```

A rule names a tool, or every tool of an MCP server as `server/*`. `args` is a JSON schema: the rule matches a call only when its arguments satisfy it, and a rule without `args` matches every call to the tool. A deny rule beats an allow rule. A call that no allow rule grants is refused, and so is a call that a deny rule matches.

A refused call is not run. The model gets the tool error `Tool call not permitted`, the run continues, and the call does not count against the per-tool budget. The SDK emits `tool_denied` and records a zero-length `execute_tool` span with `error.type` set to `tool_denied` and the matching deny rule in `hawser_agents.permission.rule`. A tool that requires approval and that no rule grants is refused without asking for approval.

A deny rule that names a tool the run does not have, or a server it does not use, fails the start with `StartError`, so a renamed or removed tool cannot silently drop its deny rule. An allow rule for a missing tool grants nothing.

A run keeps the permissions it started with: `resume` uses the journaled grants, and changed permissions apply to new runs only.
