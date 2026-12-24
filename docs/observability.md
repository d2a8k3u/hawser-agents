# Tracing and logs

## Spans

Spans go to OpenTelemetry. `tracer` defaults to the global tracer named `hawser_agents`. Each call to `run`, `stream`, `stream_events` (`streamEvents`), `resume`, `approve`, `deny`, `get` or `close_run` produces an `invoke_agent {name}` span, with a `chat {model}` span per model call and an `execute_tool {tool}` span per tool call.

Spans carry `gen_ai.*` attributes, token usage, `hawser_agents.tenant`, `hawser_agents.run_id` and `error.type` on failure. A tool span of an MCP tool adds `hawser_agents.mcp.server`, and a streamed model span adds `hawser_agents.stream`.

A tree of agents is one trace. A child's `invoke_agent` span is a child of the parent's `execute_tool {tool}` span for the call that started it, and a handoff target's span sits under the source's `execute_tool handoff__NAME`. A workflow run produces `invoke_workflow {name}` with `hawser_agents.workflow.name`, and each step's `execute_tool` span carries `hawser_agents.workflow.step`. A memory tool span adds `hawser_agents.memory.namespace`, and a search span adds `hawser_agents.memory.fallback`, which is true when the approximate index returned too few facts and the SDK scanned exactly. Every span of the tree carries the tenant.

## Captured content

Spans and logs carry no prompts or tool data unless you set `capture_content=True` (`captureContent: true`). Then spans carry the attributes below, with registered secrets and marked fields already redacted (see [Journal](journal.md)). Turn it on only where the trace backend may hold that data.

| Attribute | Span | Holds |
| --- | --- | --- |
| `gen_ai.system_instructions` | `invoke_agent` | The agent's instructions. |
| `gen_ai.input.messages` | `chat` | The conversation sent to the model. |
| `gen_ai.output.messages` | `chat` | The model's reply. |
| `gen_ai.tool.definitions` | `chat` | The tools as offered to the model, after permissions: your tools, MCP tools as `server__tool`, agent tools, handoffs and memory tools. |
| `gen_ai.tool.call.arguments` | `execute_tool` | The arguments of a tool call. |
| `gen_ai.tool.call.result` | `execute_tool` | The output of a call that did not fail. |

The `execute_tool` span of a call to a child agent carries neither arguments nor a result.

The values are structured (arrays and objects, not JSON strings) and follow the [OpenTelemetry GenAI semantic conventions v0.1.0](https://github.com/open-telemetry/semantic-conventions-genai/tree/v0.1.0). Those conventions have Development status, so names and shapes can change. Messages hold text, tool calls and tool results. Reasoning and other provider-specific parts are left out. A backend that does not index structured attributes shows them raw. In TypeScript, keeping the structure needs `@opentelemetry/api` 1.10 and OpenTelemetry JS SDK 3.x.

## Logs

Python logs through the standard `logging` module, on the logger `hawser_agents`. The record message is the event name followed by its fields as `key=value` pairs in emit order, so a plain `logging.basicConfig()` shows the ids:

```text
sdk_error run_id=refund-1234 tenant=acme class=RunNotFound
```

A value that is empty or holds a space, `"`, `=`, `\`, a control character or a non-ASCII character is written as a JSON string. The same fields are attributes on the record, and `record.event` holds the event name. Filter on `record.event`, not on the message text.

Every event carries `tenant`, except the `mcp_*` events, which concern a server that all tenants share, and `approval_unauthorized` and `tool_interrupted`. The tenant appears in the message, so use tenant ids that are not personal data unless your log sink may hold that data.

TypeScript publishes each event on the `diagnostics_channel` named `hawser-agents.log`:

```ts
import { subscribe } from "node:diagnostics_channel";

subscribe("hawser-agents.log", (message) => console.log(message));
```

Each message is an object with `event`, `level` (`"debug"`, `"info"` or `"warn"`) and the fields that apply.

The fields are `tenant`, `run_id`, `call_id`, `seq`, `class`, `reason`, `model`, `attempt`, `delay_ms`, `tool`, `server`, `method`, `problem`, `exit_code`, `rule`, `pointer`, `child_run_id`, `namespace` and `step`.

The levels below are Python's; the TypeScript `level` of a `warning` event is `"warn"`.

| Event | Level | When |
| --- | --- | --- |
| `model_retry` | info | A model call is retried (`attempt` above 0). |
| `model_fallback` | info | The next model in the chain is called. |
| `history_trimmed` | info | Earlier reasoning was removed, and old messages were dropped if needed. |
| `run_stopped`, `run_suspended` | warning | The run ended with that `reason`. |
| `handoff_limit` | info | A run was stopped for handing over a conversation too often. |
| `step_failed` | info | A workflow stopped because a step failed under `fail_fast`; `step` is the step id. |
| `child_conflict` | warning | A run row with the id of a child exists but belongs to another parent, so it was not used; `child_run_id` says which. The parent gets the error `child_conflict`. |
| `memory_unavailable` | warning | A memory call failed or timed out; `namespace` and `class` (the cause) say where. Never the text, vectors or metadata. |
| `memory_search_fallback` | debug | A memory search fell back to an exact scan; see [Search behaviour](memory.md#search-behaviour). |
| `run_closed` | info | `close_run` stopped an unfinished run. The actor is never logged. |
| `tool_denied` | warning | A call was refused by `permissions`. |
| `tool_interrupted` | warning | An [`at_most_once`](agents.md#run-a-tool-at-most-once) call had no journaled result when the run continued, and was not run again; `run_id`, `call_id` and `tool` say which. |
| `approval_unauthorized` | warning | The [approval authorizer](stores.md#who-may-approve) refused an `approve` or `deny`; `run_id` and `call_id` say which. |
| `redaction_failed` | warning | A marked tool output could not be redacted; `tool` and `pointer` say where. |
| `mcp_tool_dropped` | warning | A listed MCP tool was left out; `server`, `tool` and the problem say which. |
| `mcp_server_restarted` | warning | A stdio server exited and is started again. |
| `mcp_retried` | warning | An MCP request is sent again (see [Retries](mcp.md#retries)); `reason` is `unsent`, `unavailable` or `header_mismatch`. An HTTP server that speaks 2025-11-25 causes one `unsent` retry when the SDK first lists its tools. |
| `mcp_reply_failed` | warning | A reply to a request from a 2025-11-25 HTTP server could not be delivered. |
| `mcp_session_end_failed` | warning | A 2025-11-25 HTTP session could not be ended. |
| `stream_consumer_stalled` | warning | A stream reader stopped reading for longer than the model call's timeout. |
| `sdk_error` | debug | An SDK call raised; `class` is the error name. The SDK raises the error to you, so log it where you catch it. |
| `tool_thread_running` | warning | Python only: a sync tool timed out and its thread is still running. |
| `tool_task_running` | warning | Python only: an async tool was cancelled at its timeout and was still running a second later. |

When a run stops with `handoff_limit` or `step_failed`, both SDKs emit `run_stopped` as well as that event.
