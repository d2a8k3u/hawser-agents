# Journal contents and redaction

The journal is the store. It holds your input, the instructions, every model reply, every tool call with its arguments and every tool result or error, in plaintext, in whatever database you configured. Anyone who can read the store can read all of it. Restrict access to it and encrypt it at rest; the SDK does not.

Spans and logs carry no prompts or tool data unless you turn on `capture_content` (see [Observability](observability.md)).

Registered secrets and marked fields are removed before anything is journaled, logged, traced or sent to the model.

```python
import os

from hawser_agents import Agent, tool


@tool(redact=("/ssn", "/cards/*/number"))
def lookup_customer(customer: str) -> dict[str, object]:
    """Look up a customer."""
    return crm.fetch(customer)


agent = Agent(
    "Support Agent",
    "gpt-5.5",
    tools=[lookup_customer],
    secrets={"crm_token": os.environ["CRM_TOKEN"]},
)
```

```ts
import { Agent, tool } from "hawser-agents";

const lookupCustomer = tool({
  name: "lookup_customer",
  description: "Look up a customer",
  redact: ["/ssn", "/cards/*/number"],
  execute: async ({ customer }) => ({
    name: String(customer),
    ssn: "000-12-3456",
    cards: [{ number: "4111111111111111", brand: "visa" }],
  }),
});

const agent = new Agent({
  name: "Support Agent",
  model: "gpt-5.5",
  tools: [lookupCustomer],
  secrets: { crm_token: process.env.CRM_TOKEN ?? "" },
});
```

## Secrets

`secrets` maps a name to a value. Each occurrence of the value becomes `[REDACTED:name]` in the input, the instructions, tool descriptions, tool results and errors, approval reasons, actors and the model's replies, including streamed text. The API keys the SDK resolves for the providers and the bearer tokens of MCP servers are registered automatically as `providers.NAME.api_key` and `mcp.SERVER.bearer`.

A name is 1 to 64 characters of `A-Za-z0-9_-`. A value is 8 to 8,192 bytes, and a run can register at most 128 values, counting the provider keys and bearer tokens. A value outside these bounds fails the start with a `StartError` that names the source and never shows the value, so leave out dummy keys, for example for a local model on loopback.

## Redact tool output

`redact` on a tool marks fields of its output by JSON Pointer; `*` matches every element of an array. The value at a marked path is replaced by `[REDACTED:POINTER]`, whatever its type, before the model sees it. A string output is parsed as JSON first. A marked path that does not exist is ignored. MCP tools take the same setting per tool (see [MCP tools](mcp.md#mcp-tools)).

When a marked path cannot be redacted, because the output is not JSON or the value on the path is not an object or an array, the run stops with reason `redaction_failed`. The output is not journaled, the tool is not run again, and the run's slot is freed. The tool itself ran once, so its effects have happened. The SDK emits `redaction_failed` with the tool name and the pointer.

## Model reasoning

Each model reply is journaled once with its reasoning (thinking and encrypted reasoning blocks). The journal keeps it because Anthropic needs every thinking block of a tool-loop turn sent back unchanged, and rejects the request with a 400 if one is dropped or altered ([Anthropic: thinking with tool use](https://platform.claude.com/docs/en/build-with-claude/thinking/reference/tool-use)). Only the reasoning of the reply that ends a run is never sent again, and it stays in the journal.

[History trimming](agents.md#history-trimming) removes reasoning from the requests it builds, not from the journal. Registered secrets are redacted from reasoning like from any journaled text, which can make the provider reject the altered block (see below).

## What redaction does not cover

- Anything you did not register or mark stays in plaintext, in the store and in the model request.
- Only the literal value is matched. Derived forms such as base64, URL encoding, a hash or a value split across fields are not detected.
- Opaque model reasoning that contains a registered secret is redacted too, so the provider may reject the altered block. The run then suspends with `provider_rejected`.
- Text streamed to you can be held back briefly while its end could still be the start of a registered secret.
