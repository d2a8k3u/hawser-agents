# Agent files

An agent file describes an agent, or a whole system of agents and workflows, in JSON or YAML, so people can change instructions, budgets or permissions without a code change. Tools, MCP servers, memories, the store, providers and secrets stay in your code and are bound by name.

## Load an agent file

```json
{
  "schema_version": 1,
  "name": "support-agent",
  "model": "anthropic:claude-sonnet-5",
  "fallback": ["openai:gpt-5.5"],
  "instructions": "Answer support questions from the docs.",
  "tools": ["lookup_order", "search_docs"],
  "permissions": {
    "allow": [{"tool": "search_docs"}, {"tool": "lookup_order"}, {"tool": "docs/*"}]
  },
  "budgets": {"model_calls": 20, "steps": 10},
  "retry": {"max_retries": 2},
  "mcp_servers": ["docs"]
}
```

```python
from hawser_agents import Agent, McpHttp, tool


@tool
def lookup_order(order_id: str) -> str:
    """Look up an order."""
    return f"order {order_id} has shipped"


@tool
def search_docs(query: str) -> list[str]:
    """Search the docs."""
    return [f"{query}: see the returns policy"]


docs = McpHttp("docs", "https://docs.example.com/mcp")
agent = Agent.from_file(
    "support-agent.json", tools=[lookup_order, search_docs], mcp=[docs]
)
```

```ts
import { Agent, McpHttp, tool } from "hawser-agents";

const lookupOrder = tool({ name: "lookup_order", description: "Look up an order", execute: async () => ({}) });
const searchDocs = tool({ name: "search_docs", description: "Search the docs", execute: async () => [] });
const docs = McpHttp({ name: "docs", url: "https://docs.example.com/mcp" });

const agent = Agent.fromFile("support-agent.json", { tools: [lookupOrder, searchDocs], mcp: [docs] });
```

`Agent.from_file(path, ...)` (`Agent.fromFile(path, { ... })`) also takes `memories`, `store`, `providers`, `secrets`, `tracer`, `capture_content`, `approval_authorizer` and `tool_timeout_s`, plus `sync_tool_threads` in Python. Every name in `tools` must match a tool you pass, every name in `mcp_servers` the name of a server you pass, and every `memory` name the name of a `Memory` you pass. Servers you pass but the file does not name are not attached.

The format follows the suffix: `.json`, `.yaml` or `.yml`. The file may be at most 1 MiB.

## Keys

The keys are `schema_version`, `name`, `model`, `fallback`, `instructions`, `tools`, `permissions`, `budgets`, `retry`, `trim_margin_pct`, `models` and `mcp_servers`, with the same meaning and defaults as the `Agent` options, always in snake_case.

A file cannot hold a URL, an environment variable name, a command, a secret or a tenant cap: such a key is an error, so a file you did not write cannot point an agent at another endpoint or read your environment. An unknown `schema_version`, an unknown key, a duplicate key, an unbound name, nesting deeper than 64 levels or a larger file raises `AgentFileError` with the path of the key.

## Describe agents that work together

With `"schema_version": 2` a file can also describe agents that work together:

```json
{
  "schema_version": 2,
  "name": "lead",
  "model": "gpt-5.5",
  "instructions": "Delegate arithmetic, then answer briefly.",
  "as_tools": [{"agent": "calculator", "description": "Ask the calculator one question"}],
  "permissions": {"allow": [{"tool": "calculator"}], "deny": []},
  "agents": {
    "calculator": {
      "model": "gpt-5.5",
      "instructions": "Use add, then answer with the sum.",
      "tools": ["add"],
      "memory": {"name": "notes"},
      "permissions": {"allow": [{"tool": "add"}], "deny": []}
    }
  },
  "workflows": {
    "check": {"steps": [{"kind": "agent", "id": "ask", "agent": "calculator", "input": "/input"}]}
  }
}
```

- `as_tools` (`agent`, optional `name`, `description`, optional `parameters`), `handoffs` (agent names), `memory` (`name`, optional `namespace`), `max_children` and `max_hops` take the place of the `Agent` options of the same name. See [Composition](composition.md).
- `agents` holds every other agent of the system by name, with the same keys as the root and no `name` or `schema_version` of its own. You bind only tools, MCP servers and memories by name, so every agent of the file is built with the same store, providers, secrets and tracer you pass.
- `workflows` holds workflows by name. Each has `steps` and optionally `max_concurrency`, `on_failure`, `output`, `budgets`, `permissions` and `mcp_servers`. A step is `{"kind": "agent", "id", "agent", "input"}`, `{"kind": "tool", "id", "tool", "input"}`, `{"kind": "branch", "id", "cases", "default"}`, `{"kind": "parallel", "id", "steps"}` or `{"kind": "for_each", "id", "items", "step"}`, with the same meaning as in [Workflows](composition.md#workflows) and an optional `output`.
- A file without `name` and `model` defines no root agent and needs `workflows`. Load a workflow from it with `Workflow.from_file(path, *, workflow="check", ...)` (`Workflow.fromFile(path, { workflow: "check", ... })`); `Agent.from_file` on such a file raises `AgentFileError`.
- A file that names an agent no entry defines, or has agents calling each other as tools in a loop, raises `AgentFileError` with the path.

## YAML

YAML follows the YAML 1.2 core schema: `no` is a string and `010` is 10. A file holds one document and uses no custom tags. Aliases are limited in number and in expanded size.

JSON and YAML files with the same data build the same agent, and a file agent and the same agent written in code produce identical journals. [agent-file-v1.schema.json](../schemas/agent-file-v1.schema.json) and [agent-file-v2.schema.json](../schemas/agent-file-v2.schema.json) describe the formats.
