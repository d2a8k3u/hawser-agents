# Composing agents and workflows

An agent can call other agents as tools and hand a conversation over to another agent. A workflow runs a fixed set of steps in code. Every child runs as its own run with its own journal, so a process that dies in the middle of a tree resumes each run from where it stopped.

## Agents as tools

```python
import asyncio

from hawser_agents import Agent, Permissions, Rule

researcher = Agent("researcher", "gpt-5.5", "Answer with one fact.")

coordinator = Agent(
    "coordinator",
    "gpt-5.5",
    "Ask the researcher, then summarise.",
    tools=[researcher.as_tool(description="Look up one fact.")],
    permissions=Permissions(allow=[Rule("researcher")]),
)


async def main() -> None:
    result = await coordinator.run("Who wrote the first program?")
    print(result.output)
    print([child.agent for child in result.children])


asyncio.run(main())
```

```ts
import { Agent } from "hawser-agents";

const researcher = new Agent({ name: "researcher", model: "gpt-5.5", instructions: "Answer with one fact." });

const coordinator = new Agent({
  name: "coordinator",
  model: "gpt-5.5",
  instructions: "Ask the researcher, then summarise.",
  tools: [researcher.asTool({ description: "Look up one fact." })],
  permissions: { allow: [{ tool: "researcher" }] },
});

const result = await coordinator.run("Who wrote the first program?");

console.log(result.output);
console.log(result.children.map((child) => child.agent));
```

The script prints the coordinator's answer and then the names of the agents that ran as its children. Each agent keeps its own model, provider, tools and permissions.

`as_tool(*, name, description, parameters)` (`asTool({ name, description, parameters })`) turns an agent into an `AgentTool` for the `tools` list. The tool is named after the agent unless you pass `name`. The model calls it with `{"input": "..."}` by default and the child receives that string as its input; with your own `parameters` JSON schema the child receives the arguments as JSON text. A blank `input` is refused as an invalid call.

What the parent's model gets back from an as-tool call:

| The child | The tool result |
| --- | --- |
| Completed | The child's final text. |
| Stopped | An error with the stop reason as code, for example `budget_model_calls` or `closed`. |
| Was refused | An error with the code `tenant_run_cap`, `child_conflict` or a `budget_*` code. |
| Suspended | Nothing yet. The parent suspends too. |

## Handoffs

`handoffs` lets the model give the conversation to another agent through a tool named `handoff__NAME`. A handoff must be the only tool call in the reply; otherwise every call in that reply gets the error `handoff must be the only tool call` and the model continues.

The target starts with the original input and the history so far, with tool calls and results flattened to text. The source run completes, and the result you get back is the target's: its `run_id` is the target's run id and `handed_off_to` lists the chain. `get` on the source run id returns the same result. An agent that is already part of the tree can be named by a string instead of an object, which is how two agents hand back and forth.

A conversation can be handed over 8 times. An agent with `max_hops` (`maxHops`, 1 to 8) hands off only while the chain so far is shorter than that; otherwise its run stops with `handoff_limit`.

## Permissions in a tree

- The model is offered a child, a handoff or a memory tool only when `permissions` has an allow rule for it: `researcher` for an as-tool, `handoff__researcher` for a handoff. With no `permissions` the agent gets the tools you pass in code and nothing else. The model never sees what you did not grant.
- A child applies its own `permissions`. A grant on the parent never reaches the child, so the child needs its own allow rules for its own tools.

## Approvals in a tree

A child that suspends because a tool waits for approval or its provider failed leaves the root suspended, with the child listed in `children`. The calls waiting in a child are in that child's `approvals`, not in the root's pending approvals. Call `approve` or `deny` with the root run id or the child's run id and the call id; the result is always the root's. If two children wait on the same call id, `AmbiguousApproval` lists their run ids, and you approve on the child you mean. After a provider failure in a child, the root result has no `failure`: call `get` with the child's run id from `children` to read its status and code, then `resume` the root. Any process can resume any run of the tree.

With an [approval authorizer](stores.md#who-may-approve), the one of the object you call `approve` or `deny` on decides for the whole tree, also when a nested agent has another one. A nested agent with an authorizer inside an agent or workflow without one is refused when you construct it (`ValueError` in Python, `TypeError` in TypeScript).

## Limits and shared state

| Limit | Value |
| --- | --- |
| Depth of agents calling agents as tools, below the starting agent | 5; deeper trees fail the start with `StartError` |
| Handoffs in a row | 8, or fewer with `max_hops` |
| Children of one run running at once | 16, further calls wait; `max_children` (`maxChildren`, 1 to 16) lowers it for the runs of that agent |
| Agent name | 1 to 48 characters of `A-Za-z0-9_-`, unique within a tree |

- The whole tree writes to the store and tenant of the agent you start; a `store` on a child agent is not used. Children are ordinary runs, so they count against the tenant's run cap, and a child refused at the cap reaches the parent as the error `tenant_run_cap`.
- Model calls, steps and tokens of the children count against the starting agent's budgets. A child gets the smaller of its own budget and an equal share of what the parent has left among the children starting together; a child that cannot get a model call or a step is refused with a `budget_*` code.
- Secrets are masked in every journal of the tree. When two agents of one tree register the same secret name with different values, or the same provider or MCP server name with different keys, the run fails to start with `StartError` (`secret_conflict`). Each call still uses the key of the agent that makes it.
- `stream` yields the text of the starting agent only. `stream_events` with `children=True` (`streamEvents` with `{ children: true }`) also yields the [events of child runs](streaming.md#stream-tool-calls-and-child-agents). A running child takes about as much event loop time as a stream, so streamed runs that each start a child lower how many stream starts one process keeps up with. To start more, run more processes against the same store.
- Spans of a child nest under the parent's `execute_tool` span. See [Observability](observability.md).

## Workflows

A workflow runs a fixed set of steps in code instead of letting a model decide what comes next. Use it when the order is known and some steps run agents.

```python
from hawser_agents import Agent, Workflow, agent_step, for_each, tool, tool_step


@tool
def fetch_title(url: str) -> str:
    """Fetch a page title."""
    return f"title of {url}"


summariser = Agent("summariser", "gpt-5.5", "Summarise the titles in one sentence.")

report = Workflow(
    "report",
    [
        for_each(
            "titles", "/input/pages", tool_step("title", fetch_title, input="/item")
        ),
        agent_step("summary", summariser, input="/steps/titles"),
    ],
    max_concurrency=4,
    on_failure="collect",
)

result = await report.run({"pages": [{"url": "a"}, {"url": "b"}]}, tenant="acme")
```

```ts
import { Agent, Workflow, agentStep, forEach, tool, toolStep } from "hawser-agents";

const fetchTitle = tool({
  name: "fetch_title",
  description: "Fetch a page title",
  execute: async ({ url }) => `title of ${String(url)}`,
});

const summariser = new Agent({ name: "summariser", model: "gpt-5.5", instructions: "Summarise the titles in one sentence." });

const report = new Workflow({
  name: "report",
  steps: [
    forEach("titles", "/input/pages", toolStep("title", fetchTitle, { input: "/item" })),
    agentStep("summary", summariser, { input: "/steps/titles" }),
  ],
  maxConcurrency: 4,
  onFailure: "collect",
});

const result = await report.run({ pages: [{ url: "a" }, { url: "b" }] }, { tenant: "acme" });
```

`Workflow` takes `name`, `steps`, `max_concurrency` (default 8), `on_failure` (default `"fail_fast"`), `output`, `budgets`, `permissions`, `store`, `tracer`, `capture_content`, `mcp`, `secrets`, `approval_authorizer` and `tool_timeout_s`, plus `sync_tool_threads` in Python. It has no providers: each agent step uses the providers of its own agent. `run` takes any JSON value as input, and `resume`, `approve`, `deny`, `get`, `close_run`, `tree_run_ids`, `list_runs`, `delete_tree`, `purge_runs` and `aclose` (`close`) work as on `Agent`.

### Steps

The steps read and write one JSON document, `{"input": ..., "steps": {...}}`, by JSON Pointer.

| Python | TypeScript | What it does |
| --- | --- | --- |
| `agent_step(id, agent, *, input="/input", output)` | `agentStep(id, agent, { input, output })` | Runs the agent as a child. The value at `input` is its input: a string as it is, anything else as JSON text. `agent` can be the name of an agent already in the tree. |
| `tool_step(id, tool, *, input, output)` | `toolStep(id, tool, { input, output })` | Calls a code tool, or an MCP tool by its exposed name. The value at `input` must be an object that satisfies the tool's parameters. |
| `branch(id, cases, default)` with `case(when, steps, *, at)` | `branch(id, { cases, default })` with `whenCase(when, steps, { at })` | Runs the steps of the first case whose JSON schema `when` accepts the value at `at` (the whole document when empty), else the `default` steps. |
| `parallel(id, steps, *, output)` | `parallel(id, steps, { output })` | Runs its steps together and returns their outputs in step order. |
| `for_each(id, items, step, *, output)` | `forEach(id, items, step, { output })` | Runs `step` once per element of the array at `items`, with the element at `/item`, and returns the outputs in element order. |

Each function returns a `Step`; `case` returns a `Case` (`whenCase` a `WhenCase`). A step's result goes to `output`, which defaults to `/steps/ID`. An `output` pointer that would have to create members inside an existing array fails the step with `step_output_leaves_array`. The workflow's own `output` pointer picks what the result's `output` returns, as JSON text; by default it is the last top-level step's output.

### Failures and approvals

Steps run at most `max_concurrency` (1 to 64) at a time within one run. When a step fails, `on_failure` (of type `OnFailure`) decides:

- `"fail_fast"` stops the run with reason `step_failed`, closes the child steps still running and starts no further tool step.
- `"collect"` completes the run. Each result of a `parallel` or `for_each` is `{"ok": value}` or `{"error": {"code": "..."}}` in the output.

A tool step is checked like a model's call: its arguments against the tool's parameters, then the workflow's `permissions`. Without `permissions`, code tools are granted and MCP tools are denied, so grant an MCP tool with a rule on the workflow. A denied or invalid step fails with its code, and the tool is not called. A tool that requires approval suspends the run; approve it with the step id as the call id, or `ID[i]` for element `i` of an enclosing `for_each`.

### Workflow limits

100 steps in total, nesting at most 4 levels deep, 100 elements per `for_each`, 1 MiB for the document and 256 KiB for one step's output (a larger output fails the step with `step_output_too_large`).

A definition that breaks a rule, such as an unknown agent or tool, a duplicate step id or a bad pointer, raises `InvalidWorkflow` with the `path` of the problem when you call `run`, and nothing is stored. Agent steps take their share of the workflow's budgets like any child, and a tool step counts as one call of its tool. The run's spans form one tree under `invoke_workflow {name}`. A workflow can also be defined in an [agent file](agent-files.md).
