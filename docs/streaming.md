# Streaming and cancellation

`stream` takes the arguments of `run` and yields the reply's text while the model writes it. `stream_events` (`streamEvents`) also yields [tool calls and child agents](#stream-tool-calls-and-child-agents). A streamed run is journaled exactly like one started with `run`.

## Stream a run

```python
import asyncio

from hawser_agents import Agent, Done, Restart, StepEnd, TextDelta

agent = Agent("Support Agent", "gpt-5.5")


async def main() -> None:
    text = ""
    async for event in agent.stream("Summarize the open orders"):
        if isinstance(event, TextDelta):
            text += event.text
        elif isinstance(event, (Restart, StepEnd)):
            text = ""
        elif isinstance(event, Done):
            print(event.result.status, event.result.output)


asyncio.run(main())
```

```ts
import { Agent } from "hawser-agents";

const agent = new Agent({ name: "Support Agent", model: "gpt-5.5" });

let text = "";
for await (const event of agent.stream("Summarize the open orders")) {
  if (event.type === "text_delta") {
    text += event.text;
  } else if (event.type === "restart" || event.type === "step_end") {
    text = "";
  } else {
    console.log(event.result.status, event.result.output);
  }
}
```

| Python | TypeScript | Meaning |
| --- | --- | --- |
| `TextDelta(text)` | `{ type: "text_delta", text }` | A piece of the reply. |
| `StepEnd()` | `{ type: "step_end" }` | The reply ended in tool calls, so the text before it was not the final answer. |
| `Restart(reason)` | `{ type: "restart", reason }` | The text of the current attempt is void. `reason` is `"retry"` after a failed model call and `"fallback"` when the next model takes over. Nothing from the failed attempt is journaled. |
| `Done(result)` | `{ type: "done", result }` | Always last; carries the `RunResult`. |

`StreamEvent` is the type of all four. The text after the last step end or restart, joined, is the result's `output` when the run completed. After a [handoff](composition.md#handoffs) the output comes from another agent, and `stream` does not yield that agent's text.

## Stream tool calls and child agents

`stream_events` (`streamEvents`) takes the arguments of `stream` and yields each tool call while the model writes it. With `children=True` (`{ children: true }`) it yields the events of child agents too.

```python
import asyncio

from hawser_agents import (
    Agent,
    ChildEvent,
    Done,
    Permissions,
    Restart,
    Rule,
    StepEnd,
    TextDelta,
    ToolCallDelta,
    ToolCallEnd,
    ToolCallStart,
)

researcher = Agent("researcher", "gpt-5.5", "Answer with one fact.")
coordinator = Agent(
    "coordinator",
    "gpt-5.5",
    "Ask the researcher, then summarise.",
    tools=[researcher.as_tool(description="Look up one fact.")],
    permissions=Permissions(allow=[Rule("researcher")]),
)


async def main() -> None:
    calls: dict[int, tuple[str, str]] = {}
    events = coordinator.stream_events("Who wrote the first program?", children=True)
    async for event in events:
        match event:
            case TextDelta(text):
                print(text, end="")
            case ToolCallStart(index, _, name):
                calls[index] = (name, "")
            case ToolCallDelta(index, arguments):
                name, written = calls[index]
                calls[index] = (name, written + arguments)
            case ToolCallEnd(index):
                print(*calls[index])
            case StepEnd() | Restart():
                calls.clear()
            case ChildEvent(path, run_id, TextDelta(text)):
                print(path, run_id, text)
            case Done(result):
                print(f"\n{result.status}")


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

const calls = new Map<number, { name: string; written: string }>();
for await (const event of coordinator.streamEvents("Who wrote the first program?", { children: true })) {
  switch (event.type) {
    case "text_delta":
      process.stdout.write(event.text);
      break;
    case "tool_call_start":
      calls.set(event.index, { name: event.name, written: "" });
      break;
    case "tool_call_delta": {
      const call = calls.get(event.index);
      if (call !== undefined) {
        call.written += event.arguments;
      }
      break;
    }
    case "tool_call_end":
      console.log(calls.get(event.index));
      break;
    case "step_end":
    case "restart":
      calls.clear();
      break;
    case "child":
      if (event.event.type === "text_delta") {
        console.log(event.path, event.runId, event.event.text);
      }
      break;
    case "done":
      console.log(`\n${event.result.status}`);
      break;
  }
}
```

Besides `TextDelta`, `StepEnd`, `Restart` and `Done`, it yields:

| Python | TypeScript | Meaning |
| --- | --- | --- |
| `ToolCallStart(index, call_id, name)` | `{ type: "tool_call_start", index, callId, name }` | The model started a tool call. |
| `ToolCallDelta(index, arguments)` | `{ type: "tool_call_delta", index, arguments }` | A piece of the call's arguments. |
| `ToolCallEnd(index)` | `{ type: "tool_call_end", index }` | No more arguments follow for this call. |
| `ChildEvent(path, run_id, event)` | `{ type: "child", path, runId, event }` | An event of a child run. Only with `children`. |

`RunEvent` is the type of everything `stream_events` yields. `ChildStreamEvent` is the type of `event` in a `ChildEvent`: any of the above except `Done` and `ChildEvent`.

Tool calls:

- `index` numbers the calls of one reply from 0, in the order they appear. Join the deltas by `index`, and start over after a `StepEnd` or `Restart`.
- The joined deltas are the arguments as the model wrote them, with JSON escapes normalized and registered secrets masked. As text they can differ from the arguments in the journal, so compare parsed JSON.
- Text arrives in order, and so do the events of one call. Between the text and a call, or between two calls, the order can differ from the one the model wrote.
- `ToolCallEnd` does not mean the tool ran. A failed or truncated reply still ends its open calls, so the arguments can be partial, and a complete call can be denied or wait for approval. A tool runs only after its call ended and the reply is journaled.
- A `Restart` voids the text and the tool calls of the attempt.

Child agents:

- `path` lists the agent names from the root's child down to the run, for example `("researcher",)`. `run_id` (`runId`) tells apart two runs of the same agent.
- A [handoff](composition.md#handoffs) target streams as a child too, so its answer arrives in `ChildEvent`s.
- A `StepEnd` or `Restart` inside a `ChildEvent` applies to that run only. `Done` comes once, for the run you started.
- `children` is off by default, and child agents then do not stream from their provider.

## Slow readers

With `stream` and `stream_events`, a reader slower than the model slows the run down: the next step starts only after you have read every event of the previous one, so the run is never more than one model reply ahead of you. If your pauses within one model call add up to more than that call's timeout, the SDK reads the rest of that reply into memory (one reply at most), frees the provider connection and emits `stream_consumer_stalled`.

## Cancel a run

In Python, leaving the `async for` loop cancels the run, and so does cancelling the task that awaits `run()` or reads `stream()` or `stream_events()`.

In TypeScript, `run`, `stream`, `streamEvents`, `resume`, `approve`, `deny` and `closeRun` take an `AbortSignal`. Aborting rejects with `RunCancelled`, and leaving a `for await` loop over `stream` or `streamEvents` (with `break` or `return`) cancels the run the same way.

```ts
import { Agent, RunCancelled } from "hawser-agents";

const agent = new Agent({ name: "Support Agent", model: "gpt-5.5" });
const controller = new AbortController();
setTimeout(() => controller.abort(), 5_000);

try {
  await agent.run("Write a long report", { runId: "report-1", signal: controller.signal });
} catch (error) {
  if (!(error instanceof RunCancelled)) {
    throw error;
  }
  console.log(`cancelled ${error.runId}`);
}
```

On cancel the model connection is closed and in-flight MCP calls are cancelled. Async tools are cancelled in Python, and their `ctx.signal` aborts in TypeScript; a Python sync tool already running on the thread pool cannot be stopped and finishes in the background. Nothing is written after the last committed journal entry, so `resume` continues the run.
