# Streaming and cancellation

`stream` takes the arguments of `run` and yields the reply's text while the model writes it. A streamed run is journaled exactly like one started with `run`.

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

`StreamEvent` is the type of all four. The text after the last step end or restart, joined, is the result's `output` when the run completed. Only text is streamed, not tool calls.

## Slow readers

A reader slower than the model slows the run down: the next step starts only after you have read every event of the previous one, so the run is never more than one model reply ahead of you. If your pauses within one model call add up to more than that call's timeout, the SDK reads the rest of that reply into memory (one reply at most), frees the provider connection and emits `stream_consumer_stalled`.

## Cancel a run

In Python, leaving the `async for` loop cancels the run, and so does cancelling the task that awaits `run()` or `stream()`.

In TypeScript, `run`, `stream`, `resume`, `approve`, `deny` and `closeRun` take an `AbortSignal`. Aborting rejects with `RunCancelled`, and leaving a `for await` loop over `stream` (with `break` or `return`) cancels the run the same way.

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
