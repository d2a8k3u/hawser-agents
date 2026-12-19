import asyncio
import os

from live_common import (
    TWO_TOOLS_INPUT,
    finish,
    journal_entries,
    live_agent,
    open_store,
    report,
    run_live,
    stream_problems,
    two_tools_problems,
)

from hawser_agents import Agent, Done, Restart, RunResult, TextDelta

MODEL = os.environ["HAWSER_AGENTS_EXAMPLE_MODEL"]


class StreamedRun:
    def __init__(self, agent: Agent) -> None:
        self._agent = agent
        self.text = ""

    async def run(self, input: str) -> RunResult:
        async for event in self._agent.stream(input):
            if isinstance(event, TextDelta):
                self.text += event.text
            elif isinstance(event, Restart):
                self.text = ""
            elif isinstance(event, Done):
                return event.result
        raise SystemExit("FAIL stream ended without Done")


async def main() -> None:
    store = open_store()
    streamed = StreamedRun(live_agent(MODEL, store, {}))
    try:
        result = await run_live(streamed, TWO_TOOLS_INPUT)
        entries = await journal_entries(store, result.run_id)
    finally:
        await store.close()
    report(result, entries)
    finish(two_tools_problems(result, entries) + stream_problems(streamed.text, result))


if __name__ == "__main__":
    asyncio.run(main())
