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
    two_tools_problems,
)

from hawser_agents import ModelSettings

MODEL = os.environ["HAWSER_AGENTS_EXAMPLE_MODEL"]
CONTEXT_WINDOW = os.environ.get("HAWSER_AGENTS_EXAMPLE_CONTEXT_WINDOW")


async def main() -> None:
    store = open_store()
    models = (
        {MODEL: ModelSettings(context_window=int(CONTEXT_WINDOW))}
        if CONTEXT_WINDOW
        else {}
    )
    agent = live_agent(MODEL, store, models)
    try:
        result = await run_live(agent, TWO_TOOLS_INPUT)
        entries = await journal_entries(store, result.run_id)
    finally:
        await store.close()
    report(result, entries)
    finish(two_tools_problems(result, entries))


if __name__ == "__main__":
    asyncio.run(main())
