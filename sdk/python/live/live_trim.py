import asyncio
import os

from live_common import (
    completed_problems,
    finish,
    journal_entries,
    live_agent,
    open_store,
    report,
    run_live,
    trim_problems,
)

from hawser_agents import ModelSettings

MODEL = os.environ.get("HAWSER_AGENTS_EXAMPLE_MODEL", "claude-haiku-5-5")
DEFAULT_MAX_OUTPUT_TOKENS = 8_192
INPUT_ROOM_TOKENS = int(os.environ.get("HAWSER_AGENTS_TRIM_INPUT_ROOM", "1500"))
INPUT = "Compute ((2 + 3) * 4 + 1) * 2 step by step with one tool call per step."
EXPECTED_ANSWER = "42"


async def main() -> None:
    store = open_store()
    window = DEFAULT_MAX_OUTPUT_TOKENS + INPUT_ROOM_TOKENS
    agent = live_agent(MODEL, store, {MODEL: ModelSettings(context_window=window)})
    try:
        result = await run_live(agent, INPUT)
        entries = await journal_entries(store, result.run_id)
    finally:
        await store.close()
    report(result, entries)
    finish(
        completed_problems(result, entries, EXPECTED_ANSWER) + trim_problems(entries)
    )


if __name__ == "__main__":
    asyncio.run(main())
