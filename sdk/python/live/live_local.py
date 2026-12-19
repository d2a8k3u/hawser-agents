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

from hawser_agents import ModelSettings, ProviderConfig, Providers

MODEL = os.environ.get("HAWSER_AGENTS_EXAMPLE_MODEL", "local:gpt-oss:120b")
BASE_URL = os.environ.get("HAWSER_AGENTS_LOCAL_BASE_URL", "https://ollama.com/v1")
CONTEXT_WINDOW = int(os.environ.get("HAWSER_AGENTS_EXAMPLE_CONTEXT_WINDOW", "131072"))


async def main() -> None:
    store = open_store()
    providers = Providers(
        local=ProviderConfig(base_url=BASE_URL, api_key=os.environ["OLLAMA_API_KEY"])
    )
    agent = live_agent(
        MODEL, store, {MODEL: ModelSettings(context_window=CONTEXT_WINDOW)}, providers
    )
    try:
        result = await run_live(agent, TWO_TOOLS_INPUT)
        entries = await journal_entries(store, result.run_id)
    finally:
        await store.close()
        await providers.aclose()
    report(result, entries)
    finish(two_tools_problems(result, entries))


if __name__ == "__main__":
    asyncio.run(main())
