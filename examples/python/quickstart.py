import asyncio
import os

from hawser_agents import Agent, tool

MODEL = os.environ.get("HAWSER_AGENTS_EXAMPLE_MODEL", "gpt-5.5")


class CustomerDatabase:
    def search(self, query: str) -> list[str]:
        return [f"{query}: Ada Lovelace", f"{query}: Grace Hopper"]


db = CustomerDatabase()


@tool
def search_database(query: str) -> list[str]:
    """Search internal database."""
    return db.search(query)


agent = Agent(
    name="Research Agent",
    model=MODEL,
    instructions="Research the requested topic.",
    tools=[search_database],
)


async def main() -> None:
    result = await agent.run("Find information about our customers")
    print(result.output)


if __name__ == "__main__":
    asyncio.run(main())
