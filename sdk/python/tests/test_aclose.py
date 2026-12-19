import asyncio
import threading
from collections.abc import Callable
from pathlib import Path

import pytest
from agent_harness import ONE_TOOL_TASK, fake_providers
from fake_provider import FakeProvider

from hawser_agents import Agent, Providers, Workflow, agent_step, tool

TOOL_THREAD_PREFIX = "hawser-agents-tool"
OBSERVATION_TIMEOUT_S = 5
OBSERVATION_POLL_S = 0.01
AGENT_FILE = """
schema_version: 2
name: router
model: gpt-5.5
as_tools:
  - agent: researcher
    description: Ask the researcher
agents:
  researcher:
    model: gpt-5.5
workflows:
  flow:
    steps:
      - kind: agent
        id: research
        agent: researcher
        input: /input
"""


@tool
def get_weather(city: str) -> str:
    return f"18 celsius in {city}"


def tool_threads() -> list[threading.Thread]:
    return [
        thread
        for thread in threading.enumerate()
        if thread.name.startswith(TOOL_THREAD_PREFIX)
    ]


async def until(seen: Callable[[], object]) -> None:
    async with asyncio.timeout(OBSERVATION_TIMEOUT_S):
        while not seen():
            await asyncio.sleep(OBSERVATION_POLL_S)


@pytest.fixture
def closed_providers(monkeypatch: pytest.MonkeyPatch) -> list[Providers]:
    closed: list[Providers] = []
    close = Providers.aclose

    async def recording_aclose(self: Providers) -> None:
        closed.append(self)
        await close(self)

    monkeypatch.setattr(Providers, "aclose", recording_aclose)
    return closed


def test_aclose_ends_tool_threads_and_closes_default_providers(
    monkeypatch: pytest.MonkeyPatch, closed_providers: list[Providers]
) -> None:
    with FakeProvider([], reply_to=ONE_TOOL_TASK) as provider:
        monkeypatch.setenv("OPENAI_BASE_URL", provider.url)
        monkeypatch.setenv("OPENAI_API_KEY", "sk-test-aclose")
        agent = Agent("assistant", "gpt-5.5", tools=[get_weather])

        async def scenario() -> list[threading.Thread]:
            await agent.run("Weather?")
            assert tool_threads()
            await agent.aclose()
            await until(lambda: not tool_threads())
            return tool_threads()

        assert asyncio.run(scenario()) == []

    assert closed_providers == [agent._wiring.providers]


def test_aclose_leaves_supplied_providers_open(
    closed_providers: list[Providers],
) -> None:
    with FakeProvider([], reply_to=ONE_TOOL_TASK) as provider:
        agent = Agent(
            "assistant",
            "gpt-5.5",
            tools=[get_weather],
            providers=fake_providers(provider),
        )

        async def scenario() -> None:
            await agent.run("Weather?")
            await agent.aclose()

        asyncio.run(scenario())

    assert closed_providers == []


def test_aclose_closes_default_providers_of_agent_file(
    tmp_path: Path, closed_providers: list[Providers]
) -> None:
    path = tmp_path / "agents.yaml"
    path.write_text(AGENT_FILE)
    agent = Agent.from_file(path)

    asyncio.run(agent.aclose())

    assert closed_providers == [agent._wiring.providers]


def test_aclose_closes_default_providers_of_workflow_file(
    tmp_path: Path, closed_providers: list[Providers]
) -> None:
    path = tmp_path / "agents.yaml"
    path.write_text(AGENT_FILE)
    workflow = Workflow.from_file(path, workflow="flow")

    asyncio.run(workflow.aclose())

    [step_agent] = workflow._agents
    assert closed_providers == [step_agent._wiring.providers]


def test_workflow_aclose_shuts_down_step_agent_pools() -> None:
    step_agent = Agent("worker", "gpt-5.5")
    workflow = Workflow("flow", [agent_step("work", step_agent)])

    asyncio.run(workflow.aclose())

    with pytest.raises(RuntimeError, match="shutdown"):
        step_agent._wiring.tool_pool.submit(print)
