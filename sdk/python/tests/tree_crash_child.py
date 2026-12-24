import asyncio
import json
import sys
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

import asyncpg
from crash_child import (
    Park,
    ParkingStore,
    StoreLocation,
    deterministic_providers,
    open_store,
    park_until_released,
    recorded_tools,
)
from fake_provider import (
    Reply,
    ReplyScript,
    openai_text,
    openai_tool_calls,
    reply_by_instructions,
)

from hawser_agents import (
    Agent,
    HawserAgentsError,
    Memory,
    Permissions,
    PostgresMemory,
    Providers,
    Rule,
    RunResult,
    Workflow,
    agent_step,
    branch,
    case,
    for_each,
    parallel,
    tool_step,
)
from hawser_agents.memory import MemoryFilter, MemoryHit, MemoryPort, MemoryRow
from hawser_agents.stores import Store
from hawser_agents.stores.contract import DEFAULT_TENANT, MigrationReport
from hawser_agents.tools import Tool

Scenario = Literal["as_tool", "handoff", "workflow", "memory", "child_approval"]
TreeAction = Literal["run", "resume", "approve"]
Tree = Agent | Workflow

MODEL = "gpt-5.5"
PARENT_INSTRUCTIONS = "You are the parent."
CHILD_INSTRUCTIONS = "You are the child."
TARGET_INSTRUCTIONS = "You close the request."
REPORTER_INSTRUCTIONS = "You report the time."
REMEMBERING_INSTRUCTIONS = "Remember what the user tells you."
CHILD_TOOL = "child"
HANDOFF_TOOL = "handoff__closer"
APPROVAL_CALL_ID = "call_report"
ACTOR = "ops-7"
MEMORY_TENANT = "acme"
MEMORY_NAME = "notes"
MEMORY_TEXT = "Ada likes tea"
MEMORY_DIMENSIONS = 3
MEMORY_VECTOR = (1.0, 0.0, 0.0)
DONE_TEXT = "Done."
AGENT_INPUT = "Report the weather and the time in Oslo."
OSLO = {"city": "Oslo"}
FAN_OUT_CITIES = ("Oslo", "Bergen", "Tromso", "Bodo", "Alta")
FAN_OUT_CAP = 2
WORKFLOW_INPUT: Mapping[str, object] = {
    "start": OSLO,
    "question": "What time is it in Oslo?",
    "items": [{"city": city} for city in FAN_OUT_CITIES],
}
WEATHER_CALL = ("call_weather", "get_weather", OSLO)
TIME_CALL = ("call_time", "get_time", OSLO)
REPORT_CALL = (APPROVAL_CALL_ID, "send_report", {"summary": "sunny at noon"})
CHILD_CALL = ("call_child", CHILD_TOOL, {"input": AGENT_INPUT})
MEMORY_WRITE_CALL = ("call_write", "memory_write", {"items": [{"text": MEMORY_TEXT}]})

SCRIPTS: Mapping[Scenario, Mapping[str, Mapping[int, Reply]]] = {
    "as_tool": {
        PARENT_INSTRUCTIONS: {
            0: openai_tool_calls(CHILD_CALL),
            1: openai_text(DONE_TEXT),
        },
        CHILD_INSTRUCTIONS: {
            0: openai_tool_calls(WEATHER_CALL),
            1: openai_tool_calls(TIME_CALL),
            2: openai_text("18 celsius at noon"),
        },
    },
    "handoff": {
        PARENT_INSTRUCTIONS: {0: openai_tool_calls(("call_close", HANDOFF_TOOL, {}))},
        TARGET_INSTRUCTIONS: {
            0: openai_tool_calls(WEATHER_CALL),
            1: openai_text(DONE_TEXT),
        },
    },
    "workflow": {
        REPORTER_INSTRUCTIONS: {
            0: openai_tool_calls(TIME_CALL),
            1: openai_text("12:00 in Oslo"),
        },
    },
    "memory": {
        REMEMBERING_INSTRUCTIONS: {
            0: openai_tool_calls(MEMORY_WRITE_CALL),
            1: openai_text(DONE_TEXT),
        },
    },
    "child_approval": {
        PARENT_INSTRUCTIONS: {
            0: openai_tool_calls(CHILD_CALL),
            1: openai_text(DONE_TEXT),
        },
        CHILD_INSTRUCTIONS: {
            0: openai_tool_calls(REPORT_CALL),
            1: openai_text("sent"),
        },
    },
}


def tree_script(scenario: Scenario) -> ReplyScript:
    return reply_by_instructions(SCRIPTS[scenario])


def tenant_of(scenario: Scenario) -> str:
    return MEMORY_TENANT if scenario == "memory" else DEFAULT_TENANT


@dataclass(frozen=True)
class TreeCommand:
    scenario: Scenario
    store: StoreLocation
    provider_url: str
    executions: str
    run_id: str
    action: TreeAction
    park: Park | None = None
    park_after_memory_write: bool = False
    tenant_run_cap: int | None = None
    at_most_once: bool = False

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @staticmethod
    def from_json(text: str) -> "TreeCommand":
        fields = json.loads(text)
        park = fields.pop("park")
        store = StoreLocation(**fields.pop("store"))
        return TreeCommand(
            store=store, park=None if park is None else Park(**park), **fields
        )


class ParkingMemoryPort:
    def __init__(self, port: MemoryPort, park_after_write: bool) -> None:
        self._port = port
        self._park_after_write = park_after_write

    async def write(
        self,
        tenant: str,
        namespace: str,
        items: Sequence[MemoryRow],
        *,
        run_id: str | None,
    ) -> list[str]:
        written = await self._port.write(tenant, namespace, items, run_id=run_id)
        if self._park_after_write:
            self._park_after_write = False
            await park_until_released()
        return written

    async def search(
        self,
        tenant: str,
        namespace: str,
        vector: Sequence[float],
        k: int,
        filter: MemoryFilter | None,
    ) -> list[MemoryHit]:
        return await self._port.search(tenant, namespace, vector, k, filter)

    async def delete(
        self,
        tenant: str,
        namespace: str,
        *,
        ids: Sequence[str] | None,
        run_ids: Sequence[str] | None,
    ) -> int:
        return await self._port.delete(tenant, namespace, ids=ids, run_ids=run_ids)

    async def migrate(self, *, dry_run: bool = False) -> MigrationReport:
        return await self._port.migrate(dry_run=dry_run)


async def constant_embed(texts: Sequence[str]) -> Sequence[Sequence[float]]:
    return [MEMORY_VECTOR for _ in texts]


@asynccontextmanager
async def postgres_memory(dsn: str) -> AsyncIterator[PostgresMemory]:
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    try:
        port = PostgresMemory(pool, dimensions=MEMORY_DIMENSIONS)
        await port.migrate()
        yield port
    finally:
        await pool.close()


@dataclass(frozen=True)
class TreeParts:
    store: Store
    providers: Providers
    get_weather: Tool
    get_time: Tool
    send_report: Tool
    memory_port: MemoryPort | None


def parent_of(parts: TreeParts, child: Agent) -> Agent:
    return Agent(
        "parent",
        MODEL,
        PARENT_INSTRUCTIONS,
        [child.as_tool(name=CHILD_TOOL, description="Ask the child")],
        store=parts.store,
        providers=parts.providers,
        permissions=Permissions(allow=[Rule(CHILD_TOOL)]),
    )


def as_tool_tree(parts: TreeParts) -> Tree:
    child = Agent(
        "child",
        MODEL,
        CHILD_INSTRUCTIONS,
        [parts.get_weather, parts.get_time],
        providers=parts.providers,
    )
    return parent_of(parts, child)


def child_approval_tree(parts: TreeParts) -> Tree:
    child = Agent(
        "child",
        MODEL,
        CHILD_INSTRUCTIONS,
        [parts.send_report],
        providers=parts.providers,
    )
    return parent_of(parts, child)


def handoff_tree(parts: TreeParts) -> Tree:
    closer = Agent(
        "closer",
        MODEL,
        TARGET_INSTRUCTIONS,
        [parts.get_weather],
        providers=parts.providers,
    )
    return Agent(
        "parent",
        MODEL,
        PARENT_INSTRUCTIONS,
        store=parts.store,
        providers=parts.providers,
        handoffs=[closer],
        permissions=Permissions(allow=[Rule(HANDOFF_TOOL)]),
    )


def memory_tree(parts: TreeParts) -> Tree:
    if parts.memory_port is None:
        raise ValueError("the memory scenario needs a memory port")
    return Agent(
        "assistant",
        MODEL,
        REMEMBERING_INSTRUCTIONS,
        store=parts.store,
        providers=parts.providers,
        permissions=Permissions(allow=[Rule("memory_write")]),
        memory=Memory(MEMORY_NAME, parts.memory_port, embed=constant_embed),
    )


def workflow_tree(parts: TreeParts) -> Tree:
    reporter = Agent(
        "reporter",
        MODEL,
        REPORTER_INSTRUCTIONS,
        [parts.get_time],
        providers=parts.providers,
    )
    start = "/input/start"
    return Workflow(
        "forecast",
        [
            tool_step("first", parts.get_weather, input=start),
            agent_step("ask", reporter, input="/input/question"),
            branch(
                "route",
                cases=[
                    case(
                        {"type": "string"},
                        [tool_step("routed", parts.get_time, input=start)],
                        at="/input/start/city",
                    )
                ],
                default=[tool_step("fallback", parts.get_weather, input=start)],
            ),
            parallel(
                "fan",
                [
                    tool_step("fan_weather", parts.get_weather, input=start),
                    tool_step("fan_time", parts.get_time, input=start),
                ],
            ),
            for_each(
                "each",
                "/input/items",
                tool_step("item", parts.get_weather, input="/item"),
            ),
        ],
        max_concurrency=FAN_OUT_CAP,
        store=parts.store,
    )


TREES: Mapping[Scenario, Callable[[TreeParts], Tree]] = {
    "as_tool": as_tool_tree,
    "handoff": handoff_tree,
    "workflow": workflow_tree,
    "memory": memory_tree,
    "child_approval": child_approval_tree,
}


def build_tree(
    scenario: Scenario,
    store: Store,
    provider_url: str,
    executions: Path,
    park: Park | None,
    memory_port: MemoryPort | None = None,
    *,
    at_most_once: bool = False,
) -> Tree:
    get_weather, get_time, send_report = recorded_tools(
        executions, park, at_most_once=at_most_once
    )
    parts = TreeParts(
        store=store,
        providers=deterministic_providers(provider_url, asyncio.sleep),
        get_weather=get_weather,
        get_time=get_time,
        send_report=send_report,
        memory_port=memory_port,
    )
    return TREES[scenario](parts)


async def act_on_tree(
    tree: Tree, scenario: Scenario, action: TreeAction, run_id: str
) -> RunResult:
    tenant = tenant_of(scenario)
    if action == "resume":
        return await tree.resume(run_id, tenant=tenant)
    if action == "approve":
        return await tree.approve(run_id, APPROVAL_CALL_ID, tenant=tenant, actor=ACTOR)
    if isinstance(tree, Workflow):
        return await tree.run(WORKFLOW_INPUT, run_id=run_id, tenant=tenant)
    return await tree.run(AGENT_INPUT, run_id=run_id, tenant=tenant)


@asynccontextmanager
async def memory_port_of(command: TreeCommand) -> AsyncIterator[MemoryPort | None]:
    if command.scenario != "memory":
        yield None
        return
    async with postgres_memory(command.store.address) as port:
        yield ParkingMemoryPort(port, command.park_after_memory_write)


async def report_of(command: TreeCommand) -> dict[str, object]:
    executions = Path(command.executions)
    async with (
        open_store(command.store, tenant_run_cap=command.tenant_run_cap) as store,
        memory_port_of(command) as memory_port,
    ):
        tree = build_tree(
            command.scenario,
            ParkingStore(store, command.park),
            command.provider_url,
            executions,
            command.park,
            memory_port,
            at_most_once=command.at_most_once,
        )
        try:
            result = await act_on_tree(
                tree, command.scenario, command.action, command.run_id
            )
        except HawserAgentsError as error:
            return {"error": type(error).__name__}
    return {
        "status": result.status,
        "output": result.output,
        "children": [child.status for child in result.children],
    }


if __name__ == "__main__":
    print(json.dumps(asyncio.run(report_of(TreeCommand.from_json(sys.argv[1])))))
