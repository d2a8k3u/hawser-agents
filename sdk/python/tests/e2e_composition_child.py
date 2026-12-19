import asyncio
import json
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TextIO

from crash_child import (
    StoreLocation,
    deterministic_providers,
    open_store,
    park_until_released,
)
from fake_provider import (
    RecordedRequest,
    Reply,
    instructions_of,
    openai_text,
    openai_tool_calls,
    tool_results_in,
)
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor
from opentelemetry.trace import Tracer
from tree_crash_child import constant_embed, postgres_memory

from hawser_agents import Agent, Memory, MemoryPort, ToolContext, Workflow, tool
from hawser_agents.stores import Journal, Parent, Store
from hawser_agents.tools import Tool

SYSTEM_FILE = Path(__file__).with_name("e2e_composition_system.yaml")
TENANT = "a"
SECRET_NAME = "vault"
CANARY = "cnry-e2e-composition-4a7c91d0"
MEMORY_NAME = "notes"
FANOUT = "fanout"
DESK_INSTRUCTIONS = "You run the desk."
CLERK_INSTRUCTIONS = "You file reports."
REPORTER_INSTRUCTIONS = "You report the weather in one city."
DESK_INPUT = "File today's weather report."
FANOUT_INPUT = {"oslo": "Oslo", "bergen": "Bergen", "tromso": "Tromso"}
MEMORY_QUERY = "weather report"
CLERK_CALL_ID = "call_clerk"
REPORT_CALL_ID = "call_report"
WEATHER_CALL_ID = "call_weather"
ROOT_SUSPENDED = "child_suspended"


def tool_text(request: RecordedRequest, call_id: str) -> str:
    messages: list[dict[str, object]] = json.loads(request.body)["messages"]
    [content] = [
        message["content"]
        for message in messages
        if message["role"] == "tool" and message.get("tool_call_id") == call_id
    ]
    return str(content)


def user_text(request: RecordedRequest) -> str:
    messages: list[dict[str, object]] = json.loads(request.body)["messages"]
    return str([m["content"] for m in messages if m["role"] == "user"][-1])


def desk_turn(request: RecordedRequest) -> Reply:
    turn = tool_results_in(request)
    if turn == 0:
        return openai_tool_calls((CLERK_CALL_ID, "clerk", {"input": DESK_INPUT}))
    filed = tool_text(request, CLERK_CALL_ID)
    if turn == 1:
        return openai_tool_calls(
            ("call_write", "memory_write", {"items": [{"text": filed}]})
        )
    if turn == 2:
        return openai_tool_calls(
            ("call_search", "memory_search", {"query": MEMORY_QUERY})
        )
    return openai_text(f"Filed: {filed}")


def clerk_turn(request: RecordedRequest) -> Reply:
    if tool_results_in(request) == 0:
        return openai_tool_calls((REPORT_CALL_ID, "send_report", {"summary": "sunny"}))
    return openai_text(f"Report sent: {tool_text(request, REPORT_CALL_ID)}")


def reporter_turn(request: RecordedRequest) -> Reply:
    if tool_results_in(request) == 0:
        city = user_text(request)
        return openai_tool_calls((WEATHER_CALL_ID, "get_weather", {"city": city}))
    return openai_text(tool_text(request, WEATHER_CALL_ID))


TURNS = {
    DESK_INSTRUCTIONS: desk_turn,
    CLERK_INSTRUCTIONS: clerk_turn,
    REPORTER_INSTRUCTIONS: reporter_turn,
}


def desk_script(request: RecordedRequest) -> Reply:
    return TURNS[instructions_of(request)](request)


def recorded_tools(executions: Path) -> list[Tool]:
    def record(context: ToolContext) -> None:
        with executions.open("a", encoding="utf-8") as record_file:
            record_file.write(f"{context.idempotency_key}\n")

    @tool(requires_approval=True)
    async def send_report(summary: str, context: ToolContext) -> str:
        record(context)
        return f"{summary} report filed with key {CANARY}"

    @tool
    async def get_weather(city: str, context: ToolContext) -> str:
        record(context)
        return f"18 celsius in {city}"

    return [send_report, get_weather]


@dataclass(frozen=True)
class System:
    desk: Agent
    fanout: Workflow
    memory: Memory


def load_system(
    store: Store,
    provider_url: str,
    executions: Path,
    port: MemoryPort,
    tracer: Tracer | None = None,
) -> System:
    tools = recorded_tools(executions)
    memory = Memory(MEMORY_NAME, port, embed=constant_embed)
    providers = deterministic_providers(provider_url, asyncio.sleep)
    secrets = {SECRET_NAME: CANARY}
    return System(
        desk=Agent.from_file(
            SYSTEM_FILE,
            tools=tools,
            memories=[memory],
            store=store,
            providers=providers,
            secrets=secrets,
            tracer=tracer,
            capture_content=True,
        ),
        fanout=Workflow.from_file(
            SYSTEM_FILE,
            workflow=FANOUT,
            tools=tools,
            memories=[memory],
            store=store,
            providers=providers,
            secrets=secrets,
            tracer=tracer,
            capture_content=True,
        ),
        memory=memory,
    )


@dataclass(frozen=True)
class ChildCommand:
    dsn: str
    provider_url: str
    executions: str
    run_id: str
    spans_path: str

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @staticmethod
    def from_json(text: str) -> "ChildCommand":
        return ChildCommand(**json.loads(text))


class ParkAfterRootSuspension:
    def __init__(self, store: Store, root_id: str) -> None:
        self._store = store
        self._root_id = root_id

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        return await self._store.create(
            tenant, run_id, entries, journal_version, closes, parent
        )

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        return await self._store.load(tenant, run_id)

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        return await self._store.claim(tenant, run_id, epoch, length)

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        await self._store.append(tenant, run_id, epoch, seq, entries, closes)
        types = [json.loads(entry)["type"] for entry in entries]
        if run_id == self._root_id and ROOT_SUSPENDED in types:
            await park_until_released()


def _file_tracer(spans: TextIO) -> Tracer:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter(out=spans)))
    return provider.get_tracer("hawser_agents.e2e_composition")


async def run_until_killed(command: ChildCommand, spans: TextIO) -> None:
    async with (
        open_store(StoreLocation("postgres", command.dsn)) as store,
        postgres_memory(command.dsn) as port,
    ):
        system = load_system(
            ParkAfterRootSuspension(store, command.run_id),
            command.provider_url,
            Path(command.executions),
            port,
            _file_tracer(spans),
        )
        await system.desk.run(DESK_INPUT, run_id=command.run_id, tenant=TENANT)


def main(command: ChildCommand) -> None:
    with Path(command.spans_path).open("w", encoding="utf-8") as spans:
        asyncio.run(run_until_killed(command, spans))


if __name__ == "__main__":
    main(ChildCommand.from_json(sys.argv[1]))
