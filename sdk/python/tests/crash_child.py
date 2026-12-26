import asyncio
import itertools
import json
import os
import select
import subprocess
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal, Protocol, TypeVar

import asyncpg
from opentelemetry.trace import Tracer
from tracing_harness import Sleep, deterministic_clock

from hawser_agents import (
    Agent,
    HawserAgentsError,
    PostgresStore,
    ProviderConfig,
    Providers,
    Retry,
    RunResult,
    SQLiteStore,
    ToolContext,
    tool,
)
from hawser_agents.stores import Journal, Parent, Store
from hawser_agents.tools import Tool

API_KEY = "sk-test-crash-child"
MODEL = "gpt-5.5"
USER_INPUT = "Report the weather and the time in Oslo."
DENIAL_REASON = "not this week"
PARKED = "parked"
PARK_TIMEOUT_S = 60
KILL_TIMEOUT_S = 60
DEFAULT_RETRY = Retry()

StoreKind = Literal["sqlite", "postgres"]
ParkPoint = Literal["before_write", "after_write", "before_claim", "tool"]
Action = Literal["run", "resume", "approve", "deny"]
Written = TypeVar("Written")
Child = subprocess.Popen[str]
SchemaStore = SQLiteStore | PostgresStore


class JsonCommand(Protocol):
    def to_json(self) -> str: ...


@dataclass(frozen=True)
class StoreLocation:
    kind: StoreKind
    address: str


@dataclass(frozen=True)
class Park:
    at: ParkPoint
    index: int = 0


@dataclass(frozen=True)
class Command:
    store: StoreLocation
    provider_url: str
    executions: str
    run_id: str
    action: Action
    call_id: str = ""
    park: Park | None = None

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @staticmethod
    def from_json(text: str) -> "Command":
        fields = json.loads(text)
        park = fields.pop("park")
        store = StoreLocation(**fields.pop("store"))
        return Command(
            store=store, park=None if park is None else Park(**park), **fields
        )


async def park_until_released() -> None:
    print(PARKED, flush=True)
    await asyncio.to_thread(sys.stdin.readline)


def await_parked(child: Child) -> None:
    assert child.stdout is not None
    readable, _, _ = select.select([child.stdout], [], [], PARK_TIMEOUT_S)
    assert readable, "the child never reached its park point"
    assert child.stdout.readline().strip() == PARKED


def release(child: Child) -> None:
    assert child.stdin is not None
    child.stdin.write("\n")
    child.stdin.flush()


def kill(child: Child) -> None:
    child.kill()
    child.wait(timeout=KILL_TIMEOUT_S)


@contextmanager
def spawned_children(script: Path) -> Iterator[Callable[[JsonCommand], Child]]:
    spawned: list[Child] = []

    def spawn_child(command: JsonCommand) -> Child:
        child = subprocess.Popen(
            [sys.executable, str(script), command.to_json()],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
        )
        spawned.append(child)
        return child

    try:
        yield spawn_child
    finally:
        for child in spawned:
            kill(child)
            for pipe in (child.stdin, child.stdout):
                if pipe is not None:
                    pipe.close()


class ParkingStore:
    def __init__(self, store: Store, park: Park | None) -> None:
        self._store = store
        self._park = park
        self._writes = itertools.count()

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        return await self._write(
            lambda: self._store.create(
                tenant, run_id, entries, journal_version, closes, parent
            )
        )

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        return await self._store.load(tenant, run_id)

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        await self._park_at(Park("before_claim"))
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
        await self._write(
            lambda: self._store.append(tenant, run_id, epoch, seq, entries, closes)
        )

    async def _write(self, write: Callable[[], Awaitable[Written]]) -> Written:
        index = next(self._writes)
        await self._park_at(Park("before_write", index))
        written = await write()
        await self._park_at(Park("after_write", index))
        return written

    async def _park_at(self, point: Park) -> None:
        if self._park == point:
            self._park = None
            await park_until_released()


def executed_keys(executions: Path) -> list[str]:
    if not executions.exists():
        return []
    return executions.read_text().splitlines()


def recorded_tools(
    executions: Path, park: Park | None = None, *, at_most_once: bool = False
) -> tuple[Tool, ...]:
    started = itertools.count()

    async def record(context: ToolContext) -> None:
        with executions.open("a") as record_file:
            record_file.write(f"{context.idempotency_key}\n")
        if park == Park("tool", next(started)):
            await park_until_released()

    @tool(at_most_once=at_most_once)
    async def get_weather(city: str, context: ToolContext) -> str:
        await record(context)
        return f"18 celsius in {city}"

    @tool(at_most_once=at_most_once)
    async def get_time(city: str, context: ToolContext) -> str:
        await record(context)
        return f"12:00 in {city}"

    @tool(requires_approval=True, at_most_once=at_most_once)
    async def send_report(summary: str, context: ToolContext) -> str:
        await record(context)
        return f"sent: {summary}"

    return get_weather, get_time, send_report


def deterministic_providers(provider_url: str, sleep: Sleep) -> Providers:
    config = ProviderConfig(base_url=provider_url, api_key=API_KEY)
    return Providers(openai=config, anthropic=config, clock=deterministic_clock(sleep))


def build_agent(
    store: Store,
    provider_url: str,
    tools: Sequence[Tool],
    *,
    sleep: Sleep = asyncio.sleep,
    fallback: Sequence[str] = (),
    retry: Retry = DEFAULT_RETRY,
    tracer: Tracer | None = None,
) -> Agent:
    return Agent(
        "assistant",
        MODEL,
        tools=tools,
        fallback=fallback,
        retry=retry,
        store=store,
        providers=deterministic_providers(provider_url, sleep),
        tracer=tracer,
    )


@asynccontextmanager
async def open_schema_store(
    location: StoreLocation, *, tenant_run_cap: int | None = None
) -> AsyncIterator[SchemaStore]:
    if location.kind == "sqlite":
        sqlite_store = SQLiteStore(location.address, tenant_run_cap=tenant_run_cap)
        try:
            yield sqlite_store
        finally:
            await sqlite_store.close()
        return
    pool = await asyncpg.create_pool(location.address, min_size=1, max_size=2)
    try:
        yield PostgresStore(pool, tenant_run_cap=tenant_run_cap)
    finally:
        await pool.close()


@asynccontextmanager
async def open_store(
    location: StoreLocation, *, tenant_run_cap: int | None = None
) -> AsyncIterator[SchemaStore]:
    async with open_schema_store(location, tenant_run_cap=tenant_run_cap) as store:
        if isinstance(store, PostgresStore):
            await store.create_schema()
        yield store


async def act(agent: Agent, action: Action, run_id: str, call_id: str) -> RunResult:
    if action == "run":
        return await agent.run(USER_INPUT, run_id=run_id)
    if action == "resume":
        return await agent.resume(run_id)
    if action == "approve":
        return await agent.approve(run_id, call_id)
    return await agent.deny(run_id, call_id, DENIAL_REASON)


async def report_of(command: Command) -> dict[str, object]:
    tools = recorded_tools(Path(command.executions), command.park)
    async with open_store(command.store) as store:
        parking_store = ParkingStore(store, command.park)
        agent = build_agent(parking_store, command.provider_url, tools)
        try:
            result = await act(agent, command.action, command.run_id, command.call_id)
        except HawserAgentsError as error:
            return {"error": type(error).__name__}
    return {
        "status": result.status,
        "output": result.output,
        "pending": [approval.call_id for approval in result.pending_approvals],
    }


if __name__ == "__main__":
    print(json.dumps(asyncio.run(report_of(Command.from_json(sys.argv[1])))))
