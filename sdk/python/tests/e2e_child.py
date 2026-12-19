import asyncio
import json
import logging
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TextIO

from crash_child import StoreLocation, open_store, park_until_released
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor
from opentelemetry.trace import Tracer
from tracing_harness import DETERMINISTIC_CLOCK, LOGGER_NAME, log_text

from hawser_agents import (
    Agent,
    Done,
    McpHttp,
    McpToolSettings,
    ProviderConfig,
    Providers,
    Restart,
    StepEnd,
    StreamEvent,
    TextDelta,
    tool,
)
from hawser_agents.stores import Journal, Parent, Store

AGENT_FILE = Path(__file__).with_name("e2e_agent.yaml")
API_KEY = "sk-e2e-provider-key"
MCP_SERVER = "srv"
LOOKUP_TOOL = "lookup"
SECRET_NAME = "canary"
CANARY = "cnry-e2e-7f3b9d41"
USER_INPUT = "Where is order 7?"
TENANT = "a"
APPROVAL_ENTRY = "approval_requested"

EventDoc = dict[str, object]


@dataclass(frozen=True)
class ChildCommand:
    dsn: str
    provider_url: str
    mcp_url: str
    run_id: str
    events_path: str
    spans_path: str
    logs_path: str

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @staticmethod
    def from_json(text: str) -> "ChildCommand":
        return ChildCommand(**json.loads(text))


@tool
def notes(text: str) -> str:
    return text


def build_agent(
    store: Store, provider_url: str, mcp_url: str, tracer: Tracer | None = None
) -> Agent:
    config = ProviderConfig(base_url=provider_url, api_key=API_KEY)
    lookup_needs_approval = {LOOKUP_TOOL: McpToolSettings(requires_approval=True)}
    return Agent.from_file(
        AGENT_FILE,
        tools=[notes],
        mcp=[McpHttp(MCP_SERVER, mcp_url, tools=lookup_needs_approval)],
        store=store,
        providers=Providers(gemini=config, anthropic=config, clock=DETERMINISTIC_CLOCK),
        secrets={SECRET_NAME: CANARY},
        tracer=tracer,
        capture_content=True,
    )


def event_doc(event: StreamEvent) -> EventDoc:
    if isinstance(event, TextDelta):
        return {"delta": event.text}
    if isinstance(event, Restart):
        return {"restart": event.reason}
    if isinstance(event, StepEnd):
        return {"step_end": True}
    if isinstance(event, Done):
        return {"done": event.result.status}
    raise TypeError(f"unknown stream event {event!r}")


class ParkAfterSuspension:
    def __init__(self, store: Store) -> None:
        self._store = store

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        epoch = await self._store.create(
            tenant, run_id, entries, journal_version, closes, parent
        )
        await self._park_if_suspended(entries)
        return epoch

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
        await self._park_if_suspended(entries)

    async def _park_if_suspended(self, entries: Sequence[str]) -> None:
        if any(json.loads(entry)["type"] == APPROVAL_ENTRY for entry in entries):
            await park_until_released()


class _RecordFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return log_text(record)


def _file_tracer(spans: TextIO) -> Tracer:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter(out=spans)))
    return provider.get_tracer("hawser_agents.e2e")


def _log_to(path: Path) -> None:
    handler = logging.FileHandler(path, encoding="utf-8")
    handler.setFormatter(_RecordFormatter())
    logger = logging.getLogger(LOGGER_NAME)
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)


async def stream_until_killed(
    command: ChildCommand, spans: TextIO, events: TextIO
) -> None:
    async with open_store(StoreLocation("postgres", command.dsn)) as store:
        agent = build_agent(
            ParkAfterSuspension(store),
            command.provider_url,
            command.mcp_url,
            _file_tracer(spans),
        )
        try:
            async for event in agent.stream(
                USER_INPUT, run_id=command.run_id, tenant=TENANT
            ):
                events.write(json.dumps(event_doc(event)) + "\n")
                events.flush()
        finally:
            await agent.aclose()


def main(command: ChildCommand) -> None:
    _log_to(Path(command.logs_path))
    with (
        Path(command.spans_path).open("w", encoding="utf-8") as spans,
        Path(command.events_path).open("w", encoding="utf-8") as events,
    ):
        asyncio.run(stream_until_killed(command, spans, events))


if __name__ == "__main__":
    main(ChildCommand.from_json(sys.argv[1]))
