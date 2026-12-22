import json
import logging
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager

from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from opentelemetry.trace import Tracer

from hawser_agents import Clock

NOW_MS = 1_765_362_000_000
LOGGER_NAME = "hawser_agents"

Sleep = Callable[[float], Awaitable[None]]


async def instant(delay_s: float) -> None:
    return None


def deterministic_clock(sleep: Sleep = instant, random_u32: int = 0) -> Clock:
    return Clock(now_ms=lambda: NOW_MS, sleep=sleep, random_u32=lambda: random_u32)


DETERMINISTIC_CLOCK = deterministic_clock()


def recording_tracer() -> tuple[Tracer, InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider.get_tracer("hawser_agents.tests"), exporter


def span_text(span: ReadableSpan) -> str:
    attributes = dict(span.attributes or {})
    return json.dumps({"name": span.name, "attributes": attributes}, default=str)


def log_text(record: logging.LogRecord) -> str:
    return json.dumps(record.__dict__, default=str) + record.getMessage()


def record_event(record: logging.LogRecord) -> str:
    fields: Mapping[str, object] = record.__dict__
    return str(fields["event"])


class _Collector(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.format(record)
        self.records.append(record)


@contextmanager
def captured_logs() -> Iterator[Sequence[logging.LogRecord]]:
    logger = logging.getLogger(LOGGER_NAME)
    collector = _Collector()
    previous_level = logger.level
    logger.addHandler(collector)
    logger.setLevel(logging.DEBUG)
    try:
        yield collector.records
    finally:
        logger.removeHandler(collector)
        logger.setLevel(previous_level)
