import asyncio
import re
from collections import deque
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Generic, Literal, TypeVar, overload

from hawser_agents.core import Doc, Event, doc_count, doc_string
from hawser_agents.result import RunResult
from hawser_agents.stream_items import (
    StreamItem,
    TextDelta,
    ToolCallDelta,
    ToolCallEnd,
    ToolCallStart,
)

MAX_STREAM_BATCH_EVENTS = 256
MAX_STREAM_BATCH_BYTES = 1024 * 1024
MAX_SSE_EVENT_BYTES = MAX_STREAM_BATCH_BYTES
DEFAULT_SSE_EVENT = "message"
CR = ord("\r")
LF = ord("\n")
LINE_BREAK = re.compile(rb"[\r\n]")
COMMENT_PREFIX = ":"
FIELD_SEPARATOR = ":"
VALUE_PADDING = " "


RestartReason = Literal["retry", "fallback"]


@dataclass(frozen=True)
class Restart:
    reason: RestartReason


@dataclass(frozen=True)
class StepEnd:
    pass


@dataclass(frozen=True)
class Done:
    result: RunResult


StreamEvent = TextDelta | Restart | StepEnd | Done
ChildStreamEvent = (
    TextDelta | ToolCallStart | ToolCallDelta | ToolCallEnd | StepEnd | Restart
)


@dataclass(frozen=True)
class ChildEvent:
    path: tuple[str, ...]
    run_id: str
    event: ChildStreamEvent


RunEvent = ChildStreamEvent | Done | ChildEvent
BufferedEvent = TypeVar("BufferedEvent", StreamEvent, RunEvent)
MODEL_CALLED = "model_called"
MODEL_FAILED = "model_failed"
MODEL_RESPONDED = "model_responded"
STEP_END_EVENTS = frozenset(
    {"tool_called", "child_started", "approval_requested", "tool_denied", MODEL_CALLED}
)


def stream_events_of(doc: Doc) -> list[StreamEvent]:
    return doc_stream_events(doc_text(doc.stream), doc.events)


def run_events_of(doc: Doc) -> list[ChildStreamEvent]:
    return doc_run_events(doc.stream, doc.events)


class StreamBuffer(Generic[BufferedEvent]):
    @overload
    def __init__(self: "StreamBuffer[StreamEvent]", capacity: int) -> None: ...

    @overload
    def __init__(
        self, capacity: int, *, project: Callable[[Doc], Sequence[BufferedEvent]]
    ) -> None: ...

    def __init__(
        self,
        capacity: int,
        *,
        project: Callable[[Doc], Sequence[BufferedEvent]] = stream_events_of,
    ) -> None:
        self._capacity = capacity
        self._project: Callable[[Doc], Sequence[BufferedEvent]] = project
        self._events: deque[BufferedEvent] = deque()
        self._closed = False
        self._room = asyncio.Event()
        self._ready = asyncio.Event()

    def pacer(
        self, budget_s: float, on_spent: Callable[[], None]
    ) -> "StreamPacer[BufferedEvent]":
        return StreamPacer(self, self._project, budget_s, on_spent)

    async def put_doc(self, doc: Doc) -> None:
        for event in self._project(doc):
            await self.put(event)

    async def wait_for_room(self) -> None:
        await self._wait_until(self.has_room)

    async def put(self, event: BufferedEvent) -> None:
        await self._wait_until(self._is_read)
        self._append(event)

    def put_now(self, event: BufferedEvent) -> None:
        self._append(event)

    def overflow(self, event: BufferedEvent) -> None:
        events = self._events
        joined = _joined(events[-1], event) if events else None
        if joined is None:
            self._append(event)
            return
        events[-1] = joined

    def has_room(self) -> bool:
        return len(self._events) < self._capacity

    def _is_read(self) -> bool:
        return not self._events

    async def _wait_until(self, ready: Callable[[], bool]) -> None:
        while not ready():
            self._room.clear()
            await self._room.wait()

    def close(self) -> None:
        self._closed = True
        self._ready.set()

    async def get(self) -> BufferedEvent | None:
        while not self._events:
            if self._closed:
                return None
            self._ready.clear()
            await self._ready.wait()
        event = self._events.popleft()
        self._room.set()
        return event

    def _append(self, event: BufferedEvent) -> None:
        self._events.append(event)
        self._ready.set()


Joinable = TypeVar("Joinable", StreamEvent, ChildStreamEvent, RunEvent)


def _joined(last: Joinable, event: Joinable) -> Joinable | None:
    if type(event) is TextDelta and type(last) is TextDelta:
        return TextDelta(last.text + event.text)
    if (
        type(event) is ToolCallDelta
        and type(last) is ToolCallDelta
        and last.index == event.index
    ):
        return ToolCallDelta(event.index, last.arguments + event.arguments)
    if (
        type(event) is ChildEvent
        and type(last) is ChildEvent
        and (last.path, last.run_id) == (event.path, event.run_id)
    ):
        inner = _joined(last.event, event.event)
        return None if inner is None else ChildEvent(event.path, event.run_id, inner)
    return None


class ReadPause:
    def __init__(self, scope: asyncio.Timeout) -> None:
        self._scope = scope

    @asynccontextmanager
    async def holding(self, max_pause_s: float) -> AsyncIterator[None]:
        scope = self._scope
        deadline_at = scope.when()
        if deadline_at is None:
            raise RuntimeError("a paused read needs a deadline")
        loop = asyncio.get_running_loop()
        provider_left_s = deadline_at - loop.time()
        scope.reschedule(deadline_at + max_pause_s)
        try:
            yield
        finally:
            if not scope.expired():
                scope.reschedule(loop.time() + provider_left_s)


class StreamPacer(Generic[BufferedEvent]):
    def __init__(
        self,
        buffer: StreamBuffer[BufferedEvent],
        project: Callable[[Doc], Sequence[BufferedEvent]],
        budget_s: float,
        on_spent: Callable[[], None],
    ) -> None:
        self._buffer: StreamBuffer[BufferedEvent] = buffer
        self._project: Callable[[Doc], Sequence[BufferedEvent]] = project
        self._left_s = budget_s
        self._on_spent = on_spent
        self._spent = False

    async def emit_doc(self, doc: Doc, pause: ReadPause) -> None:
        for event in self._project(doc):
            await self.emit(event, pause)

    async def emit(self, event: BufferedEvent, pause: ReadPause) -> None:
        if self._spent:
            self._buffer.overflow(event)
            return
        if self._buffer.has_room():
            self._buffer.put_now(event)
            return
        loop = asyncio.get_running_loop()
        waited_from = loop.time()
        left_s = max(self._left_s, 0)
        try:
            async with pause.holding(left_s), asyncio.timeout(left_s):
                await self._buffer.wait_for_room()
        except TimeoutError:
            self._spent = True
            self._on_spent()
            self._buffer.overflow(event)
            return
        self._left_s -= loop.time() - waited_from
        self._buffer.put_now(event)


DocPacer = StreamPacer[StreamEvent] | StreamPacer[RunEvent]


@dataclass(frozen=True)
class ChildRunStream:
    buffer: StreamBuffer[RunEvent]
    path: tuple[str, ...]
    run_id: str

    def project(self, doc: Doc) -> list[ChildEvent]:
        return [
            ChildEvent(self.path, self.run_id, event) for event in run_events_of(doc)
        ]

    async def put_doc(self, doc: Doc) -> None:
        for event in self.project(doc):
            await self.buffer.put(event)

    def pacer(
        self, budget_s: float, on_spent: Callable[[], None]
    ) -> StreamPacer[RunEvent]:
        return StreamPacer(self.buffer, self.project, budget_s, on_spent)


@dataclass(frozen=True)
class ChildSink:
    buffer: StreamBuffer[RunEvent]
    path: tuple[str, ...] = ()

    def under(self, agent: str) -> "ChildSink":
        return ChildSink(self.buffer, (*self.path, agent))

    def run_stream(self, run_id: str) -> ChildRunStream:
        return ChildRunStream(self.buffer, self.path, run_id)


DocStream = StreamBuffer[StreamEvent] | StreamBuffer[RunEvent] | ChildRunStream


def doc_text(items: Sequence[StreamItem]) -> str:
    return "".join(item.text for item in items if isinstance(item, TextDelta))


def doc_stream_events(delta: str | None, events: Sequence[Event]) -> list[StreamEvent]:
    text: list[StreamEvent] = [TextDelta(delta)] if delta else []
    return [*text, *_boundary_events(events)]


def doc_run_events(
    items: Sequence[StreamItem], events: Sequence[Event]
) -> list[ChildStreamEvent]:
    return [*items, *_boundary_events(events)]


def _boundary_events(events: Sequence[Event]) -> list[Restart | StepEnd]:
    boundaries: list[Restart | StepEnd] = []
    failed = False
    responded = False
    for event in events:
        event_type = doc_string(event.get("type"), "event.type")
        if event_type == MODEL_FAILED:
            failed = True
        elif event_type == MODEL_CALLED and failed:
            attempt = doc_count(event.get("attempt"), "model_called.attempt")
            boundaries.append(Restart("retry" if attempt > 0 else "fallback"))
            failed = False
        elif event_type == MODEL_RESPONDED:
            responded = True
        elif responded and event_type in STEP_END_EVENTS:
            boundaries.append(StepEnd())
            responded = False
    return boundaries


class SseTooLarge(Exception):
    pass


@dataclass(frozen=True)
class SseEvent:
    event: str
    data: str

    @property
    def size(self) -> int:
        return len(self.event.encode()) + len(self.data.encode())


class SseFramer:
    def __init__(self) -> None:
        self._buffer = bytearray()
        self._after_cr = False
        self._event = ""
        self._data: list[str] = []
        self._event_bytes = 0

    def feed(self, chunk: bytes) -> list[SseEvent]:
        buffer = self._buffer
        buffer += chunk
        events: list[SseEvent] = []
        start = 0
        while True:
            if self._after_cr and start < len(buffer):
                if buffer[start] == LF:
                    start += 1
                self._after_cr = False
            line_break = LINE_BREAK.search(buffer, start)
            if line_break is None:
                break
            end = line_break.start()
            self._after_cr = buffer[end] == CR
            event = self._line(bytes(buffer[start:end]))
            start = end + 1
            if event is not None:
                events.append(event)
        del buffer[:start]
        if self._event_bytes + len(buffer) > MAX_SSE_EVENT_BYTES:
            raise SseTooLarge
        return events

    def _line(self, line: bytes) -> SseEvent | None:
        if not line:
            return self._dispatch()
        self._event_bytes += len(line)
        text = line.decode("utf-8", errors="replace")
        if text.startswith(COMMENT_PREFIX):
            return None
        field, separator, value = text.partition(FIELD_SEPARATOR)
        if separator and value.startswith(VALUE_PADDING):
            value = value[len(VALUE_PADDING) :]
        if field == "event":
            self._event = value
        elif field == "data":
            self._data.append(value)
        return None

    def _dispatch(self) -> SseEvent | None:
        event = self._event or DEFAULT_SSE_EVENT
        data = self._data
        self._event = ""
        self._data = []
        self._event_bytes = 0
        if not data:
            return None
        return SseEvent(event, "\n".join(data))


def stream_batches(events: Sequence[SseEvent]) -> list[list[SseEvent]]:
    batches: list[list[SseEvent]] = []
    batch: list[SseEvent] = []
    batch_bytes = 0
    for event in events:
        event_bytes = event.size
        if event_bytes > MAX_STREAM_BATCH_BYTES:
            raise SseTooLarge
        if batch and (
            len(batch) == MAX_STREAM_BATCH_EVENTS
            or batch_bytes + event_bytes > MAX_STREAM_BATCH_BYTES
        ):
            batches.append(batch)
            batch = []
            batch_bytes = 0
        batch.append(event)
        batch_bytes += event_bytes
    if batch:
        batches.append(batch)
    return batches
