import asyncio
import re
from collections import deque
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Literal

from hawser_agents.core import Event, doc_count, doc_string
from hawser_agents.result import RunResult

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
class TextDelta:
    text: str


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
MODEL_CALLED = "model_called"
MODEL_FAILED = "model_failed"
MODEL_RESPONDED = "model_responded"
STEP_END_EVENTS = frozenset(
    {"tool_called", "approval_requested", "tool_denied", MODEL_CALLED}
)


class StreamBuffer:
    def __init__(self, capacity: int) -> None:
        self._capacity = capacity
        self._events: deque[StreamEvent] = deque()
        self._closed = False
        self._room = asyncio.Event()
        self._ready = asyncio.Event()

    async def wait_for_room(self) -> None:
        await self._wait_until(self.has_room)

    async def put(self, event: StreamEvent) -> None:
        await self._wait_until(self._is_read)
        self._append(event)

    def put_now(self, event: StreamEvent) -> None:
        self._append(event)

    def overflow(self, event: StreamEvent) -> None:
        events = self._events
        if events and isinstance(event, TextDelta):
            last = events[-1]
            if isinstance(last, TextDelta):
                events[-1] = TextDelta(last.text + event.text)
                return
        self._append(event)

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

    async def get(self) -> StreamEvent | None:
        while not self._events:
            if self._closed:
                return None
            self._ready.clear()
            await self._ready.wait()
        event = self._events.popleft()
        self._room.set()
        return event

    def _append(self, event: StreamEvent) -> None:
        self._events.append(event)
        self._ready.set()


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


class StreamPacer:
    def __init__(
        self, buffer: StreamBuffer, budget_s: float, on_spent: Callable[[], None]
    ) -> None:
        self._buffer = buffer
        self._left_s = budget_s
        self._on_spent = on_spent
        self._spent = False

    async def emit(self, event: StreamEvent, pause: ReadPause) -> None:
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


def doc_stream_events(delta: str | None, events: Sequence[Event]) -> list[StreamEvent]:
    stream_events: list[StreamEvent] = []
    if delta:
        stream_events.append(TextDelta(delta))
    failed = False
    responded = False
    for event in events:
        event_type = doc_string(event.get("type"), "event.type")
        if event_type == MODEL_FAILED:
            failed = True
        elif event_type == MODEL_CALLED and failed:
            attempt = doc_count(event.get("attempt"), "model_called.attempt")
            stream_events.append(Restart("retry" if attempt > 0 else "fallback"))
            failed = False
        elif event_type == MODEL_RESPONDED:
            responded = True
        elif responded and event_type in STEP_END_EVENTS:
            stream_events.append(StepEnd())
            responded = False
    return stream_events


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
