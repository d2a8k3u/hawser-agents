import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

from hawser_agents import _native
from hawser_agents.errors import CoreDefect, InvalidTenant

Effect = Mapping[str, object]
Event = Mapping[str, object]
JOURNAL_V1 = 1
JOURNAL_V2 = 2
INVALID_INPUT = "invalid_input"
AGENT_CYCLE = "agent_cycle"
INVALID_WORKFLOW = "invalid_workflow"
WORKFLOW_KEY = "workflow"


class NativeRun(Protocol):
    def handle(self, input: str) -> str: ...


class CoreRejected(Exception):
    def __init__(self, kind: str, message: str) -> None:
        super().__init__(f"{kind}: {message}")
        self.kind = kind
        self.message = message


@dataclass(frozen=True)
class Doc:
    status: str
    entries: tuple[str, ...]
    effects: tuple[Effect, ...]
    events: tuple[Event, ...]
    providers: tuple[str, ...]
    result: Mapping[str, object] | None
    delta: str | None = None


class CoreRun:
    def __init__(self, native: NativeRun | None = None) -> None:
        self._native = native if native is not None else _native.Run()
        self._panicked = False

    def start(self, doc: Mapping[str, object]) -> Doc:
        return self._handle({**doc, "type": "start"})

    def resume(self, journal: Sequence[str], session: Mapping[str, object]) -> Doc:
        return self._handle(
            {
                "type": "resume",
                "v": JOURNAL_V1,
                "journal": list(journal),
                "session": session,
            }
        )

    def replay(self, journal: Sequence[str]) -> Doc:
        return self._handle({"type": "resume", "journal": list(journal)})

    def submit(self, input: Mapping[str, object]) -> Doc:
        return self._handle(input)

    def _handle(self, input: Mapping[str, object]) -> Doc:
        if self._panicked:
            raise CoreDefect("core run is unusable after a panic")
        try:
            output = self._native.handle(_json_text(input))
        except _native.PanicException as panic:
            self._panicked = True
            raise CoreDefect("core panicked") from panic
        return parse_doc(output)


def call_json(input: Mapping[str, object]) -> Mapping[str, object]:
    try:
        output = _native.call_json(_json_text(input).encode())
    except _native.PanicException as panic:
        raise CoreDefect("core panicked") from panic
    return _ok_of(output)


def check_input(
    call: Mapping[str, object], invalid: type[Exception] = ValueError
) -> None:
    try:
        call_json(call)
    except CoreRejected as rejected:
        if rejected.kind != INVALID_INPUT:
            raise rejected_runner_input(rejected) from rejected
        raise invalid(rejected.message) from rejected


def check_tenant(tenant: str) -> None:
    check_input({"type": "check_tenant", "tenant": tenant}, InvalidTenant)


def rejected_runner_input(rejected: CoreRejected) -> CoreDefect:
    return CoreDefect(f"core rejected a runner input: {rejected}")


def _json_text(input: Mapping[str, object]) -> str:
    return json.dumps(input, ensure_ascii=False, allow_nan=False)


def _ok_of(output: str) -> dict[str, object]:
    parsed = doc_object(json.loads(output), "doc")
    if "error" in parsed:
        error = doc_object(parsed["error"], "doc.error")
        raise CoreRejected(
            doc_string(error.get("kind"), "doc.error.kind"),
            doc_string(error.get("message"), "doc.error.message"),
        )
    return doc_object(parsed.get("ok"), "doc.ok")


def parse_doc(output: str) -> Doc:
    ok = _ok_of(output)
    result = ok.get("result")
    delta = ok.get("delta")
    return Doc(
        status=doc_string(ok.get("status"), "doc.ok.status"),
        entries=tuple(
            doc_string(entry, "doc.ok.entries[]")
            for entry in doc_array(ok.get("entries"), "doc.ok.entries")
        ),
        effects=tuple(
            doc_object(effect, "doc.ok.effects[]")
            for effect in doc_array(ok.get("effects"), "doc.ok.effects")
        ),
        events=tuple(
            doc_object(event, "doc.ok.events[]")
            for event in doc_array(ok.get("events", []), "doc.ok.events")
        ),
        providers=tuple(
            doc_string(provider, "doc.ok.providers[]")
            for provider in doc_array(ok.get("providers", []), "doc.ok.providers")
        ),
        result=None if result is None else doc_object(result, "doc.ok.result"),
        delta=None if delta is None else doc_string(delta, "doc.ok.delta"),
    )


def journaled_agent(run_started: str) -> dict[str, object]:
    entry = doc_object(json.loads(run_started), "run_started")
    return doc_object(entry.get("agent"), "run_started.agent")


def journaled_node(run_started: str) -> dict[str, object]:
    entry = doc_object(json.loads(run_started), "run_started")
    if WORKFLOW_KEY in entry:
        return entry
    return doc_object(entry.get("agent"), "run_started.agent")


def _malformed(at: str, expected: str) -> CoreDefect:
    return CoreDefect(f"core returned a malformed doc: {at} must be {expected}")


def doc_object(value: object, at: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise _malformed(at, "an object")
    return value


def doc_array(value: object, at: str) -> list[object]:
    if not isinstance(value, list):
        raise _malformed(at, "an array")
    return value


def doc_string(value: object, at: str) -> str:
    if not isinstance(value, str):
        raise _malformed(at, "a string")
    return value


def doc_count(value: object, at: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise _malformed(at, "a non-negative integer")
    return value
