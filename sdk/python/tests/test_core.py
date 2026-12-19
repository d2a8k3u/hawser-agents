import json

import pytest

from hawser_agents import _native
from hawser_agents.core import CoreRejected, CoreRun
from hawser_agents.errors import CoreDefect

V0_AGENT = {"name": "assistant", "model": "gpt-5.5", "instructions": "", "tools": []}
START = {"run_id": "core", "agent": {**V0_AGENT, "runtime": {}}, "input": "hi"}


class ScriptedNative:
    def __init__(self, reply: str) -> None:
        self.reply = reply
        self.calls: list[str] = []

    def handle(self, input: str) -> str:
        self.calls.append(input)
        return self.reply


class PanickingNative:
    def __init__(self) -> None:
        self.calls = 0

    def handle(self, input: str) -> str:
        self.calls += 1
        raise _native.PanicException("index out of bounds")


def test_core_error_docs_raise_core_rejected() -> None:
    with pytest.raises(CoreRejected) as raised:
        CoreRun().start({**START, "input": " "})

    assert (raised.value.kind, raised.value.message) == (
        "invalid_input",
        "input: must not be blank",
    )


def test_runtime_doc_fields_parsed_and_absent_ones_empty() -> None:
    runtime_doc = {
        "ok": {
            "effects": [{"seq": 1, "type": "model_call"}],
            "entries": ["{}"],
            "events": [{"seq": 0, "type": "run_started"}],
            "providers": ["openai"],
            "result": {"usage": {"input_tokens": 1, "output_tokens": 2}},
            "status": "running",
        }
    }
    native = ScriptedNative(json.dumps(runtime_doc))

    doc = CoreRun(native).submit({"type": "continue"})
    v0_doc = CoreRun().start({**START, "agent": V0_AGENT})

    assert json.loads(native.calls[0]) == {"type": "continue"}
    assert doc.effects == ({"seq": 1, "type": "model_call"},)
    assert doc.events == ({"seq": 0, "type": "run_started"},)
    assert doc.providers == ("openai",)
    assert doc.result == {"usage": {"input_tokens": 1, "output_tokens": 2}}
    assert (v0_doc.events, v0_doc.providers, v0_doc.result) == ((), (), None)


def test_malformed_doc_is_core_defect() -> None:
    native = ScriptedNative('{"ok":{"effects":[],"entries":[1],"status":"running"}}')

    with pytest.raises(CoreDefect, match=r"doc\.ok\.entries\[\] must be a string$"):
        CoreRun(native).submit({"type": "continue"})


def test_panic_becomes_core_defect_other_runs_continue() -> None:
    native = PanickingNative()
    broken = CoreRun(native)

    with pytest.raises(CoreDefect, match="^core panicked$"):
        broken.start(START)
    with pytest.raises(CoreDefect):
        broken.replay(["{}"])

    assert native.calls == 1
    assert CoreRun().start(START).status == "running"
