import json

from hawser_agents._native import PanicException, Run

START = {
    "type": "start",
    "run_id": "native",
    "agent": {
        "name": "assistant",
        "model": "test-model",
        "instructions": "Answer briefly.",
        "tools": [],
    },
    "input": "hi",
}


def test_native_exports_run_and_panic_exception() -> None:
    doc = json.loads(Run().handle(json.dumps(START)))

    assert list(doc) == ["ok"]
    assert issubclass(PanicException, BaseException)
    assert not issubclass(PanicException, Exception)
