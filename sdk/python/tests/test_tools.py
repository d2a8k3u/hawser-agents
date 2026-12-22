import asyncio
import inspect
from collections.abc import Callable
from typing import Literal

import pytest

from hawser_agents.core import CoreRun
from hawser_agents.tools import Tool, ToolContext, tool


@tool
def every_hint(
    text: str,
    count: int,
    ratio: float,
    flag: bool,
    nothing: None,
    context: ToolContext,
    names: list[str],
    scores: dict[str, int],
    maybe: int | None,
    mode: Literal["fast", "slow"],
    nested: list[dict[str, float | None]],
    level: Literal[1, "max"] | None = None,
) -> str:
    return text


@tool
def no_parameters() -> str:
    return "ok"


EVERY_HINT_SCHEMA = {
    "type": "object",
    "properties": {
        "text": {"type": "string"},
        "count": {"type": "integer"},
        "ratio": {"type": "number"},
        "flag": {"type": "boolean"},
        "nothing": {"type": "null"},
        "names": {"type": "array", "items": {"type": "string"}},
        "scores": {"type": "object", "additionalProperties": {"type": "integer"}},
        "maybe": {"type": ["integer", "null"]},
        "mode": {"type": "string", "enum": ["fast", "slow"]},
        "nested": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": {"type": ["number", "null"]},
            },
        },
        "level": {"type": ["integer", "string", "null"], "enum": [1, "max", None]},
    },
    "required": [
        "text",
        "count",
        "ratio",
        "flag",
        "nothing",
        "names",
        "scores",
        "maybe",
        "mode",
        "nested",
    ],
    "additionalProperties": False,
}


def _hinted(hint: object) -> Callable[..., None]:
    def hinted(value: object) -> None: ...

    hinted.__annotations__["value"] = hint
    return hinted


def _tool_spec(declared: Tool) -> dict[str, object]:
    return {
        "name": declared.name,
        "description": declared.description,
        "parameters": declared.parameters,
    }


def test_schema_for_every_supported_hint_passes_core() -> None:
    start = {
        "run_id": "tools",
        "agent": {
            "name": "assistant",
            "model": "gpt-5.5",
            "instructions": "",
            "runtime": {},
            "tools": [_tool_spec(every_hint), _tool_spec(no_parameters)],
        },
        "input": "hi",
    }

    doc = CoreRun().start(start)

    assert every_hint.parameters == EVERY_HINT_SCHEMA
    assert no_parameters.parameters == {
        "type": "object",
        "properties": {},
        "additionalProperties": False,
    }
    assert doc.status == "running"


def _var_keyword(**value: str) -> None: ...
def _var_positional(*value: str) -> None: ...
def _positional_only(value: str, /) -> None: ...
def _two_contexts(context: ToolContext, value: ToolContext) -> None: ...


@pytest.mark.parametrize(
    "function",
    [
        _hinted(set[int]),
        _hinted(list),
        _hinted(dict[int, str]),
        _hinted(int | str),
        _hinted(bytes),
        _hinted(Literal[b"raw"]),
        lambda value: None,
        _var_keyword,
        _var_positional,
        _positional_only,
        _two_contexts,
    ],
)
def test_unsupported_annotation_raises_at_decoration(
    function: Callable[..., None],
) -> None:
    with pytest.raises(TypeError, match=rf"^{function.__name__}: parameter 'value'"):
        tool(function)


def test_tool_context_injected_and_description() -> None:
    @tool(requires_approval=True)
    async def refund(order_id: str, context: ToolContext, amount: float = 0) -> str:
        """Refund an order
           to the card.

        Ledger entries follow later.
        """
        return f"{context.run_id} {context.idempotency_key} {order_id} {amount}"

    pending = refund.invoke({"order_id": "o-1"}, ToolContext("run-1", "run-1/3"))
    assert inspect.iscoroutine(pending)
    output = asyncio.run(pending)

    assert output == "run-1 run-1/3 o-1 0"
    assert (refund.name, refund.description, refund.requires_approval) == (
        "refund",
        "Refund an order to the card.",
        True,
    )
    assert refund.parameters["properties"] == {
        "order_id": {"type": "string"},
        "amount": {"type": "number"},
    }
    assert (no_parameters.description, no_parameters.requires_approval) == ("", False)


def documented_lookup(order_id: str) -> str:
    """Fetch an order from the ledger."""
    return order_id


def test_description_beats_docstring() -> None:
    lookup = tool(description="Look up an order.")(documented_lookup)

    assert lookup.description == "Look up an order."


def test_empty_description_kept() -> None:
    lookup = tool(description="")(documented_lookup)

    assert lookup.description == ""


@pytest.mark.parametrize("value", [3, b"x", ["x"]])
def test_non_str_description_raises_at_decoration(value: object) -> None:
    untyped: Callable[..., object] = tool

    with pytest.raises(TypeError, match=r"^description must be a str$"):
        untyped(description=value)
