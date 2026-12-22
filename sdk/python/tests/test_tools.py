import asyncio
import inspect
import json
from collections.abc import Callable
from typing import Literal

import pytest
from agent_harness import KEY, fake_providers, journal, of_type
from fake_provider import FakeProvider, openai_text, openai_tool_calls

from hawser_agents import (
    Agent,
    InMemoryStore,
    Permissions,
    ProviderConfig,
    Providers,
    Rule,
    StartError,
)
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


ORDER_CALL_ID = "call_order"
LOOPBACK_PROVIDERS = Providers(
    openai=ProviderConfig(base_url="http://127.0.0.1:9", api_key=KEY)
)


def fetch(order_id: str) -> str:
    return f"order {order_id}"


def run_lookup_order(allowed_tool: str) -> tuple[FakeProvider, InMemoryStore]:
    store = InMemoryStore()
    replies = [
        openai_tool_calls((ORDER_CALL_ID, "lookup_order", {"order_id": "o-1"})),
        openai_text("Done."),
    ]
    with FakeProvider(replies) as fake:
        agent = Agent(
            "assistant",
            "gpt-5.5",
            tools=[tool(name="lookup_order")(fetch)],
            store=store,
            providers=fake_providers(fake),
            permissions=Permissions(allow=(Rule(allowed_tool),)),
        )
        asyncio.run(agent.run("Where is my order?", run_id="named"))
    return fake, store


def test_name_overrides_function_name_everywhere() -> None:
    fake, store = run_lookup_order("lookup_order")
    _, denied_store = run_lookup_order("fetch")

    request_tools = json.loads(fake.requests[0].body)["tools"]
    assert [entry["function"]["name"] for entry in request_tools] == ["lookup_order"]
    entries = journal(store, "named")
    [called] = of_type(entries, "tool_called")
    [returned] = of_type(entries, "tool_returned")
    assert called["tool"] == "lookup_order"
    assert returned["output"] == "order o-1"
    [denied] = of_type(journal(denied_store, "named"), "tool_denied")
    assert denied["tool"] == "lookup_order"


def test_omitted_name_keeps_function_name() -> None:
    assert tool(fetch).name == "fetch"


@pytest.mark.parametrize("value", [1, b"x"])
def test_non_str_name_raises_at_decoration(value: object) -> None:
    untyped: Callable[..., object] = tool

    with pytest.raises(TypeError, match=r"^name must be a str$"):
        untyped(name=value)


def run_rejected(tools: list[Tool]) -> None:
    agent = Agent("assistant", "gpt-5.5", tools=tools, providers=LOOPBACK_PROVIDERS)
    asyncio.run(agent.run("hi", run_id="rejected"))


def test_empty_name_fails_start_before_any_provider_call() -> None:
    with pytest.raises(StartError, match=r"tools\[0\]\.name"):
        run_rejected([tool(name="")(fetch)])


def test_duplicate_explicit_names_fail_start() -> None:
    with pytest.raises(StartError, match="duplicate tool name"):
        run_rejected([tool(name="x")(fetch), tool(name="x")(documented_lookup)])
