import asyncio
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import pytest
from agent_harness import APPROVAL_CALL_ID, APPROVAL_TASK, journal, of_type
from fake_mcp import FakeMcpHttp, Script, text_tool
from fake_provider import FakeProvider, openai_text
from memory_port import ExactMemoryPort

from hawser_agents import (
    Agent,
    AgentCycle,
    InMemoryStore,
    McpHttp,
    Memory,
    ProviderConfig,
    Providers,
    StartError,
    tool,
)
from hawser_agents.run.rejections import start_core
from hawser_agents.stores import Parent
from hawser_agents.stores.contract import DEFAULT_TENANT

KEY = "sk-tree-shared-5c1d"
OTHER_KEY = "sk-tree-other-9e7a"
USER_SECRET = "pw-tree-parent-41f0"
OTHER_USER_SECRET = "pw-tree-child-0b3c"
BEARER = "bearer-tree-parent-7d22"
OTHER_BEARER = "bearer-tree-child-3a90"
SECRET_VALUES = (KEY, OTHER_KEY, USER_SECRET, OTHER_USER_SECRET, BEARER, OTHER_BEARER)
BEARER_VARIABLE = "HAWSER_AGENTS_TREE_BEARER_PARENT"
OTHER_BEARER_VARIABLE = "HAWSER_AGENTS_TREE_BEARER_CHILD"
MODEL = "gpt-5.5"
RUN_ID = "tree-run"
TENANT_A = "a"
LOOPBACK_URL = "http://127.0.0.1:9"
DEPTH_LIMIT = 5
DEFAULT_AS_TOOL_PARAMETERS = {
    "type": "object",
    "properties": {"input": {"type": "string"}},
    "required": ["input"],
    "additionalProperties": False,
}
RUNTIME = {
    "budgets": {"model_calls": 50, "steps": 25, "tool_calls_per_tool": 20},
    "fallback": [],
    "models": {},
    "retry": {"base_ms": 500, "cap_ms": 30_000, "max_retries": 3},
    "trim_margin_pct": 15,
}
EMPTY_SESSION = {
    "secrets": {"user": {}, "providers": {}, "mcp": {}},
    "stream": False,
    "capture_content": False,
}


class CreateRecordingStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.created: list[tuple[str, str]] = []

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        self.created.append((tenant, run_id))
        return await super().create(
            tenant, run_id, entries, journal_version, closes, parent
        )


@tool(requires_approval=True)
def send_report(summary: str) -> str:
    return summary


async def embed(texts: Sequence[str]) -> Sequence[Sequence[float]]:
    return [[1.0, 0.0] for _ in texts]


def keyed_providers(url: str, anthropic_key: str = KEY) -> Providers:
    return Providers(
        openai=ProviderConfig(base_url=url, api_key=KEY),
        anthropic=ProviderConfig(base_url=url, api_key=anthropic_key),
    )


def child(name: str = "child", url: str = LOOPBACK_URL, **options: Any) -> Agent:
    return Agent(name, MODEL, **{"providers": keyed_providers(url), **options})


def parent(store: InMemoryStore, url: str = LOOPBACK_URL, **options: Any) -> Agent:
    return Agent(
        "parent",
        MODEL,
        store=store,
        **{"providers": keyed_providers(url), **options},
    )


def notes() -> Memory:
    return Memory("notes", ExactMemoryPort(), embed=embed)


def as_tool_tree(store: InMemoryStore, url: str, **child_options: Any) -> Agent:
    helper = child(url=url, **child_options)
    return parent(store, url, tools=[helper.as_tool(description="Ask the child")])


@pytest.mark.parametrize("bearer_set", [False, True])
def test_tenantless_start_reports_the_tenant_before_any_mcp_work(
    bearer_set: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    if bearer_set:
        monkeypatch.setenv(BEARER_VARIABLE, BEARER)
    else:
        monkeypatch.delenv(BEARER_VARIABLE, raising=False)
    with FakeMcpHttp(Script(tools=[text_tool("search")])) as server:
        remembering = child(
            memory=notes(),
            mcp=[McpHttp("docs", server.url, bearer_env=BEARER_VARIABLE)],
        )
        root = parent(
            InMemoryStore(), tools=[remembering.as_tool(description="Ask the child")]
        )

        with pytest.raises(StartError, match="memory_requires_tenant"):
            asyncio.run(root.run("hi", run_id=RUN_ID))

        assert server.records == []


def as_tool_chain(store: InMemoryStore, url: str, links: int) -> Agent:
    tail = child(f"link-{links}", url)
    for link in range(links - 1, 0, -1):
        tail = child(f"link-{link}", url, tools=[tail.as_tool(description="next")])
    return parent(store, url, tools=[tail.as_tool(description="next")])


def two_agents_named_x(store: InMemoryStore, url: str) -> Agent:
    return parent(
        store,
        url,
        tools=[child("x", url, instructions="one").as_tool(description="d")],
        handoffs=[child("x", url, instructions="two")],
    )


def two_agents_named_x_with_one_doc(store: InMemoryStore, url: str) -> Agent:
    return parent(
        store,
        url,
        tools=[child("x", url, secrets={"db": USER_SECRET}).as_tool(description="d")],
        handoffs=[child("x", url, secrets={"db": OTHER_USER_SECRET})],
    )


def one_agent_twice(store: InMemoryStore, url: str) -> Agent:
    shared = child("x", url)
    return parent(
        store, url, tools=[shared.as_tool(description="d")], handoffs=[shared]
    )


def search_server(variable: str) -> McpHttp:
    return McpHttp("search", LOOPBACK_URL, bearer_env=variable)


Build = Callable[[InMemoryStore, str], Agent]
REJECTED_STARTS: dict[str, tuple[Build, Mapping[str, Any], type[StartError], str]] = {
    "duplicate_agent_name": (
        two_agents_named_x,
        {},
        StartError,
        r"^agent name 'x' names two different agents$",
    ),
    "duplicate_agent_name_same_doc": (
        two_agents_named_x_with_one_doc,
        {},
        StartError,
        r"^agent name 'x' names two different agents$",
    ),
    "depth_6": (
        lambda store, url: as_tool_chain(store, url, DEPTH_LIMIT + 1),
        {},
        StartError,
        "agent_depth_limit",
    ),
    "reserved_run_id": (
        lambda store, url: parent(store, url),
        {"run_id": "c-123"},
        StartError,
        "reserved_run_id",
    ),
    "memory_without_tenant": (
        lambda store, url: as_tool_tree(store, url, memory=notes()),
        {},
        StartError,
        "memory_requires_tenant",
    ),
    "invalid_memory_namespace": (
        lambda store, url: parent(store, url),
        {"memory_namespace": "a/b"},
        StartError,
        r"^memory_namespace: must be 1 to 64 characters",
    ),
    "provider_key_conflict": (
        lambda store, url: as_tool_tree(
            store, url, providers=keyed_providers(url, OTHER_KEY)
        ),
        {},
        StartError,
        r"^secret_conflict: providers\.anthropic$",
    ),
    "mcp_bearer_conflict": (
        lambda store, url: parent(
            store,
            url,
            mcp=[search_server(BEARER_VARIABLE)],
            tools=[
                child(url=url, mcp=[search_server(OTHER_BEARER_VARIABLE)]).as_tool(
                    description="d"
                )
            ],
        ),
        {},
        StartError,
        r"^secret_conflict: mcp\.search$",
    ),
    "user_secret_conflict": (
        lambda store, url: parent(
            store,
            url,
            secrets={"db": USER_SECRET},
            tools=[
                child(url=url, secrets={"db": OTHER_USER_SECRET}).as_tool(
                    description="d"
                )
            ],
        ),
        {},
        StartError,
        r"^secret_conflict: user\.db$",
    ),
}


@pytest.fixture(autouse=True)
def bearers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(BEARER_VARIABLE, BEARER)
    monkeypatch.setenv(OTHER_BEARER_VARIABLE, OTHER_BEARER)


@pytest.mark.parametrize(
    ("build", "options", "error", "message"),
    REJECTED_STARTS.values(),
    ids=REJECTED_STARTS.keys(),
)
def test_rejected_tree_writes_no_row_and_names_no_secret(
    build: Build, options: Mapping[str, Any], error: type[StartError], message: str
) -> None:
    store = CreateRecordingStore()
    root = build(store, LOOPBACK_URL)

    with pytest.raises(error, match=message) as raised:
        asyncio.run(root.run("Hi", **{"run_id": RUN_ID, **options}))

    assert store.created == []
    assert [value for value in SECRET_VALUES if value in str(raised.value)] == []


ACCEPTED_STARTS: dict[str, tuple[Build, Mapping[str, Any], str]] = {
    "one_agent_twice": (one_agent_twice, {}, DEFAULT_TENANT),
    "same_secret_same_value": (
        lambda store, url: parent(
            store,
            url,
            secrets={"db": USER_SECRET},
            tools=[
                child(url=url, secrets={"db": USER_SECRET}).as_tool(description="d")
            ],
        ),
        {},
        DEFAULT_TENANT,
    ),
    "memory_with_tenant": (
        lambda store, url: as_tool_tree(store, url, memory=notes()),
        {"tenant": TENANT_A},
        TENANT_A,
    ),
}


@pytest.mark.parametrize(
    ("build", "options", "tenant"),
    ACCEPTED_STARTS.values(),
    ids=ACCEPTED_STARTS.keys(),
)
def test_accepted_tree_starts(
    build: Build, options: Mapping[str, Any], tenant: str
) -> None:
    store = CreateRecordingStore()

    with FakeProvider([openai_text("Done.")]) as fake:
        result = asyncio.run(
            build(store, fake.url).run("Hi", **{"run_id": RUN_ID, **options})
        )

    assert (result.status, result.journal_version) == ("completed", 2)
    assert store.created == [(tenant, RUN_ID)]


def started_entry(store: InMemoryStore) -> dict[str, object]:
    [started] = of_type(journal(store, RUN_ID), "run_started")
    return started


def test_as_tool_start_doc_holds_the_child() -> None:
    store = InMemoryStore()

    with FakeProvider([openai_text("Done.")]) as fake:
        asyncio.run(as_tool_tree(store, fake.url).run("Hi", run_id=RUN_ID))

    started = started_entry(store)
    agent = started["agent"]
    agents = started["agents"]
    assert isinstance(agent, dict) and isinstance(agents, dict)
    assert started["v"] == 2
    assert agent["as_tools"] == [
        {
            "agent": "child",
            "name": "child",
            "description": "Ask the child",
            "parameters": DEFAULT_AS_TOOL_PARAMETERS,
        }
    ]
    assert list(agents) == ["child"]
    assert agents["child"]["runtime"]["budgets"] == RUNTIME["budgets"]


VERSION_1_RUN_STARTED_KEYS = {"type", "seq", "v", "run_id", "tenant", "agent", "input"}
VERSION_1_AGENT_KEYS = {"name", "model", "instructions", "tools", "runtime"}
START_VERSIONS: dict[str, tuple[Mapping[str, Any], int, set[str]]] = {
    "no_composition": ({}, 1, set()),
    "memory_namespace": ({"memory_namespace": "team-1"}, 2, {"memory_namespace"}),
}


@pytest.mark.parametrize(
    ("options", "version", "tree_keys"),
    START_VERSIONS.values(),
    ids=START_VERSIONS.keys(),
)
def test_start_is_version_2_only_with_composition(
    options: Mapping[str, Any], version: int, tree_keys: set[str]
) -> None:
    store = InMemoryStore()

    with FakeProvider([openai_text("Done.")]) as fake:
        asyncio.run(parent(store, fake.url).run("Hi", run_id=RUN_ID, **options))

    started = started_entry(store)
    agent = started["agent"]
    assert isinstance(agent, dict)
    assert started["v"] == version
    assert set(started) == VERSION_1_RUN_STARTED_KEYS | tree_keys
    assert set(agent) == VERSION_1_AGENT_KEYS


def test_handoff_back_by_name_puts_both_agents_in_the_start() -> None:
    store = InMemoryStore()

    with FakeProvider([openai_text("Done.")]) as fake:
        billing = child("billing", fake.url, handoffs=["triage"])
        triage = Agent(
            "triage",
            MODEL,
            store=store,
            providers=keyed_providers(fake.url),
            handoffs=[billing],
        )
        asyncio.run(triage.run("Hi", run_id=RUN_ID))

    started = started_entry(store)
    agents = started["agents"]
    assert isinstance(agents, dict)
    assert set(agents) == {"billing", "triage"}
    assert agents["billing"]["handoffs"] == ["triage"]
    assert agents["triage"] == started["agent"]


def test_unresolved_handoff_name_is_a_start_error_without_rows() -> None:
    store = CreateRecordingStore()
    root = parent(store, tools=[child(handoffs=["ghost"]).as_tool(description="d")])

    with pytest.raises(StartError, match="must name an agents entry"):
        asyncio.run(root.run("Hi", run_id=RUN_ID))

    assert store.created == []


def test_handoff_item_must_be_an_agent_or_a_name() -> None:
    not_an_agent: list[Any] = [42]

    with pytest.raises(
        TypeError, match=r"^handoffs\[0\] must be an Agent or an agent name$"
    ):
        Agent("router", MODEL, handoffs=not_an_agent)


def test_core_agent_cycle_is_agent_cycle() -> None:
    def cyclic(name: str, target: str) -> dict[str, object]:
        return {
            "name": name,
            "model": MODEL,
            "instructions": "",
            "tools": [],
            "runtime": RUNTIME,
            "as_tools": [
                {
                    "agent": target,
                    "name": target,
                    "description": "d",
                    "parameters": DEFAULT_AS_TOOL_PARAMETERS,
                }
            ],
        }

    with pytest.raises(AgentCycle, match="as-tool cycle"):
        start_core(
            {
                "v": 2,
                "run_id": RUN_ID,
                "tenant": DEFAULT_TENANT,
                "agent": cyclic("a", "b"),
                "agents": {"a": cyclic("a", "b"), "b": cyclic("b", "a")},
                "input": "Hi",
                "session": EMPTY_SESSION,
            }
        )


def test_secret_conflict_at_resume_appends_nothing() -> None:
    store = InMemoryStore()

    def tree(url: str, child_anthropic_key: str) -> Agent:
        helper = Agent(
            "child", MODEL, providers=keyed_providers(url, child_anthropic_key)
        )
        return parent(store, url, tools=[send_report, helper.as_tool(description="d")])

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        suspended = asyncio.run(tree(fake.url, KEY).run("Report", run_id=RUN_ID))
        before = journal(store, RUN_ID)
        rebuilt = tree(fake.url, OTHER_KEY)
        with pytest.raises(
            StartError, match=r"^secret_conflict: providers\.anthropic$"
        ):
            asyncio.run(rebuilt.approve(RUN_ID, APPROVAL_CALL_ID))

    assert suspended.status == "suspended"
    assert journal(store, RUN_ID) == before
