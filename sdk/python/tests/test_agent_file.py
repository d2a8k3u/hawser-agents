import asyncio
import json
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from agent_harness import fake_providers
from fake_mcp import FakeMcpHttp, Script, text_tool
from fake_provider import (
    FakeProvider,
    Reply,
    openai_text,
    openai_tool_calls,
    reply_by_instructions,
)
from memory_port import ExactMemoryPort

from hawser_agents import (
    Agent,
    AgentFileError,
    Budgets,
    InMemoryStore,
    McpHttp,
    Memory,
    ModelSettings,
    Permissions,
    Providers,
    Retry,
    Rule,
    RunResult,
    Workflow,
    agent_step,
    branch,
    case,
    for_each,
    parallel,
    tool,
    tool_step,
)
from hawser_agents.stores.contract import DEFAULT_TENANT

AGENTS = Path(__file__).resolve().parents[3] / "conformance" / "governance" / "agents"
FIXTURES = Path(__file__).resolve().parent / "fixtures"
RUN_ID = "agent-file-run"
MODEL = "gpt-5.5"
FILE_MAX_BYTES = 1024 * 1024
DEPTH_MAX = 64
DEPTH_ABOVE_ARGS = 4
ANTHROPIC_TEXT = Reply(body_file="anthropic-text.json")
ORDER_ARGS = {
    "type": "object",
    "properties": {"order_id": {"type": "string"}},
    "required": ["order_id"],
}
INTERNAL_ORDER_ARGS = {
    "type": "object",
    "properties": {"order_id": {"enum": ["internal"]}},
}

CodeAgent = Callable[[InMemoryStore, Providers], Agent]


@tool
def lookup_order(order_id: str) -> str:
    return order_id


@tool
def search_docs(query: str) -> str:
    return query


@tool
def unused(note: str) -> str:
    return note


HOST_TOOLS = (search_docs, unused, lookup_order)


@contextmanager
def mcp_server(name: str) -> Iterator[tuple[McpHttp, FakeMcpHttp]]:
    with FakeMcpHttp(Script(tools=[text_tool("search")])) as fake:
        yield McpHttp(name, fake.url), fake


def run(agent: Agent) -> None:
    async def scenario() -> None:
        try:
            await agent.run("Where is my order?", run_id=RUN_ID)
        finally:
            await agent.aclose()

    asyncio.run(scenario())


def entries(store: InMemoryStore) -> tuple[str, ...]:
    loaded = asyncio.run(store.load(DEFAULT_TENANT, RUN_ID))
    assert loaded is not None
    return tuple(loaded.entries)


def started_agent(store: InMemoryStore) -> dict[str, object]:
    run_started: dict[str, object] = json.loads(entries(store)[0])
    agent = run_started["agent"]
    assert isinstance(agent, dict)
    return agent


def write_file(directory: Path, name: str, document: dict[str, object]) -> Path:
    path = directory / name
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def minimal(**members: object) -> dict[str, object]:
    return {"schema_version": 1, "name": "helper", "model": MODEL, **members}


@pytest.mark.parametrize("file_name", ["full.json", "full.yaml"])
def test_file_agent_journal_equals_code_agent(file_name: str) -> None:
    code_store, file_store = InMemoryStore(), InMemoryStore()

    with (
        mcp_server("docs") as (docs, _),
        FakeProvider([ANTHROPIC_TEXT], cycle=True) as provider,
    ):
        code_agent = Agent(
            "support-agent",
            "anthropic:claude-sonnet-5",
            "Answer support questions from the docs.\nCite the page you used.",
            [lookup_order, search_docs],
            fallback=["openai:gpt-5.5"],
            store=code_store,
            providers=fake_providers(provider),
            permissions=Permissions(
                allow=(
                    Rule("search_docs"),
                    Rule("lookup_order", ORDER_ARGS),
                    Rule("docs/*"),
                ),
                deny=(Rule("lookup_order", INTERNAL_ORDER_ARGS),),
            ),
            budgets=Budgets(
                model_calls=20, steps=10, tool_calls_per_tool=5, tokens=200_000
            ),
            retry=Retry(base_ms=250, cap_ms=8000, max_retries=2),
            trim_margin_pct=20,
            models={
                "openai:gpt-5.5": ModelSettings(
                    context_window=400_000, max_output_tokens=16_000
                )
            },
            mcp=[docs],
        )
        file_agent = Agent.from_file(
            AGENTS / file_name,
            tools=HOST_TOOLS,
            mcp=[docs],
            store=file_store,
            providers=fake_providers(provider),
        )
        run(code_agent)
        run(file_agent)

    assert entries(file_store) == entries(code_store)


@pytest.mark.parametrize(
    ("members", "code_agent"),
    [
        (
            {},
            lambda store, providers: Agent(
                "helper", MODEL, store=store, providers=providers
            ),
        ),
        (
            {
                "tools": ["search_docs"],
                "permissions": {"allow": [{"tool": "search_docs"}], "deny": []},
                "budgets": {"steps": 5},
                "retry": {"max_retries": 1},
                "models": {MODEL: {"max_output_tokens": 4096}},
            },
            lambda store, providers: Agent(
                "helper",
                MODEL,
                tools=[search_docs],
                store=store,
                providers=providers,
                permissions=Permissions(allow=(Rule("search_docs"),)),
                budgets=Budgets(steps=5),
                retry=Retry(max_retries=1),
                models={MODEL: ModelSettings(max_output_tokens=4096)},
            ),
        ),
        (
            {"schema_version": 2, "max_children": 4, "max_hops": 2},
            lambda store, providers: Agent(
                "helper",
                MODEL,
                store=store,
                providers=providers,
                max_children=4,
                max_hops=2,
            ),
        ),
    ],
    ids=[
        "absent keys take defaults",
        "partial sections keep defaults",
        "tree caps",
    ],
)
def test_every_field_round_trips(
    tmp_path: Path, members: dict[str, object], code_agent: CodeAgent
) -> None:
    path = write_file(tmp_path, "agent.json", minimal(**members))
    code_store, file_store = InMemoryStore(), InMemoryStore()

    with FakeProvider([openai_text("Done.")], cycle=True) as provider:
        run(code_agent(code_store, fake_providers(provider)))
        run(
            Agent.from_file(
                path,
                tools=HOST_TOOLS,
                store=file_store,
                providers=fake_providers(provider),
            )
        )

    assert entries(file_store) == entries(code_store)


def json_text(document: dict[str, object]) -> bytes:
    return json.dumps(document).encode()


def nested_items(depth: int) -> dict[str, object]:
    schema: dict[str, object] = {}
    for _ in range(depth - 1):
        schema = {"items": schema}
    return schema


def with_args_depth(depth: int) -> dict[str, object]:
    args = nested_items(depth - DEPTH_ABOVE_ARGS)
    rule = {"tool": "search_docs", "args": args}
    return minimal(permissions={"allow": [rule], "deny": []})


def sized(size_bytes: int) -> bytes:
    overhead = len(json_text(minimal(instructions="")))
    return json_text(minimal(instructions="a" * (size_bytes - overhead)))


DEEP_ARGS_PATH = "permissions.allow[0].args" + ".items" * 60
DUPLICATE_JSON = b'{"schema_version":1,"name":"a","model":"gpt-5.5","name":"b"}'
DUPLICATE_YAML = b"schema_version: 1\nname: a\nmodel: gpt-5.5\nname: b\n"


@pytest.mark.parametrize(
    ("file_name", "text", "problem"),
    [
        (
            "agent.json",
            json_text(minimal(schema_version=3)),
            "schema_version: unsupported version; supported: 1, 2",
        ),
        ("agent.json", json_text(minimal(color="blue")), "color: unknown field"),
        (
            "agent.json",
            json_text(minimal(url="https://example.com/mcp")),
            "url: unknown field",
        ),
        (
            "agent.json",
            json_text(minimal(bearer_env="DOCS_TOKEN")),
            "bearer_env: unknown field",
        ),
        ("agent.json", json_text(minimal(api_key="x")), "api_key: unknown field"),
        (
            "agent.json",
            json_text(minimal(tools=["search_docs", "drop_tables"])),
            "tools[1]: must name a host tool",
        ),
        (
            "agent.json",
            json_text(minimal(mcp_servers=["files"])),
            "mcp_servers[0]: must name a host MCP server",
        ),
        ("agent.json", DUPLICATE_JSON, "name: duplicate key"),
        ("agent.yaml", DUPLICATE_YAML, "name: duplicate key"),
        ("agent.json", sized(FILE_MAX_BYTES + 1), "larger than 1 MiB"),
        (
            "agent.yml",
            json_text(with_args_depth(DEPTH_MAX + 1)),
            f"{DEEP_ARGS_PATH}: exceeds 64 nesting levels",
        ),
        ("agent.txt", json_text(minimal()), "must end in .json, .yaml or .yml"),
        ("agent.json", b'{"name": "\xff"}', "must be UTF-8 text"),
    ],
    ids=[
        "unknown version",
        "unknown key",
        "url",
        "bearer_env",
        "api_key",
        "missing tool",
        "missing server",
        "duplicate key json",
        "duplicate key yaml",
        "over 1 MiB",
        "depth 65",
        "bad suffix",
        "not UTF-8",
    ],
)
def test_fr18_cases(tmp_path: Path, file_name: str, text: bytes, problem: str) -> None:
    path = tmp_path / file_name
    path.write_bytes(text)

    with pytest.raises(AgentFileError) as raised:
        Agent.from_file(path, tools=HOST_TOOLS)

    assert raised.value.path == str(path)
    assert raised.value.problem.startswith(problem)


def test_missing_file_is_agent_file_error(tmp_path: Path) -> None:
    path = tmp_path / "absent.yaml"

    with pytest.raises(AgentFileError) as raised:
        Agent.from_file(path)

    assert raised.value.path == str(path)
    assert raised.value.problem == "cannot be read"
    assert isinstance(raised.value.__cause__, FileNotFoundError)


def test_directory_path_is_agent_file_error(tmp_path: Path) -> None:
    path = tmp_path / "agent.json"
    path.mkdir()

    with pytest.raises(AgentFileError) as raised:
        Agent.from_file(path)

    assert raised.value.path == str(path)
    assert raised.value.problem == "cannot be read"
    assert isinstance(raised.value.__cause__, IsADirectoryError)


def test_file_of_exactly_one_mib_loads(tmp_path: Path) -> None:
    path = tmp_path / "agent.json"
    path.write_bytes(sized(FILE_MAX_BYTES))

    Agent.from_file(path)


def test_bearer_env_key_zero_mcp_requests(tmp_path: Path) -> None:
    file = minimal(mcp_servers=["docs"], bearer_env="DOCS_TOKEN")
    path = write_file(tmp_path, "agent.json", file)

    with mcp_server("docs") as (docs, fake):
        with pytest.raises(AgentFileError):
            Agent.from_file(path, mcp=[docs])
        records = list(fake.records)

    assert records == []


def test_unattached_server_not_used(tmp_path: Path) -> None:
    allow_docs = {"allow": [{"tool": "docs/*"}], "deny": []}
    file = minimal(mcp_servers=["docs"], permissions=allow_docs)
    path = write_file(tmp_path, "agent.json", file)
    store = InMemoryStore()

    with (
        mcp_server("docs") as (docs, _),
        mcp_server("files") as (files, files_fake),
        FakeProvider([openai_text("Done.")]) as provider,
    ):
        agent = Agent.from_file(
            path, mcp=[files, docs], store=store, providers=fake_providers(provider)
        )
        run(agent)
        files_records = list(files_fake.records)

    assert started_agent(store)["mcp_servers"] == ["docs"]
    assert files_records == []


QUESTION = "Where is my order?"

AgentScript = Mapping[str, Reply | Mapping[int, Reply]]


@tool
def shout(text: str) -> str:
    return text.upper()


async def embed(texts: Sequence[str]) -> Sequence[Sequence[float]]:
    return [[1.0, 0.0] for _ in texts]


def call(tool_name: str, args: Mapping[str, object] | None = None) -> Reply:
    return openai_tool_calls((f"call_{tool_name}", tool_name, args or {}))


def run_tree(
    runs: Agent | Workflow,
    store: InMemoryStore,
    input: Any,
    tenant: str = DEFAULT_TENANT,
) -> tuple[RunResult, list[tuple[str, ...]]]:
    async def scenario() -> tuple[RunResult, list[tuple[str, ...]]]:
        try:
            result = await runs.run(input, run_id=RUN_ID, tenant=tenant)
            journals = []
            for run_id in await runs.tree_run_ids(RUN_ID, tenant=tenant):
                journal = await store.load(tenant, run_id)
                assert journal is not None
                journals.append(tuple(journal.entries))
            return result, journals
        finally:
            await runs.aclose()

    return asyncio.run(scenario())


def started_name(journal: tuple[str, ...]) -> object:
    return json.loads(journal[0])["agent"]["name"]


def v2(**members: object) -> dict[str, object]:
    return {"schema_version": 2, "name": "helper", "model": MODEL, **members}


ROUTER_SCRIPT: AgentScript = {
    "You route requests.": {
        0: call("researcher", {"input": QUESTION}),
        1: call("handoff__closer"),
    },
    "You research.": openai_text("Order 7 shipped."),
    "You close.": openai_text("Closed."),
}


def code_router(store: InMemoryStore, providers: Providers, notes: Memory) -> Agent:
    researcher = Agent(
        "researcher",
        MODEL,
        "You research.",
        [search_docs],
        store=store,
        providers=providers,
    )
    closer = Agent("closer", MODEL, "You close.", store=store, providers=providers)
    return Agent(
        "router",
        MODEL,
        "You route requests.",
        [researcher.as_tool(description="Ask the researcher")],
        store=store,
        providers=providers,
        permissions=Permissions(allow=(Rule("researcher"), Rule("handoff__closer"))),
        handoffs=[closer],
        memory=Memory(
            notes.name, notes.adapter, embed=notes.embed, namespace="support"
        ),
    )


def test_v2_system_runs_its_tree_and_journals_like_its_code_twin() -> None:
    code_store, file_store = InMemoryStore(), InMemoryStore()
    notes = Memory("notes", ExactMemoryPort(), embed=embed)

    with FakeProvider((), reply_to=reply_by_instructions(ROUTER_SCRIPT)) as provider:
        _, code_journals = run_tree(
            code_router(code_store, fake_providers(provider), notes),
            code_store,
            QUESTION,
        )
        result, file_journals = run_tree(
            Agent.from_file(
                FIXTURES / "system_v2.yaml",
                tools=HOST_TOOLS,
                memories=[notes],
                store=file_store,
                providers=fake_providers(provider),
            ),
            file_store,
            QUESTION,
        )

    assert (result.status, result.output) == ("completed", "Closed.")
    assert result.handed_off_to == (result.run_id,)
    assert [started_name(journal) for journal in file_journals] == [
        "router",
        "researcher",
        "closer",
    ]
    assert file_journals == code_journals


def test_handoff_loop_in_file_journals_like_its_code_twin(tmp_path: Path) -> None:
    path = write_file(
        tmp_path,
        "loop.json",
        {
            "schema_version": 2,
            "name": "A",
            "model": MODEL,
            "instructions": "You are A.",
            "handoffs": ["B"],
            "permissions": {"allow": [{"tool": "handoff__B"}], "deny": []},
            "agents": {
                "B": {
                    "model": MODEL,
                    "instructions": "You are B.",
                    "handoffs": ["A"],
                    "permissions": {"allow": [{"tool": "handoff__A"}], "deny": []},
                }
            },
        },
    )
    script: AgentScript = {
        "You are A.": call("handoff__B"),
        "You are B.": openai_text("Done."),
    }
    code_store, file_store = InMemoryStore(), InMemoryStore()

    with FakeProvider((), reply_to=reply_by_instructions(script)) as provider:
        providers = fake_providers(provider)
        b = Agent(
            "B",
            MODEL,
            "You are B.",
            handoffs=["A"],
            permissions=Permissions(allow=(Rule("handoff__A"),)),
            store=code_store,
            providers=providers,
        )
        a = Agent(
            "A",
            MODEL,
            "You are A.",
            handoffs=[b],
            permissions=Permissions(allow=(Rule("handoff__B"),)),
            store=code_store,
            providers=providers,
        )
        _, code_journals = run_tree(a, code_store, QUESTION)
        result, file_journals = run_tree(
            Agent.from_file(path, store=file_store, providers=providers),
            file_store,
            QUESTION,
        )

    assert (result.output, result.handed_off_to) == ("Done.", (result.run_id,))
    assert file_journals == code_journals


def test_agent_reached_twice_in_file_is_built_once(tmp_path: Path) -> None:
    path = write_file(
        tmp_path,
        "shared.json",
        {
            "schema_version": 2,
            "name": "A",
            "model": MODEL,
            "instructions": "You are A.",
            "as_tools": [{"agent": "C", "description": "Ask C"}],
            "handoffs": ["B"],
            "permissions": {
                "allow": [{"tool": "C"}, {"tool": "handoff__B"}],
                "deny": [],
            },
            "agents": {
                "B": {
                    "model": MODEL,
                    "instructions": "You are B.",
                    "handoffs": ["C"],
                    "permissions": {"allow": [{"tool": "handoff__C"}], "deny": []},
                },
                "C": {"model": MODEL, "instructions": "You are C."},
            },
        },
    )
    script: AgentScript = {
        "You are A.": {0: call("C", {"input": QUESTION}), 1: call("handoff__B")},
        "You are B.": call("handoff__C"),
        "You are C.": openai_text("Done."),
    }
    store = InMemoryStore()

    with FakeProvider((), reply_to=reply_by_instructions(script)) as provider:
        result, _ = run_tree(
            Agent.from_file(path, store=store, providers=fake_providers(provider)),
            store,
            QUESTION,
        )

    assert (result.status, result.output) == ("completed", "Done.")
    assert len(result.handed_off_to) == 2


def code_triage(store: InMemoryStore, providers: Providers) -> Workflow:
    writer = Agent(
        "writer", MODEL, "You write drafts.", store=store, providers=providers
    )
    reviewer = Agent(
        "reviewer", MODEL, "You review drafts.", store=store, providers=providers
    )
    return Workflow(
        "triage",
        [
            agent_step("draft", writer, input="/input/topic"),
            branch(
                "route",
                cases=[
                    case(
                        {"type": "string"},
                        [agent_step("review", reviewer, input="/input/topic")],
                        at="/input/topic",
                    )
                ],
            ),
            parallel(
                "checks",
                [
                    for_each(
                        "tags", "/input/tags", tool_step("tag", shout, input="/item")
                    )
                ],
            ),
            agent_step("polish", writer, input="/input/topic"),
        ],
        max_concurrency=4,
        on_failure="collect",
        store=store,
    )


def test_workflow_file_runs_and_journals_like_its_code_twin() -> None:
    triage_input = {"topic": "rust", "tags": [{"text": "a"}]}
    code_store, file_store = InMemoryStore(), InMemoryStore()

    with (
        mcp_server("files") as (files, files_fake),
        FakeProvider((), reply_to=lambda request: openai_text("A draft.")) as provider,
    ):
        _, code_journals = run_tree(
            code_triage(code_store, fake_providers(provider)), code_store, triage_input
        )
        result, file_journals = run_tree(
            Workflow.from_file(
                FIXTURES / "workflow_v2.json",
                workflow="triage",
                tools=[search_docs, shout],
                mcp=[files],
                store=file_store,
                providers=fake_providers(provider),
            ),
            file_store,
            triage_input,
        )
        files_records = list(files_fake.records)

    assert result.status == "completed"
    assert file_journals == code_journals
    assert files_records == []


def unbound_memory(path: Path) -> object:
    other = Memory("other", ExactMemoryPort(), embed=embed)
    return Agent.from_file(path, memories=[other])


def bound_notes(path: Path) -> object:
    notes = Memory("notes", ExactMemoryPort(), embed=embed)
    return Agent.from_file(path, memories=[notes])


def root_of_workflow_file(path: Path) -> object:
    return Agent.from_file(path, tools=[shout])


def unknown_workflow(path: Path) -> object:
    return Workflow.from_file(path, workflow="absent", tools=[shout])


WORKFLOW_FILE = json.loads((FIXTURES / "workflow_v2.json").read_text(encoding="utf-8"))
AS_TOOL_CYCLE = v2(
    as_tools=[{"agent": "b", "description": "Ask b"}],
    agents={
        "a": {"model": MODEL, "as_tools": [{"agent": "b", "description": "Ask b"}]},
        "b": {"model": MODEL, "as_tools": [{"agent": "a", "description": "Ask a"}]},
    },
)


@pytest.mark.parametrize(
    ("document", "load", "problem"),
    [
        (
            v2(memory={"name": "notes"}),
            unbound_memory,
            "memory.name: must name a host memory",
        ),
        (
            v2(memory={"name": "notes", "dsn": "postgres://db/notes"}),
            bound_notes,
            "memory.dsn: unknown field",
        ),
        (
            AS_TOOL_CYCLE,
            Agent.from_file,
            "agents.a.as_tools[0].agent: as-tool cycle",
        ),
        (WORKFLOW_FILE, root_of_workflow_file, "file defines no root agent"),
        (WORKFLOW_FILE, unknown_workflow, "defines no workflow 'absent'"),
    ],
    ids=[
        "unbound memory",
        "dsn in file",
        "cycle in file",
        "no root agent",
        "unknown workflow",
    ],
)
def test_v2_file_rejections_are_agent_file_errors(
    tmp_path: Path,
    document: dict[str, object],
    load: Callable[[Path], object],
    problem: str,
) -> None:
    path = write_file(tmp_path, "system.json", document)

    with pytest.raises(AgentFileError) as raised:
        load(path)

    assert raised.value.path == str(path)
    assert raised.value.problem.startswith(problem)
