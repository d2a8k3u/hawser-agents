import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator, Callable, Coroutine, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from crash_child import (
    Park,
    StoreLocation,
    await_parked,
    deterministic_providers,
    open_store,
    release,
)
from e2e_composition_child import tool_text
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    Reply,
    ReplyScript,
    instructions_of,
    openai_text,
    openai_tool_calls,
    tool_results_in,
)
from memory_port import ExactMemoryPort
from opentelemetry.trace import Tracer
from store_harness import JOURNAL_TABLES, DurableBackend, query_postgres, query_sqlite
from test_durability import report
from test_tree_kill import Spawn, spawn
from tracing_harness import captured_logs, log_text, recording_tracer, span_text
from tree_crash_child import (
    AGENT_INPUT,
    APPROVAL_CALL_ID,
    CHILD_INSTRUCTIONS,
    DONE_TEXT,
    MEMORY_NAME,
    PARENT_INSTRUCTIONS,
    Tree,
    TreeCommand,
    build_tree,
    constant_embed,
    postgres_memory,
    tree_script,
)

from hawser_agents import (
    Agent,
    Memory,
    MemoryPort,
    Permissions,
    Providers,
    Rule,
    RunNotFound,
    RunResult,
    Workflow,
    agent_step,
    for_each,
    parallel,
    tool,
    tool_step,
)
from hawser_agents.memory import MemoryRow
from hawser_agents.stores import InMemoryStore, Journal, Store
from hawser_agents.tools import Tool

__all__ = ["spawn"]

TENANT_A = "a"
TENANT_B = "b"
ABSENT_RUN = "absent-run"
MODEL = "gpt-5.5"
ROOT_INSTRUCTIONS = "You are the root."
GRANDCHILD_INSTRUCTIONS = "You are the grandchild."
DEEP_INSTRUCTIONS = "You are too deep."
BLOCKED_INSTRUCTIONS = "You are blocked."
CLOSER_INSTRUCTIONS = "You close."
WORKER_INSTRUCTIONS = "You work."
REPORTER_INSTRUCTIONS = "You report."
CHILD_DONE = "child done"
CAP_OF_TWO = 2
CAP_OF_THREE = 3
RACING_TREES = 2
POLL_INTERVAL_S = 0.005
PROCESS_TIMEOUT_S = 60
SECRET_NAME = "vault"
CANARY = "cnry-tree-5d81c2e7"
PLACEHOLDER = f"[REDACTED:{SECRET_NAME}]"
REVEAL_CALL_ID = "call_reveal"
TENANT_ATTRIBUTE = "hawser_agents.tenant"
ERASE_CHUNK = 1_000
OTHER_RUN = "other-run"
MEMORY_VECTOR = (1.0, 0.0, 0.0)
OPEN_RUN_ROWS = "SELECT count(*) FROM hawser_agents_runs WHERE NOT closed"
OPEN_RUN_SLOTS = "SELECT coalesce(max(open_runs), 0) FROM hawser_agents_tenants"
RUN_IDS = "SELECT run_id FROM hawser_agents_runs"
MEMORY_RUN_IDS = "SELECT id, run_id FROM hawser_agents_memory ORDER BY id"
REMOVE_ENTRIES = (
    "DELETE FROM hawser_agents_entries WHERE tenant = $1 AND run_id = ANY($2::text[])"
)
REMOVE_RUNS = (
    "DELETE FROM hawser_agents_runs WHERE tenant = $1 AND run_id = ANY($2::text[])"
)

AgentScript = Mapping[str, Callable[[RecordedRequest], Reply]]
Lookup = Callable[[Tree, str, str], Coroutine[Any, Any, RunResult]]
LOOKUPS: Mapping[str, Lookup] = {
    "get": lambda tree, run_id, tenant: tree.get(run_id, tenant=tenant),
    "resume": lambda tree, run_id, tenant: tree.resume(run_id, tenant=tenant),
    "approve": lambda tree, run_id, tenant: tree.approve(
        run_id, APPROVAL_CALL_ID, tenant=tenant
    ),
}


def scripted(script: AgentScript) -> ReplyScript:
    return lambda request: script[instructions_of(request)](request)


def by_results(replies: Mapping[int, Reply]) -> Callable[[RecordedRequest], Reply]:
    return lambda request: replies[tool_results_in(request)]


def ask(tool_name: str) -> Reply:
    return openai_tool_calls((f"call_{tool_name}", tool_name, {"input": "Go"}))


def named_agent(
    name: str,
    instructions: str,
    providers: Providers,
    *,
    tools: Sequence[Tool | Agent] = (),
    allow: Sequence[str] = (),
    **options: Any,
) -> Agent:
    return Agent(
        name,
        MODEL,
        instructions,
        [
            member.as_tool(description="Ask this agent")
            if isinstance(member, Agent)
            else member
            for member in tools
        ],
        providers=providers,
        permissions=Permissions(allow=[Rule(tool_name) for tool_name in allow])
        if allow
        else None,
        **options,
    )


def journal_of(journal: Journal | None) -> list[dict[str, Any]]:
    assert journal is not None
    return [json.loads(entry) for entry in journal.entries]


def started_children(journal: Journal | None) -> list[str]:
    return [
        str(entry["run_id"])
        for entry in journal_of(journal)
        if entry["type"] == "child_started"
    ]


def test_other_tenant_sees_neither_the_root_nor_a_child_of_a_tree(
    durable: DurableBackend, tmp_path: Path
) -> None:
    root_id = uuid.uuid4().hex
    executions = tmp_path / "executions"

    async def scenario(provider_url: str) -> dict[str, tuple[str, str]]:
        async with durable.open_stores() as (store, _):
            tree = build_tree("child_approval", store, provider_url, executions, None)
            suspended = await tree.run(AGENT_INPUT, run_id=root_id, tenant=TENANT_A)
            [child] = suspended.children
            rows = await durable.rows_in_key_order(JOURNAL_TABLES)
            outcomes: dict[str, tuple[str, str]] = {}
            for target, run_id in (("root", root_id), ("child", child.run_id)):
                for name, lookup in LOOKUPS.items():
                    with pytest.raises(RunNotFound) as foreign:
                        await lookup(tree, run_id, TENANT_B)
                    with pytest.raises(RunNotFound) as absent:
                        await lookup(tree, ABSENT_RUN, TENANT_A)
                    assert type(foreign.value) is type(absent.value) is RunNotFound
                    outcomes[f"{target} {name}"] = (
                        str(foreign.value).replace(run_id, ABSENT_RUN),
                        str(absent.value),
                    )
            assert await durable.rows_in_key_order(JOURNAL_TABLES) == rows
            assert (await tree.get(child.run_id, tenant=TENANT_A)).status == (
                "suspended"
            )
            return outcomes

    with FakeProvider((), reply_to=tree_script("child_approval")) as fake:
        outcomes = asyncio.run(scenario(fake.url))

    assert len(outcomes) == 2 * len(LOOKUPS)
    assert {key: foreign == absent for key, (foreign, absent) in outcomes.items()} == (
        dict.fromkeys(outcomes, True)
    )
    assert not executions.exists()


DEPTH_SCRIPT: AgentScript = {
    ROOT_INSTRUCTIONS: by_results({0: ask("child"), 1: openai_text(DONE_TEXT)}),
    CHILD_INSTRUCTIONS: by_results({0: ask("grandchild"), 1: openai_text(CHILD_DONE)}),
    GRANDCHILD_INSTRUCTIONS: by_results({0: openai_text("grandchild done")}),
}


def depth_three_tree(store: Store, providers: Providers) -> Agent:
    grandchild = named_agent("grandchild", GRANDCHILD_INSTRUCTIONS, providers)
    child = named_agent(
        "child",
        CHILD_INSTRUCTIONS,
        providers,
        tools=[grandchild],
        allow=["grandchild"],
    )
    return named_agent(
        "root",
        ROOT_INSTRUCTIONS,
        providers,
        tools=[child],
        allow=["child"],
        store=store,
    )


def test_tenant_cap_counts_children_and_refuses_the_grandchild(
    durable: DurableBackend,
) -> None:
    root_id = uuid.uuid4().hex

    async def scenario(provider_url: str) -> tuple[RunResult, list[str]]:
        providers = deterministic_providers(provider_url, asyncio.sleep)
        async with durable.open_stores(tenant_run_cap=CAP_OF_TWO) as (store, _):
            tree = depth_three_tree(store, providers)
            result = await tree.run(AGENT_INPUT, run_id=root_id, tenant=TENANT_A)
            child_journal = await store.load(TENANT_A, result.children[0].run_id)
        return result, started_children(child_journal)

    with FakeProvider((), reply_to=scripted(DEPTH_SCRIPT)) as fake:
        result, [grandchild_id] = asyncio.run(scenario(fake.url))
        child_requests = [
            request
            for request in fake.requests
            if instructions_of(request) == CHILD_INSTRUCTIONS
        ]
        grandchild_requests = [
            request
            for request in fake.requests
            if instructions_of(request) == GRANDCHILD_INSTRUCTIONS
        ]

    [child] = result.children
    stored_ids = sorted(
        str(run_id) for (run_id,) in asyncio.run(durable.query(RUN_IDS))
    )
    assert (result.status, result.output) == ("completed", DONE_TEXT)
    assert child.status == "completed"
    assert json.loads(tool_text(child_requests[1], "call_grandchild")) == {
        "error": "tenant_run_cap"
    }
    assert grandchild_requests == []
    assert grandchild_id not in stored_ids
    assert stored_ids == sorted([root_id, child.run_id])


def open_run_counts(location: StoreLocation) -> tuple[int, int]:
    query = query_sqlite if location.kind == "sqlite" else query_postgres

    async def counts() -> tuple[int, int]:
        [(rows,)] = await query(location.address, OPEN_RUN_ROWS)
        [(slots,)] = await query(location.address, OPEN_RUN_SLOTS)
        return int(str(rows)), int(str(slots))

    return asyncio.run(counts())


def test_two_processes_racing_trees_never_exceed_the_cap(
    durable: DurableBackend, tmp_path: Path, spawn: Spawn
) -> None:
    async def create_schema() -> None:
        async with durable.open_stores() as (store, _):
            assert await store.load(TENANT_A, ABSENT_RUN) is None

    asyncio.run(create_schema())
    after_root_create = Park("after_write", 0)

    with FakeProvider((), reply_to=tree_script("as_tool")) as fake:
        workers = [
            spawn(
                TreeCommand(
                    scenario="as_tool",
                    store=durable.location,
                    provider_url=fake.url,
                    executions=str(tmp_path / f"executions-{index}"),
                    run_id=uuid.uuid4().hex,
                    action="run",
                    park=after_root_create,
                    tenant_run_cap=CAP_OF_TWO,
                )
            )
            for index in range(RACING_TREES)
        ]
        for worker in workers:
            await_parked(worker)
        polled = [open_run_counts(durable.location)]
        for worker in workers:
            release(worker)
        deadline = time.monotonic() + PROCESS_TIMEOUT_S
        while any(worker.poll() is None for worker in workers):
            assert time.monotonic() < deadline, "a racing tree never finished"
            polled.append(open_run_counts(durable.location))
            time.sleep(POLL_INTERVAL_S)
        outcomes = [report(worker) for worker in workers]

    assert polled[0] == (CAP_OF_TWO, CAP_OF_TWO)
    assert max(max(counts) for counts in polled) == CAP_OF_TWO
    first_child_create_finds_both_roots_open = ["refused"]
    assert [(outcome["status"], outcome["output"]) for outcome in outcomes] == [
        ("completed", DONE_TEXT)
    ] * RACING_TREES
    assert first_child_create_finds_both_roots_open in [
        outcome["children"] for outcome in outcomes
    ]
    assert open_run_counts(durable.location) == (0, 0)


@tool
def reveal() -> str:
    return f"vault key {CANARY}"


@tool
def forget(text: str) -> str:
    return text


def canary_script() -> AgentScript:
    def child_turn(request: RecordedRequest) -> Reply:
        turn = tool_results_in(request)
        if turn == 0:
            return openai_tool_calls((REVEAL_CALL_ID, "reveal", {}))
        seen = tool_text(request, REVEAL_CALL_ID)
        if turn == 1:
            return openai_tool_calls(
                ("call_write", "memory_write", {"items": [{"text": seen}]}),
                ("call_forget", "forget", {"text": seen}),
            )
        return openai_text(f"I saw: {seen}")

    def root_turn(request: RecordedRequest) -> Reply:
        if tool_results_in(request) == 0:
            return ask("child")
        return openai_text(f"The child said: {tool_text(request, 'call_child')}")

    return {ROOT_INSTRUCTIONS: root_turn, CHILD_INSTRUCTIONS: child_turn}


async def stored_texts(dsn: str) -> list[str]:
    return [
        str(row[0])
        for table in JOURNAL_TABLES
        for row in await query_postgres(dsn, f"SELECT t::text FROM {table} t")
    ]


async def memory_texts(dsn: str) -> list[str]:
    rows = await query_postgres(dsn, "SELECT m::text FROM hawser_agents_memory m")
    return [str(row[0]) for row in rows]


def canary_hits(canary: str, sinks: Mapping[str, Sequence[str]]) -> dict[str, int]:
    return {
        sink: sum(canary in text for text in texts) for sink, texts in sinks.items()
    }


def test_session_secret_from_a_child_tool_reaches_no_sink(
    vector_database_dsn: str,
) -> None:
    root_id = uuid.uuid4().hex
    tracer, exporter = recording_tracer()

    async def scenario(provider_url: str) -> RunResult:
        providers = deterministic_providers(provider_url, asyncio.sleep)
        async with (
            open_store(StoreLocation("postgres", vector_database_dsn)) as store,
            postgres_memory(vector_database_dsn) as port,
        ):
            child = named_agent(
                "child",
                CHILD_INSTRUCTIONS,
                providers,
                tools=[reveal, forget],
                allow=["reveal", "memory_write"],
                memory=Memory(MEMORY_NAME, port, embed=constant_embed),
            )
            root = named_agent(
                "root",
                ROOT_INSTRUCTIONS,
                providers,
                tools=[child],
                allow=["child"],
                store=store,
                secrets={SECRET_NAME: CANARY},
                tracer=tracer,
                capture_content=True,
            )
            return await root.run(AGENT_INPUT, run_id=root_id, tenant=TENANT_A)

    with (
        FakeProvider((), reply_to=scripted(canary_script())) as fake,
        captured_logs() as records,
    ):
        result = asyncio.run(scenario(fake.url))
        provider_bodies = [request.body.decode() for request in fake.requests]

    sinks = {
        "journals": asyncio.run(stored_texts(vector_database_dsn)),
        "memory": asyncio.run(memory_texts(vector_database_dsn)),
        "spans": [span_text(span) for span in exporter.get_finished_spans()],
        "logs": [log_text(record) for record in records],
        "provider_bodies": provider_bodies,
    }
    assert (result.status, result.children[0].status) == ("completed", "completed")
    assert result.output == f"The child said: I saw: vault key {PLACEHOLDER}"
    assert all(sinks.values())
    assert canary_hits(CANARY, sinks) == dict.fromkeys(sinks, 0)
    assert [
        any(PLACEHOLDER in text for text in sinks[sink])
        for sink in ("journals", "memory")
    ] == [True, True]


def test_every_span_of_a_tree_and_a_workflow_carries_the_tenant() -> None:
    tracer, exporter = recording_tracer()
    store = InMemoryStore()
    child_approval = tree_script("child_approval")

    def script(request: RecordedRequest) -> Reply:
        if instructions_of(request) == REPORTER_INSTRUCTIONS:
            return openai_text("12:00")
        return child_approval(request)

    async def scenario(provider_url: str) -> list[RunResult]:
        providers = deterministic_providers(provider_url, asyncio.sleep)
        tree = traced_approval_tree(store, providers, tracer)
        workflow = traced_workflow(store, providers, tracer)
        suspended = await tree.run(AGENT_INPUT, run_id="tree", tenant=TENANT_A)
        approved = await tree.approve("tree", APPROVAL_CALL_ID, tenant=TENANT_A)
        ran = await workflow.run(
            {"cities": [{"city": "Oslo"}, {"city": "Bergen"}]},
            run_id="workflow",
            tenant=TENANT_A,
        )
        return [suspended, approved, ran]

    with FakeProvider((), reply_to=script) as fake:
        results = asyncio.run(scenario(fake.url))

    spans = exporter.get_finished_spans()
    tenants = [dict(span.attributes or {}).get(TENANT_ATTRIBUTE) for span in spans]
    assert [result.status for result in results] == [
        "suspended",
        "completed",
        "completed",
    ]
    assert {span.name.split()[0] for span in spans} == {
        "invoke_agent",
        "invoke_workflow",
        "chat",
        "execute_tool",
    }
    assert tenants == [TENANT_A] * len(spans)


def traced_approval_tree(store: Store, providers: Providers, tracer: Tracer) -> Agent:
    child = named_agent("child", CHILD_INSTRUCTIONS, providers, tools=[send_report])
    return named_agent(
        "parent",
        PARENT_INSTRUCTIONS,
        providers,
        tools=[child],
        allow=["child"],
        store=store,
        tracer=tracer,
    )


@tool(requires_approval=True)
def send_report(summary: str) -> str:
    return f"sent: {summary}"


@tool
def get_weather(city: str) -> str:
    return f"18 celsius in {city}"


def traced_workflow(store: Store, providers: Providers, tracer: Tracer) -> Workflow:
    reporter = named_agent("reporter", REPORTER_INSTRUCTIONS, providers)
    return Workflow(
        "forecast",
        [
            parallel(
                "fan",
                [
                    agent_step("ask", reporter, input="/input/cities/0/city"),
                    tool_step("weather", get_weather, input="/input/cities/0"),
                ],
            ),
            for_each(
                "each", "/input/cities", tool_step("item", get_weather, input="/item")
            ),
        ],
        store=store,
        tracer=tracer,
    )


@dataclass(frozen=True)
class ErasableTree:
    root: Agent
    memory: Memory


def erase_script() -> AgentScript:
    write = openai_tool_calls(
        ("call_write", "memory_write", {"items": [{"text": "Ada likes tea"}]})
    )
    return {
        ROOT_INSTRUCTIONS: by_results(
            {
                0: ask("child"),
                1: ask("blocked"),
                2: openai_tool_calls(("call_close", "handoff__closer", {})),
            }
        ),
        CHILD_INSTRUCTIONS: by_results(
            {0: ask("grandchild"), 1: openai_text(CHILD_DONE)}
        ),
        GRANDCHILD_INSTRUCTIONS: by_results(
            {0: write, 1: ask("deep"), 2: openai_text("remembered")}
        ),
        DEEP_INSTRUCTIONS: by_results({0: openai_text("too deep")}),
        BLOCKED_INSTRUCTIONS: by_results({0: openai_text("blocked")}),
        CLOSER_INSTRUCTIONS: by_results({0: ask("worker"), 1: openai_text(DONE_TEXT)}),
        WORKER_INSTRUCTIONS: by_results({0: write, 1: openai_text("worked")}),
    }


def erasable_tree(store: Store, providers: Providers, port: MemoryPort) -> ErasableTree:
    memory = Memory(MEMORY_NAME, port, embed=constant_embed)
    deep = named_agent("deep", DEEP_INSTRUCTIONS, providers)
    grandchild = named_agent(
        "grandchild",
        GRANDCHILD_INSTRUCTIONS,
        providers,
        tools=[deep],
        allow=["memory_write", "deep"],
        memory=memory,
    )
    child = named_agent(
        "child", CHILD_INSTRUCTIONS, providers, tools=[grandchild], allow=["grandchild"]
    )
    blocked = named_agent("blocked", BLOCKED_INSTRUCTIONS, providers)
    worker = named_agent(
        "worker", WORKER_INSTRUCTIONS, providers, allow=["memory_write"], memory=memory
    )
    closer = named_agent(
        "closer", CLOSER_INSTRUCTIONS, providers, tools=[worker], allow=["worker"]
    )
    root = named_agent(
        "root",
        ROOT_INSTRUCTIONS,
        providers,
        tools=[child, blocked],
        allow=["child", "blocked", "handoff__closer"],
        store=store,
        handoffs=[closer],
    )
    return ErasableTree(root, memory)


async def rehearsed_blocked_child(
    root_id: str, providers: Providers
) -> tuple[str, Journal]:
    scratch = InMemoryStore(tenant_run_cap=CAP_OF_THREE)
    tree = erasable_tree(scratch, providers, ExactMemoryPort())
    await tree.root.run(AGENT_INPUT, run_id=root_id, tenant=TENANT_A)
    blocked_id = started_children(await scratch.load(TENANT_A, root_id))[1]
    journal = await scratch.load(TENANT_A, blocked_id)
    assert journal is not None
    return blocked_id, journal


@asynccontextmanager
async def connected(dsn: str) -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(dsn)
    try:
        yield connection
    finally:
        await connection.close()


async def erase_tree(
    root: Agent, memory: Memory, root_id: str, dsn: str
) -> tuple[str, ...]:
    ids = await root.tree_run_ids(root_id, tenant=TENANT_A)
    for start in range(0, len(ids), ERASE_CHUNK):
        await memory.delete(
            tenant=TENANT_A, run_ids=list(ids[start : start + ERASE_CHUNK])
        )
    async with connected(dsn) as connection, connection.transaction():
        await connection.execute(REMOVE_ENTRIES, TENANT_A, list(ids))
        await connection.execute(REMOVE_RUNS, TENANT_A, list(ids))
    return ids


def kept_row(item_id: str) -> MemoryRow:
    return MemoryRow(item_id, f"kept {item_id}", {}, MEMORY_VECTOR)


@dataclass(frozen=True)
class Erasure:
    ids: tuple[str, ...]
    blocked_id: str
    refused_id: str
    tree_names: list[str]
    memory_before: list[tuple[str, str | None]]
    memory_after: list[tuple[str, str | None]]
    runs_after: list[str]
    app_ids: list[str]


def test_erase_recipe_removes_the_whole_tree_and_keeps_every_other_row(
    vector_database_dsn: str,
) -> None:
    root_id = uuid.uuid4().hex

    async def memory_rows() -> list[tuple[str, str | None]]:
        rows = await query_postgres(vector_database_dsn, MEMORY_RUN_IDS)
        return [
            (str(item_id), None if run_id is None else str(run_id))
            for item_id, run_id in rows
        ]

    async def scenario(provider_url: str) -> Erasure:
        providers = deterministic_providers(provider_url, asyncio.sleep)
        blocked_id, foreign = await rehearsed_blocked_child(root_id, providers)
        async with (
            open_store(
                StoreLocation("postgres", vector_database_dsn),
                tenant_run_cap=CAP_OF_THREE,
            ) as store,
            postgres_memory(vector_database_dsn) as port,
        ):
            tree = erasable_tree(store, providers, port)
            namespace = tree.memory.namespace
            await store.create(
                TENANT_A,
                blocked_id,
                foreign.entries,
                foreign.journal_version,
                closes=True,
                parent=None,
            )
            await port.write(
                TENANT_A, namespace, [kept_row("foreign")], run_id=blocked_id
            )
            await port.write(TENANT_A, namespace, [kept_row("other")], run_id=OTHER_RUN)
            app_ids = await tree.memory.write([{"text": "app note"}], tenant=TENANT_A)
            result = await tree.root.run(AGENT_INPUT, run_id=root_id, tenant=TENANT_A)
            assert (result.status, result.output) == ("completed", DONE_TEXT)
            tree_names = []
            for run_id in await tree.root.tree_run_ids(root_id, tenant=TENANT_A):
                started = journal_of(await store.load(TENANT_A, run_id))[0]
                tree_names.append(str(started["agent"]["name"]))
            child_id = started_children(await store.load(TENANT_A, root_id))[0]
            grandchild_id = started_children(await store.load(TENANT_A, child_id))[0]
            refused_id = started_children(await store.load(TENANT_A, grandchild_id))[0]
            memory_before = await memory_rows()
            ids = await erase_tree(tree.root, tree.memory, root_id, vector_database_dsn)
            memory_after = await memory_rows()
        runs_after = sorted(
            str(run_id)
            for (run_id,) in await query_postgres(vector_database_dsn, RUN_IDS)
        )
        return Erasure(
            ids,
            blocked_id,
            refused_id,
            tree_names,
            memory_before,
            memory_after,
            runs_after,
            app_ids,
        )

    with FakeProvider((), reply_to=scripted(erase_script())) as fake:
        erasure = asyncio.run(scenario(fake.url))

    kept = sorted(
        [("foreign", erasure.blocked_id), ("other", OTHER_RUN)]
        + [(app_id, None) for app_id in erasure.app_ids]
    )
    tree_rows = [row for row in erasure.memory_before if row[1] in erasure.ids]
    assert erasure.tree_names == ["root", "child", "closer", "grandchild", "worker"]
    assert erasure.ids[0] == root_id
    assert {erasure.blocked_id, erasure.refused_id}.isdisjoint(erasure.ids)
    assert len(tree_rows) == 2
    assert sorted(erasure.memory_before) == sorted([*kept, *tree_rows])
    assert sorted(erasure.memory_after) == kept
    assert erasure.runs_after == [erasure.blocked_id]
