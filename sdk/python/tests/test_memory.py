import asyncio
import json
import logging
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import pytest
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    Reply,
    openai_text,
    openai_tool_calls,
)
from memory_port import ExactMemoryPort
from store_harness import query_postgres
from tracing_harness import captured_logs, log_text, record_event, recording_tracer

from hawser_agents import (
    Agent,
    AgentMismatch,
    InMemoryStore,
    InvalidTenant,
    Memory,
    MemoryHit,
    MemoryPort,
    MemoryRow,
    MemoryUnavailable,
    MigrationReport,
    Permissions,
    PostgresMemory,
    ProviderConfig,
    Providers,
    Rule,
)
from hawser_agents.memory import MemoryFilter, MemoryHits
from hawser_agents.stores import Store

KEY = "sk-memory-7c41"
MODEL = "gpt-5.5"
TENANT_A = "acme"
TENANT_B = "globex"
MEMORY_NAME = "notes"
DEFAULT_NAMESPACE = "default"
KEYWORDS = ("tea", "coffee", "berlin", "prague")
BIAS = 0.1
DIMS = len(KEYWORDS) + 1
OTHER_DIMS = 8
GRANTED = Permissions(allow=[Rule("memory_write"), Rule("memory_search")])
WRITER_RUN = "run-writer"
READER_RUN = "run-reader"
NEXT_RUN = "run-next"
TEA = "Ada likes tea"
COFFEE = "Ada likes coffee"
BERLIN = "Ada lives in Berlin"
GREEN_TEA = "Ada likes green tea"
FAVOURITE = "fav-drink"
CANARY = "canary-5f0c2b9e7d41"
SHORT_TIMEOUT_S = 0.1
SLOWER_THAN_TIMEOUT_S = 1.0
MAX_ITEMS = 100
TEXT_MAX_BYTES = 16 * 1024
MAX_K = 50
STORED_ROWS = (
    "SELECT tenant, namespace, text, run_id FROM hawser_agents_memory ORDER BY text"
)
STORED_ROW_COUNT = "SELECT count(*) FROM hawser_agents_memory"
CANARY_ROWS = (
    "SELECT count(*) FROM hawser_agents_memory "
    f"WHERE strpos(text, '{CANARY}') > 0 OR strpos(metadata::text, '{CANARY}') > 0"
)
SEARCH_SPAN = "execute_tool memory_search"


def vector_of(text: str) -> list[float]:
    lowered = text.lower()
    return [1.0 if word in lowered else 0.0 for word in KEYWORDS] + [BIAS]


async def keyword_embed(texts: Sequence[str]) -> Sequence[Sequence[float]]:
    return [vector_of(text) for text in texts]


class EmbedderDown(Exception):
    pass


Vectors = Sequence[Sequence[float]]


async def refuse_embedding() -> None:
    raise EmbedderDown("embedding service refused the request")


async def stall_embedding() -> None:
    await asyncio.sleep(SLOWER_THAN_TIMEOUT_S)


async def lose_vectors() -> Vectors:
    return []


class Embedder:
    def __init__(
        self, fault: Callable[[], Awaitable[Vectors | None]] | None = None
    ) -> None:
        self.texts: list[str] = []
        self._fault = fault

    async def __call__(self, texts: Sequence[str]) -> Vectors:
        self.texts.extend(texts)
        fault, self._fault = self._fault, None
        faulted = None if fault is None else await fault()
        if faulted is not None:
            return faulted
        return [vector_of(text) for text in texts]


class CountingPort:
    def __init__(self, target: MemoryPort) -> None:
        self.target = target
        self.calls: list[str] = []

    async def write(
        self,
        tenant: str,
        namespace: str,
        items: Sequence[MemoryRow],
        *,
        run_id: str | None,
    ) -> list[str]:
        self.calls.append("write")
        return await self.target.write(tenant, namespace, items, run_id=run_id)

    async def search(
        self,
        tenant: str,
        namespace: str,
        vector: Sequence[float],
        k: int,
        filter: MemoryFilter | None,
    ) -> list[MemoryHit]:
        self.calls.append("search")
        return await self.target.search(tenant, namespace, vector, k, filter)

    async def delete(
        self,
        tenant: str,
        namespace: str,
        *,
        ids: Sequence[str] | None,
        run_ids: Sequence[str] | None,
    ) -> int:
        self.calls.append("delete")
        return await self.target.delete(tenant, namespace, ids=ids, run_ids=run_ids)

    async def migrate(self, *, dry_run: bool = False) -> MigrationReport:
        return await self.target.migrate(dry_run=dry_run)


class FallbackPort(CountingPort):
    async def search(
        self,
        tenant: str,
        namespace: str,
        vector: Sequence[float],
        k: int,
        filter: MemoryFilter | None,
    ) -> list[MemoryHit]:
        hits = await super().search(tenant, namespace, vector, k, filter)
        return MemoryHits(hits, fallback=True)


class Interrupted(Exception):
    pass


class InterruptedBeforeCompletionStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.interrupted = False

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        completes = any(
            json.loads(entry)["type"] == "run_completed" for entry in entries
        )
        if completes and not self.interrupted:
            self.interrupted = True
            raise Interrupted("the worker stopped")
        await super().append(tenant, run_id, epoch, seq, entries, closes)


def providers(fake: FakeProvider) -> Providers:
    config = ProviderConfig(base_url=fake.url, api_key=KEY)
    return Providers(openai=config, anthropic=config)


def memory_agent(
    fake: FakeProvider, memory: Memory | None, store: Store, **options: Any
) -> Agent:
    return Agent(
        "assistant",
        MODEL,
        "Remember what the user tells you.",
        **{
            "store": store,
            "providers": providers(fake),
            "permissions": GRANTED,
            "memory": memory,
            **options,
        },
    )


def write_call(*items: str | Mapping[str, object]) -> Reply:
    written = [{"text": item} if isinstance(item, str) else item for item in items]
    return openai_tool_calls(("call_write", "memory_write", {"items": written}))


def search_call(query: str) -> Reply:
    return openai_tool_calls(("call_search", "memory_search", {"query": query}))


def tool_output(request: RecordedRequest) -> Any:
    message: dict[str, object] = json.loads(request.body)["messages"][-1]
    assert message["role"] == "tool"
    return json.loads(str(message["content"]))


def hit_texts(request: RecordedRequest) -> list[str]:
    return [hit["text"] for hit in tool_output(request)["hits"]]


@asynccontextmanager
async def postgres_port(dsn: str, dimensions: int = DIMS) -> AsyncIterator[MemoryPort]:
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    try:
        port = PostgresMemory(pool, dimensions=dimensions)
        await port.migrate()
        yield port
    finally:
        await pool.close()


def stored(dsn: str, query: str) -> list[tuple[Any, ...]]:
    return asyncio.run(query_postgres(dsn, query))


def test_granted_write_then_search_finds_the_facts_of_the_writer_run(
    vector_database_dsn: str,
) -> None:
    replies = (
        write_call(TEA, BERLIN),
        openai_text("Saved."),
        search_call("Which tea?"),
        openai_text("Tea."),
    )

    async def scenario(fake: FakeProvider) -> None:
        async with postgres_port(vector_database_dsn) as port:
            memory = Memory(MEMORY_NAME, port, embed=keyword_embed)
            agent = memory_agent(fake, memory, InMemoryStore())
            written = await agent.run("Remember", run_id=WRITER_RUN, tenant=TENANT_A)
            read = await agent.run("Recall", run_id=READER_RUN, tenant=TENANT_A)
            assert (written.status, read.status) == ("completed", "completed")

    with FakeProvider(replies) as fake:
        asyncio.run(scenario(fake))
        written_ids = tool_output(fake.requests[1])["ids"]
        hits = tool_output(fake.requests[3])["hits"]

    assert len(written_ids) == 2
    assert [hit["text"] for hit in hits] == [TEA, BERLIN]
    assert [hit["id"] for hit in hits] == written_ids
    assert hits[0]["score"] > hits[1]["score"]
    assert [hit["metadata"] for hit in hits] == [{}, {}]
    assert stored(vector_database_dsn, STORED_ROWS) == [
        (TENANT_A, DEFAULT_NAMESPACE, TEA, WRITER_RUN),
        (TENANT_A, DEFAULT_NAMESPACE, BERLIN, WRITER_RUN),
    ]


def test_ungranted_memory_tools_never_reach_the_embedder_or_adapter() -> None:
    port = CountingPort(ExactMemoryPort())
    embedder = Embedder()
    store = InMemoryStore()

    async def scenario(fake: FakeProvider) -> list[dict[str, Any]]:
        memory = Memory(MEMORY_NAME, port, embed=embedder)
        agent = memory_agent(fake, memory, store, permissions=None)
        result = await agent.run("Remember", run_id=WRITER_RUN, tenant=TENANT_A)
        assert result.status == "completed"
        journal = await store.load(TENANT_A, WRITER_RUN)
        assert journal is not None
        return [json.loads(entry) for entry in journal.entries]

    with FakeProvider((write_call(TEA), openai_text("Not allowed."))) as fake:
        entries = asyncio.run(scenario(fake))

    denied = [entry["tool"] for entry in entries if entry["type"] == "tool_denied"]
    assert denied == ["memory_write"]
    assert (port.calls, embedder.texts) == ([], [])


def test_runs_of_two_users_in_one_tenant_never_see_each_others_facts(
    vector_database_dsn: str,
) -> None:
    replies = (
        write_call(TEA),
        openai_text("Saved."),
        search_call("tea"),
        openai_text("Nothing."),
        search_call("tea"),
        openai_text("Tea."),
    )

    async def scenario(fake: FakeProvider) -> None:
        async with postgres_port(vector_database_dsn) as port:
            memory = Memory(MEMORY_NAME, port, embed=keyword_embed)
            agent = memory_agent(fake, memory, InMemoryStore())
            await agent.run("Remember", tenant=TENANT_A, memory_namespace="u1")
            await agent.run("Recall", tenant=TENANT_A, memory_namespace="u2")
            await agent.run("Recall", tenant=TENANT_A, memory_namespace="u1")

    with FakeProvider(replies) as fake:
        asyncio.run(scenario(fake))
        other_user_hits = hit_texts(fake.requests[3])
        own_hits = hit_texts(fake.requests[5])

    assert (other_user_hits, own_hits) == ([], [TEA])


def test_tenant_search_never_returns_another_tenants_identical_fact(
    vector_database_dsn: str,
) -> None:
    replies = (
        write_call(TEA),
        openai_text("Saved."),
        write_call(TEA),
        openai_text("Saved."),
        search_call("tea"),
        openai_text("Tea."),
    )

    async def scenario(fake: FakeProvider) -> None:
        async with postgres_port(vector_database_dsn) as port:
            memory = Memory(MEMORY_NAME, port, embed=keyword_embed)
            agent = memory_agent(fake, memory, InMemoryStore())
            await agent.run("Remember", tenant=TENANT_A)
            await agent.run("Remember", tenant=TENANT_B)
            await agent.run("Recall", tenant=TENANT_B)

    with FakeProvider(replies) as fake:
        asyncio.run(scenario(fake))
        tenant_a_ids = tool_output(fake.requests[1])["ids"]
        tenant_b_ids = tool_output(fake.requests[3])["ids"]
        hit_ids = [hit["id"] for hit in tool_output(fake.requests[5])["hits"]]

    assert hit_ids == tenant_b_ids
    assert set(hit_ids).isdisjoint(tenant_a_ids)


def test_session_secret_written_by_the_model_never_reaches_the_adapter(
    vector_database_dsn: str,
) -> None:
    embedder = Embedder()
    leaked = {"text": f"my token is {CANARY}", "metadata": {"source": CANARY}}

    async def scenario(fake: FakeProvider) -> None:
        async with postgres_port(vector_database_dsn) as port:
            memory = Memory(MEMORY_NAME, port, embed=embedder)
            agent = memory_agent(
                fake, memory, InMemoryStore(), secrets={"token": CANARY}
            )
            result = await agent.run("Remember", tenant=TENANT_A)
            assert result.status == "completed"

    with FakeProvider((write_call(leaked), openai_text("Saved."))) as fake:
        asyncio.run(scenario(fake))

    assert stored(vector_database_dsn, STORED_ROW_COUNT) == [(1,)]
    assert stored(vector_database_dsn, CANARY_ROWS) == [(0,)]
    assert len(embedder.texts) == 1
    assert CANARY not in embedder.texts[0]


@pytest.mark.parametrize(
    "fault", ["closed_pool", "slow_embedder", "failing_embedder", "short_embedder"]
)
def test_memory_fault_becomes_an_error_result_and_the_run_goes_on(
    fault: str, vector_database_dsn: str
) -> None:
    replies = (
        write_call(TEA),
        openai_text("Could not save."),
        write_call(TEA),
        openai_text("Saved."),
    )
    faults = {
        "closed_pool": (None, "InterfaceError"),
        "slow_embedder": (stall_embedding, "TimeoutError"),
        "failing_embedder": (refuse_embedding, "EmbedderDown"),
        "short_embedder": (lose_vectors, "MemoryUnavailable"),
    }
    embedder_fault, cause_class = faults[fault]

    async def scenario(fake: FakeProvider) -> tuple[str | None, str | None]:
        closed_pool = await asyncpg.create_pool(vector_database_dsn, min_size=1)
        await closed_pool.close()
        async with postgres_port(vector_database_dsn) as healthy:
            broken = PostgresMemory(closed_pool, dimensions=DIMS)
            port = CountingPort(broken if fault == "closed_pool" else healthy)
            memory = Memory(
                MEMORY_NAME,
                port,
                embed=Embedder(embedder_fault),
                timeout_s=SHORT_TIMEOUT_S,
            )
            agent = memory_agent(fake, memory, InMemoryStore())
            faulted = await agent.run("Remember", run_id=WRITER_RUN, tenant=TENANT_A)
            port.target = healthy
            recovered = await agent.run("Remember", run_id=NEXT_RUN, tenant=TENANT_A)
            return faulted.output, recovered.output

    with FakeProvider(replies) as fake, captured_logs() as records:
        outputs = asyncio.run(scenario(fake))
        faulted_output = tool_output(fake.requests[1])
        recovered_ids = tool_output(fake.requests[3])["ids"]

    [warning] = [
        record for record in records if record_event(record) == "memory_unavailable"
    ]
    assert outputs == ("Could not save.", "Saved.")
    assert faulted_output == {"error": "memory_unavailable"}
    assert len(recovered_ids) == 1
    assert warning.levelno == logging.WARNING
    assert {
        name: getattr(warning, name)
        for name in ("namespace", "class", "run_id", "tenant")
    } == {
        "namespace": DEFAULT_NAMESPACE,
        "class": cause_class,
        "run_id": WRITER_RUN,
        "tenant": TENANT_A,
    }
    assert all(TEA not in log_text(record) for record in records)


def test_vector_of_other_dimensions_is_an_error_result_without_rows(
    vector_database_dsn: str,
) -> None:
    async def scenario(fake: FakeProvider) -> None:
        async with postgres_port(vector_database_dsn, OTHER_DIMS) as port:
            memory = Memory(MEMORY_NAME, port, embed=keyword_embed)
            agent = memory_agent(fake, memory, InMemoryStore())
            result = await agent.run("Remember", tenant=TENANT_A)
            assert result.status == "completed"

    with FakeProvider((write_call(TEA), openai_text("Could not save."))) as fake:
        asyncio.run(scenario(fake))
        output = tool_output(fake.requests[1])

    assert output == {"error": "memory_dimension_mismatch"}
    assert stored(vector_database_dsn, STORED_ROW_COUNT) == [(0,)]


def test_model_write_to_an_id_of_another_run_keeps_the_original(
    vector_database_dsn: str,
) -> None:
    replies = (
        write_call({"id": FAVOURITE, "text": TEA}),
        openai_text("Saved."),
        write_call({"id": FAVOURITE, "text": COFFEE}),
        openai_text("Could not save."),
    )

    async def scenario(fake: FakeProvider) -> None:
        async with postgres_port(vector_database_dsn) as port:
            memory = Memory(MEMORY_NAME, port, embed=keyword_embed)
            agent = memory_agent(fake, memory, InMemoryStore())
            await agent.run("Remember", run_id=WRITER_RUN, tenant=TENANT_A)
            await agent.run("Overwrite", run_id=NEXT_RUN, tenant=TENANT_A)

    with FakeProvider(replies) as fake:
        asyncio.run(scenario(fake))
        output = tool_output(fake.requests[3])

    assert output == {"error": "memory_id_exists"}
    assert stored(vector_database_dsn, STORED_ROWS) == [
        (TENANT_A, DEFAULT_NAMESPACE, TEA, WRITER_RUN)
    ]


async def write_too_many(memory: Memory) -> object:
    items = [{"text": TEA} for _ in range(MAX_ITEMS + 1)]
    return await memory.write(items, tenant=TENANT_A)


async def write_too_long(memory: Memory) -> object:
    return await memory.write([{"text": "t" * (TEXT_MAX_BYTES + 1)}], tenant=TENANT_A)


async def search_too_many(memory: Memory) -> object:
    return await memory.search("tea", tenant=TENANT_A, k=MAX_K + 1)


async def delete_both_lists(memory: Memory) -> object:
    return await memory.delete(tenant=TENANT_A, ids=["a"], run_ids=[WRITER_RUN])


async def write_to_bad_namespace(memory: Memory) -> object:
    return await memory.write([{"text": TEA}], tenant=TENANT_A, namespace="a/b")


async def search_without_tenant(memory: Memory) -> object:
    return await memory.search("tea", tenant="")


@pytest.mark.parametrize(
    ("call", "rejection"),
    [
        (write_too_many, ValueError),
        (write_too_long, ValueError),
        (search_too_many, ValueError),
        (delete_both_lists, ValueError),
        (write_to_bad_namespace, ValueError),
        (search_without_tenant, InvalidTenant),
    ],
)
def test_app_call_outside_the_limits_is_refused_before_any_embed_or_adapter_call(
    call: Callable[[Memory], Coroutine[Any, Any, object]], rejection: type[Exception]
) -> None:
    port = CountingPort(ExactMemoryPort())
    embedder = Embedder()
    memory = Memory(MEMORY_NAME, port, embed=embedder)

    with pytest.raises(rejection):
        asyncio.run(call(memory))

    assert (port.calls, embedder.texts) == ([], [])


def test_app_write_replaces_a_run_written_fact_and_delete_removes_it() -> None:
    port = ExactMemoryPort()
    memory = Memory(MEMORY_NAME, port, embed=keyword_embed)

    async def scenario() -> tuple[list[str], list[MemoryHit], int, list[MemoryHit]]:
        await port.write(
            TENANT_A,
            DEFAULT_NAMESPACE,
            [MemoryRow(FAVOURITE, TEA, {}, vector_of(TEA))],
            run_id=WRITER_RUN,
        )
        ids = await memory.write(
            [{"id": FAVOURITE, "text": COFFEE, "metadata": {"by": "app"}}],
            tenant=TENANT_A,
        )
        replaced = await memory.search("coffee", tenant=TENANT_A)
        deleted = await memory.delete(tenant=TENANT_A, ids=[FAVOURITE])
        return ids, replaced, deleted, await memory.search("coffee", tenant=TENANT_A)

    ids, replaced, deleted, remaining = asyncio.run(scenario())

    assert ids == [FAVOURITE]
    assert [(hit.id, hit.text, hit.metadata) for hit in replaced] == [
        (FAVOURITE, COFFEE, {"by": "app"})
    ]
    assert (deleted, remaining) == (1, [])


BUSY_BACKENDS = (
    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
    "AND pid <> pg_backend_pid() AND state <> 'idle'"
)
SETTLE_POLL_S = 0.02
SETTLE_TIMEOUT_S = 5


def test_app_write_that_timed_out_never_commits_afterwards(
    vector_database_dsn: str,
) -> None:
    async def scenario() -> None:
        async with postgres_port(vector_database_dsn) as port:
            memory = Memory(
                MEMORY_NAME, port, embed=keyword_embed, timeout_s=SHORT_TIMEOUT_S
            )
            await memory.search(TEA, tenant=TENANT_A)
            blocker = await asyncpg.connect(vector_database_dsn)
            try:
                await blocker.execute("BEGIN")
                await blocker.execute(
                    "LOCK TABLE hawser_agents_memory_namespaces IN ACCESS EXCLUSIVE MODE"
                )
                with pytest.raises(MemoryUnavailable):
                    await memory.write([{"text": TEA}], tenant=TENANT_A)
                await blocker.execute("ROLLBACK")
            finally:
                await blocker.close()
            async with asyncio.timeout(SETTLE_TIMEOUT_S):
                while (await query_postgres(vector_database_dsn, BUSY_BACKENDS))[0][0]:
                    await asyncio.sleep(SETTLE_POLL_S)

    asyncio.run(scenario())

    assert stored(vector_database_dsn, STORED_ROW_COUNT) == [(0,)]


def test_app_write_without_ids_returns_the_ids_it_stored() -> None:
    memory = Memory(MEMORY_NAME, ExactMemoryPort(), embed=keyword_embed)

    async def scenario() -> tuple[list[str], list[MemoryHit]]:
        ids = await memory.write([{"text": TEA}, {"text": BERLIN}], tenant=TENANT_A)
        return ids, await memory.search("tea", tenant=TENANT_A)

    ids, hits = asyncio.run(scenario())

    assert len(set(ids)) == 2
    assert [hit.id for hit in hits] == ids


def test_resumed_run_takes_the_search_result_from_the_journal() -> None:
    port = CountingPort(ExactMemoryPort())
    store = InterruptedBeforeCompletionStore()
    replies = (search_call("tea"), openai_text("Tea."), openai_text("Tea."))

    async def scenario(fake: FakeProvider) -> str | None:
        memory = Memory(MEMORY_NAME, port, embed=keyword_embed)
        await memory.write([{"text": TEA}], tenant=TENANT_A)
        with pytest.raises(Interrupted):
            await memory_agent(fake, memory, store).run(
                "Recall", run_id=READER_RUN, tenant=TENANT_A
            )
        await memory.write([{"text": GREEN_TEA}], tenant=TENANT_A)
        resumed_memory = Memory(MEMORY_NAME, port, embed=keyword_embed)
        resumed = await memory_agent(fake, resumed_memory, store).resume(
            READER_RUN, tenant=TENANT_A
        )
        return resumed.output

    with FakeProvider(replies) as fake:
        output = asyncio.run(scenario(fake))
        interrupted_request, resumed_request = fake.requests[1], fake.requests[2]

    assert output == "Tea."
    assert hit_texts(interrupted_request) == [TEA]
    assert resumed_request.body == interrupted_request.body
    assert port.calls == ["write", "search", "write"]


@pytest.mark.parametrize("bound_memory", [None, "journal"])
def test_resume_without_the_journaled_memory_is_an_agent_mismatch(
    bound_memory: str | None,
) -> None:
    store = InterruptedBeforeCompletionStore()
    replies = (search_call("tea"), openai_text("Tea."))

    async def scenario(fake: FakeProvider) -> None:
        memory = Memory(MEMORY_NAME, ExactMemoryPort(), embed=keyword_embed)
        with pytest.raises(Interrupted):
            await memory_agent(fake, memory, store).run(
                "Recall", run_id=READER_RUN, tenant=TENANT_A
            )
        rebound = (
            None
            if bound_memory is None
            else Memory(bound_memory, ExactMemoryPort(), embed=keyword_embed)
        )
        with pytest.raises(AgentMismatch, match=MEMORY_NAME):
            await memory_agent(fake, rebound, store).resume(READER_RUN, tenant=TENANT_A)

    with FakeProvider(replies) as fake:
        asyncio.run(scenario(fake))
        requests = len(fake.requests)

    assert requests == len(replies)


def test_memory_search_span_names_namespace_fallback_and_tenant() -> None:
    tracer, exporter = recording_tracer()
    memory = Memory(MEMORY_NAME, FallbackPort(ExactMemoryPort()), embed=keyword_embed)

    async def scenario(fake: FakeProvider) -> None:
        agent = memory_agent(fake, memory, InMemoryStore(), tracer=tracer)
        await agent.run("Recall", tenant=TENANT_A, memory_namespace="team-7")

    with FakeProvider((search_call("tea"), openai_text("Nothing."))) as fake:
        asyncio.run(scenario(fake))

    [span] = [s for s in exporter.get_finished_spans() if s.name == SEARCH_SPAN]
    attributes = dict(span.attributes or {})
    assert {
        name: attributes.get(name)
        for name in (
            "hawser_agents.memory.namespace",
            "hawser_agents.memory.fallback",
            "hawser_agents.tenant",
        )
    } == {
        "hawser_agents.memory.namespace": "team-7",
        "hawser_agents.memory.fallback": True,
        "hawser_agents.tenant": TENANT_A,
    }
