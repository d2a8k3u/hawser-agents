import asyncio
import json
import logging
import math
import re
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol, TypeVar

from hawser_agents.bounds import bounded_seconds
from hawser_agents.core import (
    check_input,
    check_tenant,
    doc_array,
    doc_object,
    doc_string,
)
from hawser_agents.errors import (
    CoreDefect,
    HawserAgentsError,
    MemoryDimensionMismatch,
    MemoryExtensionMissing,
    MemoryUnavailable,
    StoreSchemaNewer,
    StoreSchemaOutdated,
)
from hawser_agents.stores.contract import EMPTY_STORE_VERSION, MigrationReport
from hawser_agents.stores.postgres import (
    MIGRATE_ACTION,
    MIGRATE_COMMAND,
    Pool,
    Queries,
    transient_failures_as_unavailable,
)
from hawser_agents.tracing import LogRecord, log_event

EXACT_SCAN_MAX_ITEMS = 5000
FILTERED_HNSW_EF_SEARCH = 100
UNFILTERED_HNSW_EF_SEARCH = 400
HNSW_MAX_SCAN_TUPLES = 100_000
HNSW_SCAN_MEM_MULTIPLIER = 4
FALLBACK_SCAN_MAX_ROWS = HNSW_MAX_SCAN_TUPLES
PIN_INDEX_ORDER = "SET LOCAL enable_sort = off"
PIN_CUSTOM_PLAN = "SET LOCAL plan_cache_mode = force_custom_plan"


def hnsw_scan_settings(ef_search: int) -> tuple[str, ...]:
    return (
        "SET LOCAL hnsw.iterative_scan = strict_order",
        f"SET LOCAL hnsw.ef_search = {ef_search}",
        f"SET LOCAL hnsw.max_scan_tuples = {HNSW_MAX_SCAN_TUPLES}",
        f"SET LOCAL hnsw.scan_mem_multiplier = {HNSW_SCAN_MEM_MULTIPLIER}",
    )


FILTERED_HNSW_SCAN_SETTINGS = (
    *hnsw_scan_settings(FILTERED_HNSW_EF_SEARCH),
    PIN_CUSTOM_PLAN,
)
UNFILTERED_HNSW_SCAN_SETTINGS = (
    *hnsw_scan_settings(UNFILTERED_HNSW_EF_SEARCH),
    PIN_INDEX_ORDER,
    PIN_CUSTOM_PLAN,
)
MIN_DIMENSIONS = 1
MAX_DIMENSIONS = 2000
MAX_DELETE_TARGETS = 1000
MEMORY_SCHEMA_VERSION = 1
MIN_EXTENSION_VERSION = (0, 8, 0)
EXTENSION_VERSION = re.compile(r"(\d+)\.(\d+)(?:\.(\d+))?")
CREATE_EXTENSION_COMMAND = "CREATE EXTENSION vector"
UPDATE_EXTENSION_COMMAND = "ALTER EXTENSION vector UPDATE"
DEFAULT_NAMESPACE = "default"
DEFAULT_TIMEOUT_S = 10.0
MEMORY_NAME = re.compile(r"[A-Za-z0-9_-]{1,48}")
MEMORY_NAMESPACE = re.compile(r"[A-Za-z0-9._-]{1,64}")
PORT_OPERATIONS = ("write", "search", "delete", "migrate")
DEFAULT_K = 5
MEMORY_UNAVAILABLE = "memory_unavailable"
MEMORY_WRITE = "write"
MEMORY_SEARCH = "search"
MEMORY_SEARCH_FALLBACK = "memory_search_fallback"
CREATE_MEMORY_SCHEMA_STEP = f"create memory schema version {MEMORY_SCHEMA_VERSION}"
INDEX_LOCK_TIMEOUT = "2s"

SELECT_EXTENSION_VERSION = (
    "SELECT extversion FROM pg_extension WHERE extname = 'vector'"
)
MEMORY_MARKER_EXISTS = "SELECT to_regclass('hawser_agents_memory_schema') IS NOT NULL"
SELECT_MEMORY_SCHEMA_VERSION = "SELECT version FROM hawser_agents_memory_schema"
LOCK_MEMORY_SCHEMA = (
    "SELECT pg_advisory_xact_lock(hashtext('hawser_agents_memory_schema'))"
)
BOUND_INDEX_LOCK_WAIT = f"SET LOCAL lock_timeout = '{INDEX_LOCK_TIMEOUT}'"
CREATE_MEMORY_SCHEMA = f"""
CREATE TABLE hawser_agents_memory_namespaces (
    tenant text NOT NULL,
    namespace text NOT NULL,
    dims smallint NOT NULL CHECK (dims BETWEEN {MIN_DIMENSIONS} AND {MAX_DIMENSIONS}),
    items integer NOT NULL CHECK (items >= 0),
    PRIMARY KEY (tenant, namespace)
);
CREATE TABLE hawser_agents_memory (
    tenant text NOT NULL,
    namespace text NOT NULL,
    id text NOT NULL,
    text text NOT NULL,
    metadata jsonb NOT NULL,
    dims smallint NOT NULL,
    embedding vector NOT NULL,
    run_id text NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, namespace, id),
    FOREIGN KEY (tenant, namespace) REFERENCES hawser_agents_memory_namespaces
);
CREATE INDEX hawser_agents_memory_run ON hawser_agents_memory (tenant, namespace, run_id)
    WHERE run_id IS NOT NULL;
CREATE INDEX hawser_agents_memory_metadata ON hawser_agents_memory
    USING gin (metadata jsonb_path_ops);
CREATE TABLE hawser_agents_memory_schema (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    version integer NOT NULL
);
INSERT INTO hawser_agents_memory_schema (version) VALUES ({MEMORY_SCHEMA_VERSION})
"""
LOCK_NAMESPACE = """
INSERT INTO hawser_agents_memory_namespaces AS held (tenant, namespace, dims, items)
VALUES ($1, $2, $3, 0)
ON CONFLICT (tenant, namespace) DO UPDATE SET items = held.items
WHERE held.tenant = $1 AND held.namespace = $2 AND held.dims = $3
RETURNING dims
"""
SELECT_NAMESPACE_DIMS = """
SELECT dims FROM hawser_agents_memory_namespaces
WHERE tenant = $1 AND namespace = $2
"""
WRITE_ITEMS = """
WITH ins AS (
    INSERT INTO hawser_agents_memory
        (tenant, namespace, id, text, metadata, dims, embedding, run_id)
    SELECT $1, $2, item.id, item.text, item.metadata::jsonb, {dimensions},
        item.embedding::vector({dimensions}), $3::text
    FROM unnest($4::text[], $5::text[], $6::text[], $7::text[])
        AS item(id, text, metadata, embedding)
    ON CONFLICT (tenant, namespace, id) DO UPDATE SET
        text = EXCLUDED.text,
        metadata = EXCLUDED.metadata,
        embedding = EXCLUDED.embedding,
        run_id = EXCLUDED.run_id,
        created_at = now()
    {replaceable}
    RETURNING id, (xmax = 0) AS new
)
UPDATE hawser_agents_memory_namespaces
SET items = items + (SELECT count(*) FILTER (WHERE new) FROM ins)
WHERE tenant = $1 AND namespace = $2
RETURNING (SELECT array_agg(id) FROM ins)
"""
ANY_ROW = ""
ROW_OF_THE_SAME_RUN = "WHERE hawser_agents_memory.run_id = EXCLUDED.run_id"
SEARCH_EXACT = """
WITH ns AS (
    SELECT items, dims FROM hawser_agents_memory_namespaces
    WHERE tenant = $1 AND namespace = $2
), c AS MATERIALIZED (
    SELECT id, text, metadata, embedding FROM hawser_agents_memory
    WHERE tenant = $1 AND namespace = $2{metadata_filter}
        AND (
            SELECT dims = {dimensions} AND ($5::integer IS NULL OR items <= $5)
            FROM ns
        )
    LIMIT $6::integer
), hits AS (
    SELECT id, text, metadata::text AS metadata,
        1 - (
            embedding::vector({dimensions})
                <=> (SELECT $3::text::vector({dimensions}))
        ) AS score
    FROM c
    ORDER BY score DESC, id
    LIMIT $4
)
SELECT ns.items, ns.dims, hits.id, hits.text, hits.metadata, hits.score
FROM ns LEFT JOIN hits ON true
ORDER BY hits.score DESC, hits.id
"""
SEARCH_HNSW = """
SELECT id, text, metadata::text AS metadata,
    1 - (embedding::vector({dimensions}) <=> $3::text::vector({dimensions})) AS score
FROM hawser_agents_memory
WHERE tenant = $1 AND namespace = $2 AND dims = {dimensions}{metadata_filter}
ORDER BY embedding::vector({dimensions}) <=> $3::text::vector({dimensions})
LIMIT $4
"""
NO_METADATA_FILTER = ""
EXACT_METADATA_FILTER = " AND metadata @> $7::text::jsonb"
HNSW_METADATA_FILTER = " AND metadata @> $5::text::jsonb"
DELETE_ITEMS = """
WITH writers_wait AS (
    SELECT 1 FROM hawser_agents_memory_namespaces
    WHERE tenant = $1 AND namespace = $2
    FOR UPDATE
), gone AS (
    DELETE FROM hawser_agents_memory
    WHERE tenant = $1 AND namespace = $2 AND {target} = ANY($3::text[])
        AND EXISTS (SELECT 1 FROM writers_wait)
    RETURNING 1
)
UPDATE hawser_agents_memory_namespaces
SET items = items - (SELECT count(*) FROM gone)
WHERE tenant = $1 AND namespace = $2
RETURNING (SELECT count(*) FROM gone)
"""
DELETE_BY_IDS = DELETE_ITEMS.format(target="id")
DELETE_BY_RUN_IDS = DELETE_ITEMS.format(target="run_id")

MemoryFilter = Mapping[str, str | int | float | bool]
Embed = Callable[[Sequence[str]], Awaitable[Sequence[Sequence[float]]]]
Ported = TypeVar("Ported")


@dataclass(frozen=True)
class MemoryRow:
    id: str
    text: str
    metadata: Mapping[str, object]
    vector: Sequence[float]


@dataclass(frozen=True)
class MemoryHit:
    id: str
    text: str
    metadata: Mapping[str, object]
    score: float


class MemoryHits(list[MemoryHit]):
    def __init__(self, hits: Iterable[MemoryHit], *, fallback: bool) -> None:
        super().__init__(hits)
        self.fallback = fallback


@dataclass(frozen=True)
class MemoryItem:
    id: str | None
    text: str
    metadata: Mapping[str, object]


class MemoryIdExists(HawserAgentsError):
    def __init__(self, ids: Sequence[str]) -> None:
        super().__init__(
            f"memory ids are held by another run or by the app: {', '.join(ids)}"
        )
        self.ids = tuple(ids)


PORT_OUTCOMES: tuple[type[HawserAgentsError], ...] = (
    MemoryDimensionMismatch,
    MemoryExtensionMissing,
    MemoryIdExists,
    StoreSchemaOutdated,
    StoreSchemaNewer,
)
MEMORY_FAILURE_CODES: tuple[tuple[type[HawserAgentsError], str], ...] = (
    (MemoryDimensionMismatch, "memory_dimension_mismatch"),
    (MemoryExtensionMissing, "memory_extension_missing"),
    (MemoryIdExists, "memory_id_exists"),
    (MemoryUnavailable, MEMORY_UNAVAILABLE),
    (StoreSchemaOutdated, MEMORY_UNAVAILABLE),
    (StoreSchemaNewer, MEMORY_UNAVAILABLE),
)
MEMORY_FAILURES = tuple(failure for failure, _ in MEMORY_FAILURE_CODES)


def memory_failure_code(failure: HawserAgentsError) -> str:
    for kind, code in MEMORY_FAILURE_CODES:
        if isinstance(failure, kind):
            return code
    raise TypeError(f"{type(failure).__name__} is not a memory failure")


def failure_cause_class(failure: BaseException) -> str:
    cause = failure.__cause__
    return type(failure if cause is None else cause).__name__


def memory_items(items: object, at: str) -> list[MemoryItem]:
    return [_memory_item(item, f"{at}[]") for item in doc_array(items, at)]


def _memory_item(value: object, at: str) -> MemoryItem:
    item = doc_object(value, at)
    item_id = item.get("id")
    return MemoryItem(
        id=None if item_id is None else doc_string(item_id, f"{at}.id"),
        text=doc_string(item.get("text"), f"{at}.text"),
        metadata=doc_object(item.get("metadata", {}), f"{at}.metadata"),
    )


def memory_filter(value: object, at: str) -> MemoryFilter | None:
    if value is None:
        return None
    return {
        key: _filter_value(each, f"{at}.{key}")
        for key, each in doc_object(value, at).items()
    }


def _filter_value(value: object, at: str) -> str | int | float | bool:
    if not isinstance(value, str | int | float | bool):
        raise CoreDefect(f"core returned a malformed doc: {at} must be a scalar")
    return value


def hit_doc(hit: MemoryHit) -> dict[str, object]:
    return {
        "id": hit.id,
        "text": hit.text,
        "metadata": dict(hit.metadata),
        "score": hit.score,
    }


def searched_with_fallback(hits: Sequence[MemoryHit]) -> bool:
    return isinstance(hits, MemoryHits) and hits.fallback


class MemoryPort(Protocol):
    async def write(
        self,
        tenant: str,
        namespace: str,
        items: Sequence[MemoryRow],
        *,
        run_id: str | None,
    ) -> list[str]: ...

    async def search(
        self,
        tenant: str,
        namespace: str,
        vector: Sequence[float],
        k: int,
        filter: MemoryFilter | None,
    ) -> list[MemoryHit]: ...

    async def delete(
        self,
        tenant: str,
        namespace: str,
        *,
        ids: Sequence[str] | None,
        run_ids: Sequence[str] | None,
    ) -> int: ...

    async def migrate(self, *, dry_run: bool = False) -> MigrationReport: ...


@dataclass(frozen=True)
class DeleteTargets:
    values: tuple[str, ...]
    by_run: bool


def delete_targets(
    ids: Sequence[str] | None, run_ids: Sequence[str] | None
) -> DeleteTargets:
    if (ids is None) == (run_ids is None):
        raise ValueError("delete takes exactly one of ids and run_ids")
    values = ids if run_ids is None else run_ids
    if (
        values is None
        or isinstance(values, str)
        or not 1 <= len(values) <= MAX_DELETE_TARGETS
    ):
        raise ValueError(
            f"delete takes a list of 1 to {MAX_DELETE_TARGETS} ids or run_ids"
        )
    return DeleteTargets(tuple(values), by_run=run_ids is not None)


def require_unique_ids(ids: Sequence[str]) -> None:
    if len(set(ids)) != len(ids):
        raise ValueError("a memory write takes each id once")


def checked_vector(
    namespace: str, vector: Sequence[float], dimensions: int
) -> Sequence[float]:
    if len(vector) != dimensions:
        raise MemoryDimensionMismatch(namespace, len(vector), dimensions)
    if not all(math.isfinite(component) for component in vector) or not any(vector):
        raise ValueError("a memory vector needs finite components and a direction")
    return vector


def checked_row_cap(rows: int) -> int:
    if not isinstance(rows, int) or isinstance(rows, bool) or rows < 1:
        raise ValueError(f"fallback_scan_max_rows must be at least 1, got {rows!r}")
    return rows


def checked_dimensions(dimensions: int) -> int:
    is_whole_number = isinstance(dimensions, int) and not isinstance(dimensions, bool)
    if not is_whole_number or not MIN_DIMENSIONS <= dimensions <= MAX_DIMENSIONS:
        raise ValueError(
            f"dimensions must be a whole number from {MIN_DIMENSIONS} to "
            f"{MAX_DIMENSIONS}, got {dimensions!r}"
        )
    return dimensions


def require_supported_extension(installed: str | None) -> None:
    minimum = ".".join(str(part) for part in MIN_EXTENSION_VERSION)
    if installed is None:
        raise MemoryExtensionMissing(CREATE_EXTENSION_COMMAND, minimum)
    version = EXTENSION_VERSION.fullmatch(installed)
    if version is None or (
        tuple(int(part or 0) for part in version.groups()) < MIN_EXTENSION_VERSION
    ):
        raise MemoryExtensionMissing(UPDATE_EXTENSION_COMMAND, minimum)


def memory_migrate_command(dimensions: int) -> str:
    return f"{MIGRATE_COMMAND} --memory-dimensions {dimensions}"


def _hnsw_index(dimensions: int) -> str:
    return f"hawser_agents_memory_hnsw_{dimensions}"


def _hnsw_index_exists(dimensions: int) -> str:
    return f"SELECT to_regclass('{_hnsw_index(dimensions)}') IS NOT NULL"


def _create_hnsw_index(dimensions: int) -> str:
    return (
        f"CREATE INDEX IF NOT EXISTS {_hnsw_index(dimensions)} ON hawser_agents_memory "
        f"USING hnsw ((embedding::vector({dimensions})) vector_cosine_ops) "
        f"WHERE dims = {dimensions}"
    )


def _create_hnsw_index_step(dimensions: int) -> str:
    return f"create index {_hnsw_index(dimensions)}"


def _vector_literal(vector: Sequence[float]) -> str:
    return "[" + ",".join(repr(float(component)) for component in vector) + "]"


def _json_text(value: Mapping[str, object]) -> str:
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def _hits(rows: Sequence[Any]) -> list[MemoryHit]:
    return [
        MemoryHit(row["id"], row["text"], json.loads(row["metadata"]), row["score"])
        for row in rows
        if row["id"] is not None
    ]


async def _found_memory_schema_version(queries: Queries) -> int | None:
    if not await queries.fetchval(MEMORY_MARKER_EXISTS):
        return None
    version = await queries.fetchval(SELECT_MEMORY_SCHEMA_VERSION)
    return None if version is None else int(version)


async def migrate_memory(
    pool: Pool, dimensions: Sequence[int], *, dry_run: bool = False
) -> MigrationReport:
    wanted = tuple(dict.fromkeys(checked_dimensions(each) for each in dimensions))
    with transient_failures_as_unavailable(MIGRATE_ACTION):
        async with (
            pool.acquire() as connection,
            connection.transaction(isolation="read_committed", readonly=dry_run),
        ):
            require_supported_extension(
                await connection.fetchval(SELECT_EXTENSION_VERSION)
            )
            if not dry_run:
                await connection.execute(LOCK_MEMORY_SCHEMA)
            found = await _found_memory_schema_version(connection)
            if found is not None and found > MEMORY_SCHEMA_VERSION:
                raise StoreSchemaNewer(found, MEMORY_SCHEMA_VERSION)
            unindexed = [
                each
                for each in wanted
                if found is None
                or not await connection.fetchval(_hnsw_index_exists(each))
            ]
            steps = (
                *((CREATE_MEMORY_SCHEMA_STEP,) if found is None else ()),
                *(_create_hnsw_index_step(each) for each in unindexed),
            )
            if steps and not dry_run:
                await connection.execute(BOUND_INDEX_LOCK_WAIT)
                if found is None:
                    await connection.execute(CREATE_MEMORY_SCHEMA)
                for each in unindexed:
                    await connection.execute(_create_hnsw_index(each))
    return MigrationReport(
        found=EMPTY_STORE_VERSION if found is None else found,
        target=MEMORY_SCHEMA_VERSION,
        steps=steps,
        applied=bool(steps) and not dry_run,
    )


class PostgresMemory:
    def __init__(
        self,
        pool: Pool,
        *,
        dimensions: int,
        fallback_scan_max_rows: int = FALLBACK_SCAN_MAX_ROWS,
    ) -> None:
        self._dimensions = checked_dimensions(dimensions)
        self._fallback_scan_max_rows = checked_row_cap(fallback_scan_max_rows)
        self._pool = pool
        self._ready = False
        self._write_as_app = WRITE_ITEMS.format(
            dimensions=dimensions, replaceable=ANY_ROW
        )
        self._write_as_run = WRITE_ITEMS.format(
            dimensions=dimensions, replaceable=ROW_OF_THE_SAME_RUN
        )
        self._search_exact = SEARCH_EXACT.format(
            dimensions=dimensions, metadata_filter=NO_METADATA_FILTER
        )
        self._search_exact_filtered = SEARCH_EXACT.format(
            dimensions=dimensions, metadata_filter=EXACT_METADATA_FILTER
        )
        self._search_hnsw = SEARCH_HNSW.format(
            dimensions=dimensions, metadata_filter=NO_METADATA_FILTER
        )
        self._search_hnsw_filtered = SEARCH_HNSW.format(
            dimensions=dimensions, metadata_filter=HNSW_METADATA_FILTER
        )

    async def migrate(self, *, dry_run: bool = False) -> MigrationReport:
        return await migrate_memory(self._pool, (self._dimensions,), dry_run=dry_run)

    async def write(
        self,
        tenant: str,
        namespace: str,
        items: Sequence[MemoryRow],
        *,
        run_id: str | None,
    ) -> list[str]:
        ids = [item.id for item in items]
        if not ids:
            return ids
        require_unique_ids(ids)
        dimensions = self._dimensions
        vectors = [
            _vector_literal(checked_vector(namespace, item.vector, dimensions))
            for item in items
        ]
        texts = [item.text for item in items]
        metadata = [_json_text(item.metadata) for item in items]
        statement = self._write_as_app if run_id is None else self._write_as_run
        action = f"memory write to namespace {namespace!r}"
        with transient_failures_as_unavailable(action):
            await self._require_ready()
            async with (
                self._pool.acquire() as connection,
                connection.transaction(isolation="read_committed", readonly=False),
            ):
                locked = await connection.fetchval(
                    LOCK_NAMESPACE, tenant, namespace, dimensions
                )
                if locked is None:
                    held = await connection.fetchval(
                        SELECT_NAMESPACE_DIMS, tenant, namespace
                    )
                    raise MemoryDimensionMismatch(namespace, dimensions, held)
                written = await connection.fetchval(
                    statement, tenant, namespace, run_id, ids, texts, metadata, vectors
                )
                replaced_or_new = set(written or ())
                taken = [each for each in ids if each not in replaced_or_new]
                if taken:
                    raise MemoryIdExists(taken)
        return ids

    async def search(
        self,
        tenant: str,
        namespace: str,
        vector: Sequence[float],
        k: int,
        filter: MemoryFilter | None,
    ) -> MemoryHits:
        dimensions = self._dimensions
        nearest_to = _vector_literal(checked_vector(namespace, vector, dimensions))
        contained = (_json_text(filter),) if filter else ()
        exact = self._search_exact_filtered if filter else self._search_exact
        hnsw = self._search_hnsw_filtered if filter else self._search_hnsw
        hnsw_settings = (
            FILTERED_HNSW_SCAN_SETTINGS if filter else UNFILTERED_HNSW_SCAN_SETTINGS
        )
        scoped = (tenant, namespace, nearest_to, k)
        action = f"memory search in namespace {namespace!r}"
        with transient_failures_as_unavailable(action):
            await self._require_ready()
            async with self._pool.acquire() as connection:
                rows = await connection.fetch(
                    exact, *scoped, EXACT_SCAN_MAX_ITEMS, None, *contained
                )
                if not rows:
                    return MemoryHits((), fallback=False)
                held = rows[0]["dims"]
                if held != dimensions:
                    raise MemoryDimensionMismatch(namespace, dimensions, held)
                if rows[0]["items"] <= EXACT_SCAN_MAX_ITEMS:
                    return MemoryHits(_hits(rows), fallback=False)
                async with connection.transaction(
                    isolation="read_committed", readonly=True
                ):
                    for setting in hnsw_settings:
                        await connection.execute(setting)
                    rows = await connection.fetch(hnsw, *scoped, *contained)
                    if len(rows) >= k:
                        return MemoryHits(_hits(rows), fallback=False)
                    rows = await connection.fetch(
                        exact, *scoped, None, self._fallback_scan_max_rows, *contained
                    )
        log_event(
            LogRecord(
                logging.DEBUG,
                MEMORY_SEARCH_FALLBACK,
                {"tenant": tenant, "namespace": namespace},
            )
        )
        return MemoryHits(_hits(rows), fallback=True)

    async def delete(
        self,
        tenant: str,
        namespace: str,
        *,
        ids: Sequence[str] | None,
        run_ids: Sequence[str] | None,
    ) -> int:
        targets = delete_targets(ids, run_ids)
        statement = DELETE_BY_RUN_IDS if targets.by_run else DELETE_BY_IDS
        action = f"memory delete in namespace {namespace!r}"
        with transient_failures_as_unavailable(action):
            await self._require_ready()
            deleted = await self._pool.fetchval(
                statement, tenant, namespace, list(targets.values)
            )
        return 0 if deleted is None else int(deleted)

    async def _require_ready(self) -> None:
        if self._ready:
            return
        require_supported_extension(await self._pool.fetchval(SELECT_EXTENSION_VERSION))
        found = await _found_memory_schema_version(self._pool)
        command = memory_migrate_command(self._dimensions)
        if found is None or found < MEMORY_SCHEMA_VERSION:
            raise StoreSchemaOutdated(
                EMPTY_STORE_VERSION if found is None else found,
                MEMORY_SCHEMA_VERSION,
                command,
            )
        if found > MEMORY_SCHEMA_VERSION:
            raise StoreSchemaNewer(found, MEMORY_SCHEMA_VERSION)
        if not await self._pool.fetchval(_hnsw_index_exists(self._dimensions)):
            raise StoreSchemaOutdated(found, MEMORY_SCHEMA_VERSION, command)
        self._ready = True


def _matching(pattern: re.Pattern[str], value: str, field: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field} must be a string")
    if not pattern.fullmatch(value):
        raise ValueError(f"{field} must match {pattern.pattern}")
    return value


class Memory:
    def __init__(
        self,
        name: str,
        adapter: MemoryPort,
        *,
        embed: Embed,
        namespace: str = DEFAULT_NAMESPACE,
        timeout_s: float = DEFAULT_TIMEOUT_S,
    ) -> None:
        if not all(
            callable(getattr(adapter, operation, None)) for operation in PORT_OPERATIONS
        ):
            raise TypeError("adapter must implement MemoryPort")
        if not callable(embed):
            raise TypeError("embed must be an async callable")
        if isinstance(timeout_s, bool) or not isinstance(timeout_s, int | float):
            raise TypeError("timeout_s must be a number of seconds")
        self.name = _matching(MEMORY_NAME, name, "name")
        self.adapter = adapter
        self.embed = embed
        self.namespace = _matching(MEMORY_NAMESPACE, namespace, "namespace")
        self.timeout_s = bounded_seconds(timeout_s, "timeout_s")

    async def write(
        self,
        items: Sequence[Mapping[str, object]],
        *,
        tenant: str,
        namespace: str | None = None,
    ) -> list[str]:
        scope = self._scope(tenant, namespace)
        check_input({"type": "memory_items", "items": list(items)})
        parsed = memory_items(list(items), "items")
        ids = [uuid.uuid4().hex if item.id is None else item.id for item in parsed]
        return await self.remember(tenant, scope, parsed, ids, run_id=None)

    async def search(
        self,
        query: str,
        *,
        tenant: str,
        namespace: str | None = None,
        k: int = DEFAULT_K,
        filter: MemoryFilter | None = None,
    ) -> list[MemoryHit]:
        scope = self._scope(tenant, namespace)
        checked: dict[str, object] = {"type": "memory_query", "query": query, "k": k}
        if filter is not None:
            checked["filter"] = dict(filter)
        check_input(checked)
        return await self.recall(tenant, scope, query, k, filter)

    async def delete(
        self,
        *,
        tenant: str,
        namespace: str | None = None,
        ids: Sequence[str] | None = None,
        run_ids: Sequence[str] | None = None,
    ) -> int:
        scope = self._scope(tenant, namespace)
        delete_targets(ids, run_ids)
        return await self._bounded(
            self._ported(self.adapter.delete(tenant, scope, ids=ids, run_ids=run_ids))
        )

    async def remember(
        self,
        tenant: str,
        namespace: str,
        items: Sequence[MemoryItem],
        ids: Sequence[str],
        *,
        run_id: str | None,
    ) -> list[str]:
        async def embed_then_write() -> list[str]:
            vectors = await self._embedded([item.text for item in items])
            rows = [
                MemoryRow(item_id, item.text, item.metadata, vector)
                for item, item_id, vector in zip(items, ids, vectors, strict=True)
            ]
            return await self._ported(
                self.adapter.write(tenant, namespace, rows, run_id=run_id)
            )

        return await self._bounded(embed_then_write())

    async def recall(
        self,
        tenant: str,
        namespace: str,
        query: str,
        k: int,
        filter: MemoryFilter | None,
    ) -> list[MemoryHit]:
        async def embed_then_search() -> list[MemoryHit]:
            [vector] = await self._embedded([query])
            return await self._ported(
                self.adapter.search(tenant, namespace, vector, k, filter)
            )

        return await self._bounded(embed_then_search())

    def _scope(self, tenant: str, namespace: str | None) -> str:
        check_tenant(tenant)
        if namespace is None:
            return self.namespace
        check_input({"type": "check_namespace", "namespace": namespace})
        return namespace

    async def _bounded(self, work: Awaitable[Ported]) -> Ported:
        try:
            async with asyncio.timeout(self.timeout_s):
                return await work
        except TimeoutError as timed_out:
            raise MemoryUnavailable(
                f"memory {self.name!r} took longer than {self.timeout_s} s"
            ) from timed_out

    async def _embedded(self, texts: Sequence[str]) -> Sequence[Sequence[float]]:
        try:
            vectors = await self.embed(texts)
        except Exception as failure:
            raise MemoryUnavailable(
                f"memory {self.name!r} embedder failed"
            ) from failure
        if not isinstance(vectors, Sequence) or len(vectors) != len(texts):
            raise MemoryUnavailable(
                f"memory {self.name!r} embedder returned no vector per text"
            )
        return vectors

    async def _ported(self, work: Awaitable[Ported]) -> Ported:
        try:
            return await work
        except PORT_OUTCOMES:
            raise
        except Exception as failure:
            raise MemoryUnavailable(f"memory {self.name!r} adapter failed") from failure
