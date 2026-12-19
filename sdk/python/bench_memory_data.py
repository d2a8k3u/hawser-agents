import argparse
import asyncio
import math
import os
import sys
import time
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import asyncpg

PG_DSN_VAR = "HAWSER_AGENTS_PG_DSN"
MIGRATE_DSN_VAR = "HAWSER_AGENTS_BENCH_MEMORY_DSN"
DATABASE_PREFIX = "hawser_agents_bench_mem_"
NAMESPACE = "bench"
TENANT_PREFIX = "t"
DIMENSIONS = 768
DATASET_SEED = 20_261_215
CENTER_SALT = DATASET_SEED
ITEM_SALT = DATASET_SEED + 3
QUERY_SALT = DATASET_SEED + 6
CENTERS = 100
QUERIES = 100
BUCKETS = 100
NOISE_NORM = 1.0
CENTER_NORM = 1.0
TENANT_BLOCK_ROWS = 100
CHUNK_ROWS = 2_000
LOAD_WORKERS = 8
LOAD_BUDGET_S = 480.0
MIGRATE_TIMEOUT_S = 120.0
EXIT_DONE = 0
EXIT_RESUME_NEEDED = 3
INVALID_CONFIGURATION = 2

CREATE_BENCH_SCHEMA = """
CREATE TABLE IF NOT EXISTS hawser_agents_bench_centers (
    center integer PRIMARY KEY,
    embedding vector NOT NULL
);
CREATE TABLE IF NOT EXISTS hawser_agents_bench_queries (
    query integer PRIMARY KEY,
    embedding vector NOT NULL
);
CREATE TABLE IF NOT EXISTS hawser_agents_bench_chunks (
    first_row bigint PRIMARY KEY,
    stored integer NOT NULL
);
CREATE TABLE IF NOT EXISTS hawser_agents_bench_dataset (
    name text PRIMARY KEY,
    rows bigint NOT NULL
);
CREATE OR REPLACE FUNCTION hawser_agents_bench_unit(point_key bigint, salt bigint)
RETURNS double precision LANGUAGE sql IMMUTABLE PARALLEL SAFE
RETURN (((hashint8extended(point_key, salt) >> 11) + 4503599627370496)::float8 + 0.5)
    / 9007199254740992;
CREATE OR REPLACE FUNCTION hawser_agents_bench_gaussian(
    point_key bigint, salt bigint, dimensions integer, sigma double precision
)
RETURNS vector LANGUAGE sql IMMUTABLE PARALLEL SAFE
RETURN (
    SELECT array_agg(
        sigma
            * sqrt(-2 * ln(hawser_agents_bench_unit(point_key * dimensions + component, salt)))
            * cos(2 * pi()
                * hawser_agents_bench_unit(point_key * dimensions + component, salt + 1))
        ORDER BY component
    )
    FROM generate_series(0, dimensions - 1) AS component
)::vector;
CREATE OR REPLACE FUNCTION hawser_agents_bench_point(
    point_key bigint,
    salt bigint,
    dimensions integer,
    sigma double precision,
    center_count integer
)
RETURNS vector LANGUAGE sql STABLE PARALLEL SAFE
RETURN (
    SELECT l2_normalize(
        picked.embedding + hawser_agents_bench_gaussian(point_key, salt, dimensions, sigma)
    )
    FROM hawser_agents_bench_centers AS picked
    WHERE picked.center
        = (hashint8extended(point_key, salt + 2) & 9223372036854775807) % center_count
);
"""
FILL_CENTERS = """
INSERT INTO hawser_agents_bench_centers (center, embedding)
SELECT center, l2_normalize(hawser_agents_bench_gaussian(center, $1, $2, $3))
FROM generate_series(0, $4 - 1) AS center
ON CONFLICT (center) DO NOTHING
"""
FILL_QUERIES = """
INSERT INTO hawser_agents_bench_queries (query, embedding)
SELECT query, hawser_agents_bench_point(query, $1, $2, $3, $4)
FROM generate_series(0, $5 - 1) AS query
ON CONFLICT (query) DO NOTHING
"""
FILL_NAMESPACES = """
INSERT INTO hawser_agents_memory_namespaces (tenant, namespace, dims, items)
SELECT tenant, $1, $2::integer, 0
FROM (
    SELECT $3 || tenant_number AS tenant FROM generate_series(0, $4 - 1) AS tenant_number
    UNION
    SELECT $5::text WHERE $5::text IS NOT NULL
) AS tenants
ON CONFLICT (tenant, namespace) DO NOTHING
"""
LOADED_CHUNKS = "SELECT first_row FROM hawser_agents_bench_chunks"
LOAD_CHUNK = """
WITH item AS (
    SELECT row_number,
        COALESCE(
            CASE WHEN row_number = $3 - 1 THEN $6::text END,
            $13 || (row_number / $5) % $4
        ) AS tenant
    FROM generate_series($1::bigint, $2::bigint - 1) AS row_number
), stored AS (
    INSERT INTO hawser_agents_memory (tenant, namespace, id, text, metadata, dims, embedding)
    SELECT tenant, $7, row_number::text, 'bench item ' || row_number,
        jsonb_build_object('bucket', row_number % $12), $8::integer,
        hawser_agents_bench_point(row_number, $10, $8::integer, $9, $11)
    FROM item
    ON CONFLICT (tenant, namespace, id) DO NOTHING
    RETURNING 1
)
INSERT INTO hawser_agents_bench_chunks (first_row, stored)
SELECT $1, count(*) FROM stored
ON CONFLICT (first_row) DO NOTHING
"""
RECOUNT_ITEMS = """
UPDATE hawser_agents_memory_namespaces AS ns
SET items = counted.items
FROM (
    SELECT tenant, namespace, count(*)::integer AS items
    FROM hawser_agents_memory
    GROUP BY tenant, namespace
) AS counted
WHERE ns.tenant = counted.tenant AND ns.namespace = counted.namespace
"""
MARK_LOADED = """
INSERT INTO hawser_agents_bench_dataset (name, rows) VALUES ($1, $2)
ON CONFLICT (name) DO UPDATE SET rows = EXCLUDED.rows
"""
ANALYZE_ITEMS = "ANALYZE hawser_agents_memory"
DATABASE_EXISTS = "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)"
CREATE_EXTENSION = "CREATE EXTENSION IF NOT EXISTS vector"


@dataclass(frozen=True)
class Dataset:
    name: str
    rows: int
    tenants: int
    block_rows: int = TENANT_BLOCK_ROWS
    last_row_tenant: str | None = None


def tenant_name(number: int) -> str:
    return f"{TENANT_PREFIX}{number}"


DATASETS: dict[str, Dataset] = {
    dataset.name: dataset
    for dataset in (
        Dataset("d10k", rows=10_000, tenants=50),
        Dataset("d60k", rows=60_000, tenants=10),
        Dataset("d100k", rows=100_000, tenants=1),
        Dataset("d1m", rows=1_000_000, tenants=200, last_row_tenant=tenant_name(5)),
    )
}


def noise_sigma(dimensions: int) -> float:
    return NOISE_NORM / math.sqrt(dimensions)


def center_sigma(dimensions: int) -> float:
    return CENTER_NORM / math.sqrt(dimensions)


def database_name(dataset_name: str) -> str:
    return f"{DATABASE_PREFIX}{dataset_name}"


def database_dsn(server_dsn: str, dataset_name: str) -> str:
    return (
        urlsplit(server_dsn)._replace(path=f"/{database_name(dataset_name)}").geturl()
    )


def chunk_starts(rows: int, chunk_rows: int, loaded: Sequence[int]) -> list[int]:
    done = set(loaded)
    return [first for first in range(0, rows, chunk_rows) if first not in done]


async def migrate_memory_schema(dsn: str) -> None:
    migrate = Path(sys.executable).with_name("hawser-agents-migrate")
    process = await asyncio.create_subprocess_exec(
        str(migrate),
        "--postgres-env",
        MIGRATE_DSN_VAR,
        "--memory-dimensions",
        str(DIMENSIONS),
        env={**os.environ, MIGRATE_DSN_VAR: dsn},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    async with asyncio.timeout(MIGRATE_TIMEOUT_S):
        output, _ = await process.communicate()
    if process.returncode != 0:
        raise RuntimeError(
            f"hawser-agents-migrate exited {process.returncode}: {output.decode()}"
        )


async def prepare(pool: asyncpg.Pool, dataset: Dataset) -> None:
    async with pool.acquire() as connection, connection.transaction():
        await connection.execute(CREATE_BENCH_SCHEMA)
        await connection.execute(
            FILL_CENTERS, CENTER_SALT, DIMENSIONS, center_sigma(DIMENSIONS), CENTERS
        )
        await connection.execute(
            FILL_QUERIES,
            QUERY_SALT,
            DIMENSIONS,
            noise_sigma(DIMENSIONS),
            CENTERS,
            QUERIES,
        )
        await connection.execute(
            FILL_NAMESPACES,
            NAMESPACE,
            DIMENSIONS,
            TENANT_PREFIX,
            dataset.tenants,
            dataset.last_row_tenant,
        )


async def load_chunk(
    pool: asyncpg.Pool, dataset: Dataset, first: int, chunk_rows: int
) -> None:
    await pool.execute(
        LOAD_CHUNK,
        first,
        min(first + chunk_rows, dataset.rows),
        dataset.rows,
        dataset.tenants,
        dataset.block_rows,
        dataset.last_row_tenant,
        NAMESPACE,
        DIMENSIONS,
        noise_sigma(DIMENSIONS),
        ITEM_SALT,
        CENTERS,
        BUCKETS,
        TENANT_PREFIX,
    )


async def load_chunks(
    pool: asyncpg.Pool,
    dataset: Dataset,
    starts: Sequence[int],
    chunk_rows: int,
    deadline_s: float,
) -> None:
    unclaimed: Iterator[int] = iter(starts)

    async def worker() -> None:
        for first in unclaimed:
            if time.monotonic() >= deadline_s:
                return
            await load_chunk(pool, dataset, first, chunk_rows)

    await asyncio.gather(*(worker() for _ in range(LOAD_WORKERS)))


async def finish(pool: asyncpg.Pool, dataset: Dataset) -> None:
    async with pool.acquire() as connection:
        async with connection.transaction():
            await connection.execute(RECOUNT_ITEMS)
            await connection.execute(MARK_LOADED, dataset.name, dataset.rows)
        await connection.execute(ANALYZE_ITEMS)


async def pending_starts(
    pool: asyncpg.Pool, dataset: Dataset, chunk_rows: int
) -> list[int]:
    loaded = [row["first_row"] for row in await pool.fetch(LOADED_CHUNKS)]
    return chunk_starts(dataset.rows, chunk_rows, loaded)


async def load_dataset(
    dsn: str,
    dataset: Dataset,
    *,
    chunk_rows: int = CHUNK_ROWS,
    max_chunks: int | None = None,
    budget_s: float = LOAD_BUDGET_S,
) -> bool:
    deadline_s = time.monotonic() + budget_s
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(CREATE_EXTENSION)
    finally:
        await connection.close()
    await migrate_memory_schema(dsn)
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=LOAD_WORKERS)
    try:
        await prepare(pool, dataset)
        starts = await pending_starts(pool, dataset, chunk_rows)
        await load_chunks(pool, dataset, starts[:max_chunks], chunk_rows, deadline_s)
        if await pending_starts(pool, dataset, chunk_rows):
            return False
        await finish(pool, dataset)
        return True
    finally:
        await pool.close()


async def ensure_database(server_dsn: str, dataset_name: str) -> str:
    database = database_name(dataset_name)
    connection = await asyncpg.connect(server_dsn)
    try:
        if not await connection.fetchval(DATABASE_EXISTS, database):
            await connection.execute(f'CREATE DATABASE "{database}"')
    finally:
        await connection.close()
    return database_dsn(server_dsn, dataset_name)


async def drop_database(server_dsn: str, dataset_name: str) -> None:
    connection = await asyncpg.connect(server_dsn)
    try:
        await connection.execute(
            f'DROP DATABASE IF EXISTS "{database_name(dataset_name)}" WITH (FORCE)'
        )
    finally:
        await connection.close()


async def load_named(server_dsn: str, dataset_name: str) -> bool:
    dsn = await ensure_database(server_dsn, dataset_name)
    return await load_dataset(dsn, DATASETS[dataset_name])


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(prog="bench_memory_data.py", exit_on_error=False)
    parser.add_argument("--dataset", required=True, choices=sorted(DATASETS))
    parser.add_argument("--drop", action="store_true")
    try:
        arguments = parser.parse_args(argv)
    except argparse.ArgumentError as invalid:
        print(invalid, file=sys.stderr)
        return INVALID_CONFIGURATION
    server_dsn = os.environ.get(PG_DSN_VAR)
    if not server_dsn:
        print(
            f"{PG_DSN_VAR} is not set; start Postgres with scripts/pg-test.sh up",
            file=sys.stderr,
        )
        return INVALID_CONFIGURATION
    dataset_name: str = arguments.dataset
    if arguments.drop:
        asyncio.run(drop_database(server_dsn, dataset_name))
        print(f"dataset {dataset_name}: dropped")
        return EXIT_DONE
    if asyncio.run(load_named(server_dsn, dataset_name)):
        print(f"dataset {dataset_name}: loaded")
        return EXIT_DONE
    print(f"dataset {dataset_name}: partly loaded, run again to resume")
    return EXIT_RESUME_NEEDED


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
