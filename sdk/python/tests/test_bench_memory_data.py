import asyncio

import asyncpg

from bench_memory_data import Dataset, load_dataset

RESUMED = Dataset("resume", rows=25, tenants=3, block_rows=5, last_row_tenant="t-last")
CHUNK_ROWS = 10
COUNTS_QUERY = """
SELECT ns.tenant, ns.items, count(item.id) AS stored
FROM hawser_agents_memory_namespaces AS ns
LEFT JOIN hawser_agents_memory AS item
    ON item.tenant = ns.tenant AND item.namespace = ns.namespace
GROUP BY ns.tenant, ns.items
"""


async def _counts(dsn: str) -> list[tuple[str, int, int]]:
    connection = await asyncpg.connect(dsn)
    try:
        rows = await connection.fetch(COUNTS_QUERY)
    finally:
        await connection.close()
    return sorted((row["tenant"], row["items"], row["stored"]) for row in rows)


def test_loader_interrupted_after_one_chunk_resumes_to_exact_counts(
    vector_database_dsn: str,
) -> None:
    interrupted = asyncio.run(
        load_dataset(vector_database_dsn, RESUMED, chunk_rows=CHUNK_ROWS, max_chunks=1)
    )
    resumed = asyncio.run(
        load_dataset(vector_database_dsn, RESUMED, chunk_rows=CHUNK_ROWS)
    )

    assert (interrupted, resumed) == (False, True)
    assert asyncio.run(_counts(vector_database_dsn)) == [
        ("t-last", 1, 1),
        ("t0", 10, 10),
        ("t1", 9, 9),
        ("t2", 5, 5),
    ]
