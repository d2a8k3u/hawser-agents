# Long-term memory

Memory lets an agent keep facts between runs. The model gets two tools, `memory_write` and `memory_search`, and your code can write, search and delete facts directly. The SDK has no embedding model of its own: you pass the function that embeds texts.

## Give an agent memory

```python
import os
from collections.abc import Sequence

import asyncpg

from hawser_agents import Agent, Memory, Permissions, PostgresMemory, Rule


async def embed_texts(texts: Sequence[str]) -> list[list[float]]:
    raise NotImplementedError("return one vector per text from your embedding model")


pool = await asyncpg.create_pool(os.environ["DATABASE_URL"])
memory = Memory("notes", PostgresMemory(pool, dimensions=768), embed=embed_texts)

agent = Agent(
    "Assistant",
    "gpt-5.5",
    "Remember what the user tells you and search your notes before answering.",
    permissions=Permissions(allow=[Rule("memory_write"), Rule("memory_search")]),
    memory=memory,
)

result = await agent.run(
    "I prefer metric units.", tenant="acme", memory_namespace="user-4711"
)
```

```ts
import pg from "pg";

import { Agent, Memory, PostgresMemory } from "hawser-agents";

declare function embedTexts(texts: readonly string[]): Promise<number[][]>;

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const memory = new Memory({ name: "notes", adapter: new PostgresMemory(pool, { dimensions: 768 }), embed: embedTexts });

const agent = new Agent({
  name: "Assistant",
  model: "gpt-5.5",
  instructions: "Remember what the user tells you and search your notes before answering.",
  permissions: { allow: [{ tool: "memory_write" }, { tool: "memory_search" }] },
  memory,
});

const result = await agent.run("I prefer metric units.", { tenant: "acme", memoryNamespace: "user-4711" });
```

`Memory(name, adapter, *, embed, namespace="default", timeout_s=10.0)` (`new Memory({ name, adapter, embed, namespace, timeoutS })`) joins a store to an embedder. `embed` is an async function from a list of texts to a list of vectors. `name` is 1 to 48 characters of `A-Za-z0-9_-`.

`adapter` is a `MemoryPort`. The SDK ships `PostgresMemory(pool, *, dimensions, fallback_scan_max_rows=100_000)` (`new PostgresMemory(pool, { dimensions, fallbackScanMaxRows })`), which takes an `asyncpg.Pool` or a `pg` pool and a vector size from 1 to 2,000.

## Isolation

- The tenant is a hard boundary. Every statement carries it, and the model can neither see nor set it. Facts of one tenant never show up in another tenant's search.
- Inside one tenant, a namespace separates users. Pass `memory_namespace` (`memoryNamespace`) with each run, derived from your own user id (1 to 64 characters of `A-Za-z0-9._-`); it replaces the memory's own namespace for every memory in that run's tree, so a run for one user cannot read what a run for another wrote. The alternative is one tenant per user.
- Memory needs a tenant. A run whose agents hold memory and that has no `tenant` fails with `StartError` (`memory_requires_tenant`) and stores nothing.
- Memory tools are never granted implicitly. Without allow rules for `memory_write` and `memory_search` the model is not offered them.

## What the model can do

- `memory_write` stores 1 to 100 items. Each has a `text` of at most 16 KiB, an optional `metadata` object of at most 4 KiB and an optional `id` of 1 to 128 characters of `A-Za-z0-9._:-`. Without an `id` the SDK derives one from the call, so a resumed run rewrites the same fact instead of adding another.
- `memory_search` takes a `query` of at most 16 KiB, `k` from 1 to 50 (default 5) and an optional `filter` of flat equality conditions on metadata. It returns the best `k` facts of the run's namespace.
- A model can replace only its own run's facts. An id held by another run or by your code is refused with the error `memory_id_exists`.
- A failed embedder, a slow or failing adapter and a call that takes longer than the memory's timeout return the error `memory_unavailable`. The run continues and the SDK emits `memory_unavailable`.

## What your code can do

| Python | TypeScript | What it does |
| --- | --- | --- |
| `write(items, *, tenant, namespace)` | `write(items, { tenant, namespace })` | Upserts facts and returns their ids. |
| `search(query, *, tenant, namespace, k=5, filter)` | `search(query, { tenant, namespace, k, filter })` | Returns `MemoryHits`: a list of `MemoryHit` (`id`, `text`, `metadata`, `score`) with a `fallback` flag that is true when the search fell back to an exact scan. `filter` is a `MemoryFilter`, a flat mapping of metadata keys to strings, numbers or booleans. |
| `delete(*, tenant, namespace, ids, run_ids)` | `delete({ tenant, namespace, ids, runIds })` | Deletes by fact ids or by the ids of the runs that wrote them, and returns how many it removed. Pass exactly one of the two, 1 to 1,000 values. |

`namespace` defaults to the memory's own. These calls belong to no run, so no session secrets apply: what you write is stored as you give it, and hits are returned unmasked. They enforce the same size limits as the tools, and raise `ValueError` in Python and `RangeError` in TypeScript outside them.

The journal keeps its own copy of everything the model wrote and every search result it received (see [Journal](journal.md)). Deleting a fact does not remove that copy; see [Erase a user's memory](#erase-a-users-memory).

## Set up PostgresMemory

`PostgresMemory` needs the pgvector extension at version 0.8.0 or newer. A database administrator runs `CREATE EXTENSION vector`; the SDK never creates it. Then create the memory tables and the vector index once per vector size with the migrate command (see [Migrate the store schema](stores.md#migrate-the-store-schema)):

```
hawser-agents-migrate --postgres-env DATABASE_URL --memory-dimensions 768
```

Without the extension, calls raise `MemoryExtensionMissing`, and its `command` says what to run. Missing tables or a missing index raise `StoreSchemaOutdated` with the migrate command. A namespace takes vectors of one size, fixed by its first write; a vector of another size raises `MemoryDimensionMismatch` and writes nothing.

`PostgresMemory` and `PostgresStore` each use a pool. If they share one, size it for the runs in flight plus the memory calls in flight.

## Search behaviour

A namespace of up to 5,000 facts is searched exactly. Above that, a search reads the approximate index, however large the table is, so its results can miss facts an exact scan would return. When the index returns fewer than `k` facts, for example because a `filter` is selective, the search falls back to an exact scan of at most `fallback_scan_max_rows` rows of the namespace (default 100,000) and emits `memory_search_fallback` at debug level. In a larger namespace, that scan can still return fewer than `k` facts.

Measured against an exact scan, with a namespace of 5,001 facts in a table of 1,000,000 (the smallest share of the index it can face at that table size), the top 10 matches 96.5 % and the top 5 matches 95.2 %. A search with a metadata `filter` gets its plan from Postgres; it is measured for one shape, a filter that matches 1 % of a 5,001-fact namespace, where it returns the exact result. Other filter selectivities, and tables above 1,000,000 facts, are not measured.

### Size Postgres for the index

At 768 dimensions the vector index takes about 4 KiB per fact: 3,906 MiB at 1,000,000 facts, as `pg_relation_size('hawser_agents_memory_hnsw_768')` reports. Set `shared_buffers` so the index fits in it; the default `128MB` does not hold it. Other vector sizes are not measured.

Measured on a 16 GB VM with `shared_buffers = 6GB`, the index loaded into memory with `pg_prewarm`, 768 dimensions, up to 1,000,000 facts in the table and one client at a time. These numbers show what to expect, not a guarantee on your hardware.

| Call | p99, Python | p99, TypeScript |
| --- | --- | --- |
| Search, top 5, namespace of 100,000 facts | 4.8 ms | 4.3 ms |
| Search, top 5, namespace of 5,001 facts in 1,000,000 | 19.0 ms | 19.0 ms |
| Search, top 5, namespace of 5,000 facts (exact scan) | 9.7 ms | 8.8 ms |
| Write of 10 facts | 22.6 ms | 25.7 ms |

## Write your own adapter

A custom adapter implements `MemoryPort`:

| Python | TypeScript |
| --- | --- |
| `write(tenant, namespace, items, *, run_id)` | `write(tenant, namespace, items, { runId })` |
| `search(tenant, namespace, vector, k, filter)` | `search(tenant, namespace, vector, k, filter)` |
| `delete(tenant, namespace, *, ids, run_ids)` | `delete(tenant, namespace, { ids, runIds })` |
| `migrate(*, dry_run=False)` | `migrate(options)` |

`items` carry `id`, `text`, `metadata` and `vector` (`MemoryRow` in Python), and the run id is empty for your own writes. For a write with a run id, the adapter must not replace a fact of another run, and raises `MemoryIdExists` with the ids instead.

## Erase a user's memory

Erasing what an agent remembered about a user, and the runs that wrote it, takes four steps, in this order:

1. Stop the process that works on the run tree, then close the root run with `close_run`. On a finished run it changes nothing.
2. Collect the runs. `tree_run_ids(root_run_id, tenant=tenant)` (`treeRunIds`) returns the root run id and the ids of every run below it: child agents, handoff targets and workflow steps, the root first and then in the order they were created. An unknown run id, or one of another tenant, raises `RunNotFound`.
3. Delete the facts those runs wrote, once for each memory and namespace the tree used.
4. Delete the run tree from your store with `delete_tree(root_run_id, tenant=tenant)` (`deleteTree`).

```python
from hawser_agents import Agent, Memory


async def erase_user_memory(agent: Agent, memory: Memory, root_run_id: str) -> None:
    await agent.close_run(root_run_id, tenant="acme", actor="ops-7")
    run_ids = await agent.tree_run_ids(root_run_id, tenant="acme")
    for start in range(0, len(run_ids), 1000):
        await memory.delete(
            tenant="acme",
            namespace="user-4711",
            run_ids=run_ids[start : start + 1000],
        )
    await agent.delete_tree(root_run_id, tenant="acme")
```

```ts
import type { Agent, Memory } from "hawser-agents";

const DELETE_CHUNK = 1000;

export async function eraseUserMemory(
  agent: Agent,
  memory: Memory,
  scope: { tenant: string; namespace: string },
  rootRunId: string,
): Promise<readonly string[]> {
  await agent.closeRun(rootRunId, { tenant: scope.tenant, actor: "ops-7" });
  const runIds = await agent.treeRunIds(rootRunId, { tenant: scope.tenant });
  for (let start = 0; start < runIds.length; start += DELETE_CHUNK) {
    await memory.delete({ ...scope, runIds: runIds.slice(start, start + DELETE_CHUNK) });
  }
  await agent.deleteTree(rootRunId, { tenant: scope.tenant });
  return runIds;
}
```

The order matters: once the run tree is deleted, `tree_run_ids` raises `RunNotFound` and the run ids are gone, so delete the facts first. The steps can be repeated until `tree_run_ids` raises `RunNotFound`, which means the tree is gone.

If `delete_tree` raises `RunNotDeletable` with `reason` `open_run`, a run in the tree is still open. Call `close_run` with its `run_id` (`runId`) and start again from step 2.

Keep the root run id of every run per user and run these steps for each; `list_runs` does not tell which user a run belongs to (see [List, delete and purge runs](stores.md#list-delete-and-purge-runs)). Facts your code wrote with `write` belong to no run; delete them by the ids `write` returned. The SDK deletes nothing on its own: there is no retention period, and `purge_runs` removes old run trees only when you call it. It does not delete facts.
