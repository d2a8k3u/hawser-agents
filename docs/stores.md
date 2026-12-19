# Stores, resume and approvals

A store keeps the journal of each run: every step is written before its effects start, so a run can continue after a crash, a restart or an approval.

## Choose a store

| Python | TypeScript | Use for |
| --- | --- | --- |
| `InMemoryStore()` | `new InMemoryStore()` | Tests and scripts. Runs end with the process. This is the default. |
| `SQLiteStore(path)` | `new SqliteStore(path)` | One machine. Call `await store.close()` when done. |
| `PostgresStore(pool)` | `new PostgresStore(pool)` | Several processes. Takes an `asyncpg.Pool` in Python and a `pg` pool in TypeScript. |

The `Store` protocol and its values `Journal` and `Parent` are exported for type annotations (in Python from `hawser_agents.stores`); only the three stores above are supported.

`PostgresStore` needs a driver you install yourself: `asyncpg` (or the `postgres` extra, `pip install "hawser-agents[postgres]"`) in Python, `pg` in TypeScript.

```python
import asyncpg

from hawser_agents import Agent, PostgresStore

pool = await asyncpg.create_pool(dsn)
store = PostgresStore(pool)
await store.create_schema()
agent = Agent("Support Agent", "gpt-5.5", store=store)
```

```ts
import pg from "pg";

import { Agent, PostgresStore } from "hawser-agents";

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
pool.on("error", (error) => console.error("idle Postgres connection failed", error));
const store = new PostgresStore(pool);
await store.createSchema();
const agent = new Agent({ name: "Support Agent", model: "gpt-5.5", store });
```

In TypeScript, add an `error` listener to the pool as `pg` requires: the pool emits it when the database drops an idle connection, for example during a failover, and without a listener that event ends your process. The store handles a connection that drops while it uses one.

`create_schema()` (`createSchema()`) is idempotent and creates the tables on an empty database. On a database that records a newer schema it raises `StoreSchemaNewer` and changes nothing. See [Migrate the store schema](#migrate-the-store-schema).

Every store takes `tenant_run_cap` (`{ tenantRunCap }` as the last argument in TypeScript) to limit unfinished runs per tenant. See [Tenancy](mcp.md#tenancy).

## Store failures

SQLite runs in WAL mode with `synchronous=FULL` and a 5 s busy timeout, on a thread of its own, so a slow disk or a lock held by another process does not stall your event loop. A `SQLiteStore` opens its file on its first call, not in the constructor, so a bad path or an unreadable file is reported by that first call.

Postgres appends are single statements. Each store call is limited to 5 s and tried three times, with 0.5 s and 1 s between attempts. After that the call raises `StoreUnavailable` and the run stays resumable: restore the store, then `resume`.

### Postgres settings

Before its first call, `PostgresStore` reads `synchronous_commit` and `default_transaction_isolation` once. If `synchronous_commit` is `off`, or the default isolation is `repeatable read` or `serializable`, it raises `StoreMisconfigured` (a `StoreUnavailable`) at once, without retrying, and writes nothing.

The check runs on one session from your pool. A `synchronous_commit = off` set per session, per role or per transaction elsewhere is not detected and makes commits non-durable. Keep the setting at anything but `off` for every session, role and transaction that touches these tables, and keep the default isolation at `read committed`.

## Resume and approve runs

```python
result = await agent.run("Refund order 1234", run_id="refund-1234")
if result.status == "suspended" and result.pending_approvals:
    approval = result.pending_approvals[0]
    result = await agent.approve(result.run_id, approval.call_id, actor="ops-7")
```

```ts
import { Agent, SqliteStore, tool } from "hawser-agents";

const refund = tool({
  name: "refund",
  description: "Refund an order",
  requiresApproval: true,
  execute: async () => "refunded",
});
const agent = new Agent({ name: "Support Agent", model: "gpt-5.5", tools: [refund], store: new SqliteStore("agent.db") });

let result = await agent.run("Refund order 1234", { runId: "refund-1234" });
if (result.status === "suspended" && result.pendingApprovals.length > 0) {
  result = await agent.approve(result.runId, result.pendingApprovals[0].callId, { actor: "ops-7" });
}
```

After a crash, call `resume(run_id)` on an `Agent` that has the same tools and the same store. Resume replays the journal, claims the run, and sends again the model call or tool call that was in flight. On a finished run, `resume` returns its result.

`approve` and `deny` can come from another process than the one that started the run. There is no access control on approvals: anyone who can reach the store can approve. `actor` records who decided, for your audit trail.

### Upgrade the SDK

Replay compares every decision with the journal byte for byte. A release that changes retry, fallback, trimming or request encoding makes in-flight runs fail to resume with `JournalError`, so let in-flight runs finish before you upgrade. A run's journal is never rewritten; the store schema is migrated separately.

## Abandoned runs

A run stays open until it completes or stops. A process killed with `kill -9`, a run suspended for an approval nobody gives and a client that never comes back all leave runs open, and each one holds a slot of the tenant's run cap. The SDK has no call that lists runs, so keep the run ids you start.

Close such a run:

```python
result = await agent.close_run("refund-1234", tenant="acme", actor="ops-7")
```

```ts
import { Agent } from "hawser-agents";

const agent = new Agent({ name: "Support Agent", model: "gpt-5.5" });
const result = await agent.closeRun("refund-1234", { tenant: "acme", actor: "ops-7" });
console.log(result.status, result.reason);
```

The run becomes `stopped` with reason `closed`, its slot is freed, and the grants journaled for it are revoked: it cannot continue, and `resume` returns that result. On a finished run, `close_run` returns the result and writes nothing. `get` keeps reading a closed run. On a run with child agents, `close_run` closes the live children first. The SDK emits `run_closed`; the actor is never logged.

Close only runs whose process is gone. `close_run` takes ownership of the run, and a process still working on it stops with `RunConflict` at its next journal write, but a tool call it already started still finishes. Closing a run whose owner is merely slow can therefore run a tool after you closed the run.

## Migrate the store schema

The store schema starts at version 1. An empty database gets it from `create_schema()` or from the migrate command. A store that records a newer version, written by a newer release, is refused with `StoreSchemaNewer`.

The package installs the command `hawser-agents-migrate`; in a TypeScript project run it with `npx`.

1. Preview the steps: `hawser-agents-migrate --sqlite <path> --dry-run`.
2. Migrate: `hawser-agents-migrate --sqlite <path>`.

For Postgres, use `--postgres-env <VAR>` instead of `--sqlite <path>`. `<VAR>` is the name of an environment variable that holds the DSN; the DSN is never taken from the command line and never printed. The command exits with 0 when it finished or had nothing to do, 1 when it failed (including an unset variable) and 2 when the database driver is missing. A failure prints the error class and the SQLSTATE, not the driver's message. Running it again is a no-op.

From code, `await store.migrate(dry_run=True)` (`store.migrate({ dryRun: true })`) returns a `MigrationReport` with `found`, `target`, `steps` and `applied`.

The memory schema is separate and only needed for `PostgresMemory`. After your database administrator has run `CREATE EXTENSION vector` (pgvector 0.8.0 or newer), add `--memory-dimensions <N>` for each vector size you use:

```
hawser-agents-migrate --postgres-env DATABASE_URL --memory-dimensions 768
```

`--dry-run` previews the memory steps too. `--memory-dimensions` works only with `--postgres-env`; with `--sqlite` the command exits with 2. It fails when the extension is missing or older than 0.8.0.
