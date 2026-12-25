# Stores, resume and approvals

A store keeps the journal of each run: every step is written before its effects start, so a run can continue after a crash, a restart or an approval.

## Choose a store

| Python | TypeScript | Use for |
| --- | --- | --- |
| `InMemoryStore()` | `new InMemoryStore()` | Tests and scripts. Runs end with the process. This is the default. |
| `SQLiteStore(path)` | `new SqliteStore(path)` | One machine. Call `await store.close()` when done. |
| `PostgresStore(pool)` | `new PostgresStore(pool)` | Several processes. Takes an `asyncpg.Pool` in Python and a `pg` pool in TypeScript. Supports Postgres 15 to 19. |

The `Store` protocol and its values `Journal` and `Parent` are exported for type annotations (in Python from `hawser_agents.stores`); only the three stores above are supported.

`PostgresStore` needs a driver you install yourself: `asyncpg` (or the `postgres` extra, `pip install "hawser-agents[postgres]"`) in Python, `pg` in TypeScript. Journal encryption in Python needs the `encryption` extra, `pip install "hawser-agents[encryption]"` (see [Encrypt the journal](#encrypt-the-journal)).

```python
import os

import asyncpg

from hawser_agents import Agent, PostgresStore

pool = await asyncpg.create_pool(os.environ["DATABASE_URL"])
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

## Encrypt the journal

If you lose every key that sealed a row, you lose the runs in those rows. The SDK cannot recover them and keeps no copy of your keys, so back the keys up apart from the database and its backups.

`SQLiteStore` and `PostgresStore` seal every journal entry with AES-256-GCM before it is written and open it when it is read. Pass the keys as `JournalEncryption(keys)` in Python, as `{ encryption: { keys } }` in TypeScript:

```python
import os

from hawser_agents import JournalEncryption, SQLiteStore

key = bytes.fromhex(os.environ["JOURNAL_KEY"])
store = SQLiteStore("agent.db", encryption=JournalEncryption([key]))
```

```ts
import { SqliteStore } from "hawser-agents";

const key = Buffer.from(process.env.JOURNAL_KEY ?? "", "hex");
const store = new SqliteStore("agent.db", { encryption: { keys: [key] } });
```

`PostgresStore(pool, encryption=...)` and `new PostgresStore(pool, { encryption })` take the same value. `InMemoryStore` does not encrypt: both SDKs reject the `encryption` argument.

Python needs the `encryption` extra, `pip install "hawser-agents[encryption]"`. Without it the store raises an `ImportError` that names the extra. TypeScript needs nothing to install.

A key is 32 random bytes from a cryptographically secure generator, `secrets.token_bytes(32)` in Python or `crypto.randomBytes(32)` in Node.js. Keep it in a secret store, not in the repository and not in the code. Never derive it from a passphrase, never use a key from `conformance/encryption/vectors.json`, and give each environment and each database its own key. The key list must not be empty and must not repeat a key. A key that is not 32 bytes raises `ValueError` in Python and `RangeError` in TypeScript; a list or key of the wrong type raises `TypeError` in both. Python raises them when you build the `JournalEncryption`, TypeScript when you build the store.

New entries are sealed with the first key in the list. Every key in the list can open entries. Entries carry an id derived from the key bytes, so a store finds the right key without trying them all. [Rotate keys](journal.md#rotate-keys) in two deploys.

### Roll it out

An instance without the key raises `JournalKeyMissing` when it reads a run that an instance with the key wrote. Give every instance that shares the database the key at once, or drain the instances without it first.

Releases before the one that adds journal encryption cannot read sealed entries. Once an instance seals, treat the change as one-way for those releases.

### Existing plaintext rows

Rows written before you set a key stay plaintext. By default a store with a key rejects them with `JournalTampered`. Set `allow_plaintext_rows=True` (`allowPlaintextRows: true`) to read them until those runs are purged:

```python
import os

from hawser_agents import JournalEncryption

key = bytes.fromhex(os.environ["JOURNAL_KEY"])
encryption = JournalEncryption([key], allow_plaintext_rows=True)
```

```ts
import type { JournalEncryption } from "hawser-agents";

const key = Buffer.from(process.env.JOURNAL_KEY ?? "", "hex");
const encryption: JournalEncryption = { keys: [key], allowPlaintextRows: true };
```

New rows are always sealed. With the flag on, a plaintext row after a sealed row of the same run is still rejected. While the flag is on, a writer on your database can replace the leading rows of any run, or all of its rows, even a run written fully sealed, with forged plaintext rows that the store then reads. Keep the window short: purge the old runs (see [List, delete and purge runs](#list-delete-and-purge-runs)), then turn the flag off.

### Storage

Sealed entries are larger. SQLite rows grow by about a third. In Postgres, rows over about 2 kB lose the compression Postgres applies to long text, because ciphertext does not compress; JSON that compressed 2.3 times takes about 3 times the space. Size your storage, WAL and backups for it.

What encryption protects and what it leaves readable is in [Encryption at rest](journal.md#encryption-at-rest).

## Store failures

SQLite runs in WAL mode with `synchronous=FULL` and a 5 s busy timeout, on a thread of its own, so a slow disk or a lock held by another process does not stall your event loop. A `SQLiteStore` opens its file on its first call, not in the constructor, so a bad path or an unreadable file is reported by that first call.

Postgres appends are single statements. Each store call is limited to 5 s and tried three times, with 0.5 s and 1 s between attempts. After that the call raises `StoreUnavailable` and the run stays resumable: restore the store, then `resume`.

### Postgres settings

Before its first call, `PostgresStore` reads `default_transaction_isolation` once, on one session from your pool. If it is `repeatable read` or `serializable`, the store raises `StoreMisconfigured` (a `StoreUnavailable`) at once, without retrying, and writes nothing. Keep the default isolation at `read committed` for every session that touches these tables.

Every `PostgresStore` write waits for at least the local WAL flush before its commit returns. Where `synchronous_commit` is `off`, whether the server, the database, the role, the connection options or the session set it, the store sets it to `on` for its own transaction only, so these writes wait even if you turned the setting off on purpose. `local`, `remote_write` and `remote_apply` are kept. A trigger or function on these tables that sets `synchronous_commit` after the store has set it is not covered.

## Resume and approve runs

```python
from hawser_agents import Agent, SQLiteStore, tool


@tool(requires_approval=True)
def refund(order_id: str) -> str:
    """Refund an order."""
    return f"refunded {order_id}"


agent = Agent("Support Agent", "gpt-5.5", tools=[refund], store=SQLiteStore("agent.db"))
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

`approve` and `deny` can come from another process than the one that started the run. The SDK authenticates no one, and `actor` is a string you pass that records who decided, for your audit trail. Unless you set an [approval authorizer](#who-may-approve), anyone who can reach the store can approve.

### Who may approve

Pass `approval_authorizer` (`approvalAuthorizer`) to `Agent`, `Workflow` or their `from_file` (`fromFile`) to decide who may approve or deny. It is an async function that gets an `ApprovalAttempt` and must return `True` (`true` in TypeScript).

| `ApprovalAttempt` field | Meaning |
| --- | --- |
| `tenant` | The tenant of the call. |
| `run_id` (`runId`) | The run id you passed to `approve` or `deny`. |
| `holder_run_id` (`holderRunId`) | The id of the run that holds the request. It differs from `run_id` when a child run or a handoff target is waiting. |
| `request` | The pending approval: `call_id` (`callId`), `tool` and `arguments`. |
| `approved` | `True` for `approve`, `False` for `deny`. |
| `actor` | The `actor` you passed, or `None` (`undefined`). |

```python
from hawser_agents import Agent, ApprovalAttempt, SQLiteStore, tool

APPROVERS = {"refund": {"ops-7"}}


@tool(requires_approval=True)
def refund(order_id: str) -> str:
    """Refund an order."""
    return f"refunded {order_id}"


async def may_decide(attempt: ApprovalAttempt) -> bool:
    return attempt.actor in APPROVERS.get(attempt.request.tool, set())


agent = Agent(
    "Support Agent",
    "gpt-5.5",
    tools=[refund],
    store=SQLiteStore("agent.db"),
    approval_authorizer=may_decide,
)
```

```ts
import { Agent, SqliteStore, tool, type ApprovalAttempt } from "hawser-agents";

const approvers = new Map([["refund", new Set(["ops-7"])]]);

const refund = tool({
  name: "refund",
  description: "Refund an order",
  requiresApproval: true,
  execute: async () => "refunded",
});

const mayDecide = async ({ actor, request }: ApprovalAttempt): Promise<boolean> =>
  actor !== undefined && (approvers.get(request.tool)?.has(actor) ?? false);

const agent = new Agent({
  name: "Support Agent",
  model: "gpt-5.5",
  tools: [refund],
  store: new SqliteStore("agent.db"),
  approvalAuthorizer: mayDecide,
});
```

- Any other return value raises `ApprovalUnauthorized` (`run_id`, `call_id`) and logs `approval_unauthorized`. An error the authorizer raises reaches you unchanged. In both cases nothing is written and the approval stays pending.
- `actor` reaches the authorizer as you passed it. Take it from the identity your code has authenticated, never from input the caller controls.
- It covers `approve` and `deny`, not `close_run`.
- It protects calls through your object only. Anyone with direct access to the store can still approve.
- A call id that is not pending raises `ApprovalNotPending` before the authorizer runs. A caller who already has the tenant, run id and call id can tell an approval that is not pending from one they may not decide.
- TypeScript passes the call's `signal` as the second argument. Aborting it while the authorizer runs rejects with `RunCancelled`.
- In a tree of agents, the authorizer of the object you call `approve` on decides. See [Approvals in a tree](composition.md#approvals-in-a-tree).

### Upgrade the SDK

Unfinished runs of an earlier release resume on a newer one. Replay still compares every entry with the journal byte for byte, but for model calls the journal decides: a retry, its delay, a fallback to the next model, a history trim and a context-too-large stop that the journal records are repeated as recorded, within the retry policy and model chain the run started with (they are stored in the journal). A release that encodes requests differently, and so measures their size differently, still resumes the run, because the trims and context stops come from the journal. Budget stops are worked out again from the budgets the run started with and the usage the journal records. Decisions the journal does not hold yet, because the run was interrupted before them, are made by the release that resumes it.

With [journal encryption](#encrypt-the-journal) on, upgrade every process that shares the store before any of them resumes or starts a run. See [Roll it out](#roll-it-out).

These still stop a resume with `JournalError`:

- Changed inputs, or journal entries with a different shape, order or encoding.
- A release that changes permission verdicts, tool or hand-off limits, how child runs are admitted, or the logic of a `Workflow`.
- A journal entry with a value outside what the run started with, such as a retry past `max_retries`, a delay above the retry `cap_ms`, a model that is not in the chain, a model call after a budget is spent or a budget stop before it is.
- A journal with a newer journal version than the release knows, and a journal that a newer release wrote, read by an older release.
- An unfinished run with journal version 0, which raises `JournalIncompatible`.

Resume does not check that a journal was not edited: whoever can write to the store can change what a run decides within those limits, as they can already change the permissions and budgets it started with. With [journal encryption](#encrypt-the-journal) on, an edited or moved sealed entry raises `JournalTampered` instead, with the limits listed in [Encryption at rest](journal.md#encryption-at-rest). A run's journal is never rewritten. A release that raises the store schema version needs `hawser-agents-migrate` run first: see [Migrate the store schema](#migrate-the-store-schema).

## Abandoned runs

A run stays open until it completes or stops. A process killed with `kill -9`, a run suspended for an approval nobody gives and a client that never comes back all leave runs open, and each one holds a slot of the tenant's run cap. Find them with `list_runs(state="open")`, see [List, delete and purge runs](#list-delete-and-purge-runs).

Close such a run:

```python
from hawser_agents import Agent, SQLiteStore

agent = Agent("Support Agent", "gpt-5.5", store=SQLiteStore("agent.db"))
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

## List, delete and purge runs

`Agent` and `Workflow` list the runs of a tenant, delete a run with everything below it, and purge old runs in bulk. All three work on `InMemoryStore`, `SQLiteStore` and `PostgresStore`; a custom `Store` raises `TypeError`. They cover every run of the tenant in the store, whichever agent started it.

`list_runs` (`listRuns`) returns a `RunPage`: its `runs` are `RunSummary` values with `run_id`, `closed`, `parent_run_id`, `created_at` and `closed_at` (`runId`, `parentRunId`, `createdAt` and `closedAt` as `Date` in TypeScript; the parent id and `closed_at` are empty when there is none), and `next_after` (`nextAfter`) is empty on the last page. Pass it as `after` to get the next page.

- `state` is `"open"`, `"closed"` or `"all"` (the default).
- `root_only` (`rootOnly`) is true by default and lists only runs that no run started. Pass false to list child runs too. A child whose parent row is gone, an orphan, is listed with its parent id.
- `limit` is 1 to 1000 and defaults to 100.

Pages follow the order of the run ids: `InMemoryStore` and `SQLiteStore` (`SqliteStore`) compare them by character code, so `B` comes before `a`, and `PostgresStore` uses the collation of the database. The TypeScript `InMemoryStore` compares UTF-16 code units instead, which changes the order only for characters outside the Basic Multilingual Plane, such as emoji. This sample closes every open run that is more than a day old:

```python
from datetime import datetime, timedelta, timezone

from hawser_agents import Agent, SQLiteStore

agent = Agent("Support Agent", "gpt-5.5", store=SQLiteStore("agent.db"))
oldest_to_keep = datetime.now(timezone.utc) - timedelta(days=1)
page = await agent.list_runs(tenant="acme", state="open")
while True:
    for run in page.runs:
        if run.created_at < oldest_to_keep:
            await agent.close_run(run.run_id, tenant="acme", actor="ops-7")
    if page.next_after is None:
        break
    page = await agent.list_runs(tenant="acme", state="open", after=page.next_after)
```

```ts
import type { Agent } from "hawser-agents";

export async function closeOldOpenRuns(agent: Agent, tenant: string, oldestToKeep: Date): Promise<void> {
  let page = await agent.listRuns({ tenant, state: "open" });
  for (;;) {
    for (const run of page.runs) {
      if (run.createdAt < oldestToKeep) {
        await agent.closeRun(run.runId, { tenant, actor: "ops-7" });
      }
    }
    if (page.nextAfter === undefined) {
      return;
    }
    page = await agent.listRuns({ tenant, state: "open", after: page.nextAfter });
  }
}
```

As with `close_run`, close only runs whose process is gone.

`delete_tree(run_id, tenant=...)` (`deleteTree(runId, { tenant })`) deletes a root run and every run below it in one transaction. Pass the id of a root run or of an orphan. Delete a tree only when the process that ran it is gone: a process that still works on a closed tree can start a child run after the delete, and that open run is left as an orphan.

- An unknown run id, or one of another tenant, raises `RunNotFound`.
- A tree with an open run raises `RunNotDeletable` with `reason` `open_run`; its `run_id` (`runId`) is the open run. Close it with `close_run`, then delete again.
- A child run raises `RunNotDeletable` with `reason` `child_run`. Delete from its root.

`purge_runs(closed_before, tenant=..., batch_size=...)` (`purgeRuns(closedBefore, { tenant, batchSize, signal })`) deletes every tree whose runs were all closed before the cutoff and returns the number of trees deleted. It works on one tenant at a time, so loop over your tenants. Like `delete_tree`, run it only for trees whose process is gone. It looks at root runs only: an orphan is never purged, remove it with `delete_tree`. Each batch of `batch_size` trees is one transaction, 50 by default and up to 1000. Batches that finished stay deleted if a call fails or `signal` aborts; call it again to continue. Python needs a timezone-aware `datetime` for the cutoff, TypeScript a `Date`.

```python
from datetime import datetime, timedelta, timezone

from hawser_agents import Agent, SQLiteStore

agent = Agent("Support Agent", "gpt-5.5", store=SQLiteStore("agent.db"))
cutoff = datetime.now(timezone.utc) - timedelta(days=90)
deleted = await agent.purge_runs(cutoff, tenant="acme")
```

```ts
import type { Agent } from "hawser-agents";

const NINETY_DAYS_MS = 90 * 24 * 60 * 60 * 1000;

export async function purgeOldRuns(agent: Agent): Promise<number> {
  return agent.purgeRuns(new Date(Date.now() - NINETY_DAYS_MS), { tenant: "acme" });
}
```

Runs that were migrated from schema version 1 carry the time of the migration as `created_at` and `closed_at`, so a purge reaches them once the cutoff is later than the migration.

Deleted runs cannot be read or resumed. Where the data goes depends on the store:

- SQLite zeroes deleted content and removes it from the database file and from the `-wal` file at the end of each delete and each purge batch. A reader that holds an old snapshot for more than 1 s postpones the `-wal` cleanup to the next delete or purge, or to the moment the last connection closes. For trees with many entries, use a smaller `batch_size`.
- Postgres keeps deleted rows until `VACUUM` removes them.
- Backups keep everything they held. The SDK does not touch them.

To erase one user's runs together with the facts they wrote, see [Erase a user's memory](memory.md#erase-a-users-memory).

## Migrate the store schema

The store schema is at version 2. An empty database gets it from `create_schema()` or from the migrate command. A store that records version 1 is refused with `StoreSchemaOutdated`, and a store that records a newer version, written by a newer release, with `StoreSchemaNewer`. There is no step back: to return to an older release, restore a backup taken before the migration.

Version 2 stores when each run was created and closed, and adds the indexes that `list_runs` and `purge_runs` use. The step is named `upgrade schema version 1 to 2: add run times and run indexes`; a dry run lists it.

The package installs the command `hawser-agents-migrate`; in a TypeScript project run it with `npx`. To upgrade a version 1 store:

1. Let runs in flight finish, then stop every process that uses the store.
2. Back up the database. The backup is the only way back to the older release. For SQLite, copy the database file, and the `-wal` file next to it when there is one. For Postgres, make your usual backup, for example with `pg_dump`.
3. Install the new release, because the older command does not know version 2, and preview the steps: `hawser-agents-migrate --sqlite <path> --dry-run`.
4. Migrate: `hawser-agents-migrate --sqlite <path>`.
5. Start your app on the new release.
6. Close the runs the old release left open. List them with `list_runs(state="open", root_only=False)` and close each abandoned one with `close_run`, as in [List, delete and purge runs](#list-delete-and-purge-runs). Only close runs whose process is gone.

The migration locks the runs table. Postgres gives up after 2 s of waiting for the lock with SQLSTATE `55P03` and the message `stop the app, then rerun migrate`; SQLite gives up after 5 s. Postgres holds the lock for about 6 s per million rows (an estimate). On SQLite the migration first runs `VACUUM`, which rewrites the database file and needs free disk space for a copy of it; if it fails, the store stays at version 1 and you can run the command again.

For Postgres, use `--postgres-env <VAR>` instead of `--sqlite <path>`. `<VAR>` is the name of an environment variable that holds the DSN; the DSN is never taken from the command line and never printed. The command exits with 0 when it finished or had nothing to do, 1 when it failed (including an unset variable) and 2 when the database driver is missing. A failure prints the error class and the SQLSTATE, not the driver's message. Running it again is a no-op.

From code, `await store.migrate(dry_run=True)` (`store.migrate({ dryRun: true })`) returns a `MigrationReport` with `found`, `target`, `steps` and `applied`.

The memory schema is separate and only needed for `PostgresMemory`. After your database administrator has run `CREATE EXTENSION vector` (pgvector 0.8.0 or newer), add `--memory-dimensions <N>` for each vector size you use:

```
hawser-agents-migrate --postgres-env DATABASE_URL --memory-dimensions 768
```

`--dry-run` previews the memory steps too. `--memory-dimensions` works only with `--postgres-env`; with `--sqlite` the command exits with 2. It fails when the extension is missing or older than 0.8.0.
