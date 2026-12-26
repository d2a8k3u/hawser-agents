from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import (
    AbstractAsyncContextManager,
    asynccontextmanager,
    contextmanager,
)
from typing import Any, Protocol

from hawser_agents.errors import RunNotDeletable
from hawser_agents.stores.contract import (
    EMPTY_STORE_VERSION,
    INITIAL_EPOCH,
    PARENT_CONSTRAINT,
    RUNS_TABLE,
    SCHEMA_VERSION,
    WHOLE_PARENT_LINK,
    Journal,
    MigrationReport,
    Parent,
    PurgeBatch,
    PurgeCursor,
    RunQuery,
    RunSummary,
    cap_reached,
    checked_tenant_run_cap,
    closed_root_candidates,
    conflict,
    create_runs_indexes,
    entries_from_rows,
    migration_report,
    migration_steps,
    misconfigured,
    parent_columns,
    parent_from_columns,
    purge_batch,
    purge_params,
    require_entries,
    require_schema_version,
    require_whole_parent,
    run_action,
    run_closure,
    run_list_filters,
    run_summary,
    unavailable,
)
from hawser_agents.stores.encryption import JournalEncryption, entry_codec

CONNECTION_EXCEPTION_SQLSTATE_CLASS = "08"
SERVER_UNREACHABLE_SQLSTATES = frozenset({"57P01", "57P02", "57P03", "53300"})
UNIQUE_VIOLATION_SQLSTATE = "23505"
NON_DURABLE_SYNCHRONOUS_COMMIT = "off"
DURABLE_SYNCHRONOUS_COMMIT = "on"
READ_COMMITTED_ISOLATION = "read committed"
NON_READ_COMMITTED_ISOLATIONS = frozenset({"repeatable read", "serializable"})
MIGRATE_COMMAND = "hawser-agents-migrate --postgres-env <ENV_VAR_WITH_DSN>"
MIGRATE_ACTION = "migrate"
LIST_RUNS_ACTION = "list_runs"
PURGE_CLOSED_ACTION = "purge_closed"

MIGRATE_LOCK_TIMEOUT = "2s"
BOUND_MIGRATE_LOCK_WAIT = f"SET LOCAL lock_timeout = '{MIGRATE_LOCK_TIMEOUT}'"
NOW_MS = "date_trunc('milliseconds', now())"
CLOSED_AT_CONSTRAINT = "hawser_agents_runs_closed_at"
CLOSED_MATCHES_CLOSED_AT = "closed = (closed_at IS NOT NULL)"
OPEN_RUN = "NOT closed"
CLOSED_RUN = "closed"
CREATE_RUNS_INDEXES = ";\n".join(create_runs_indexes(open_run=OPEN_RUN))
CLOSURE = run_closure(tenant_param="$1", join_child_rows=f"JOIN {RUNS_TABLE} c")


def at_ms(param: str) -> str:
    return f"(timestamptz 'epoch' + {param}::bigint * interval '1 millisecond')"


def ms_of(moment: str) -> str:
    return f"round(extract(epoch FROM {moment}) * 1000)::bigint"


LIST_RUNS = {
    shape: f"""
    SELECT run_id, closed, parent_run_id,
        {ms_of("created_at")} AS created_at_ms,
        {ms_of("closed_at")} AS closed_at_ms
    FROM {RUNS_TABLE}
    WHERE tenant = $1{filters} AND run_id > $2
    ORDER BY run_id LIMIT $3
    """
    for shape, filters in run_list_filters(OPEN_RUN, CLOSED_RUN).items()
}
TREE_OF_RUN = f"WITH RECURSIVE start_runs (run_id) AS (SELECT $2::text), {CLOSURE}"
TREE_MEMBER_ROWS = f"""
run_tree t
JOIN {RUNS_TABLE} r ON r.tenant = t.tenant AND r.run_id = t.run_id
"""
SELECT_RUN_TREE = f"""
{TREE_OF_RUN}
SELECT r.run_id FROM {TREE_MEMBER_ROWS}
ORDER BY r.run_id <> t.root_run_id, r.created_at, r.run_id
"""
LOCK_RUN = f"""
SELECT EXISTS (
    SELECT 1 FROM {RUNS_TABLE} p
    WHERE p.tenant = r.tenant AND p.run_id = r.parent_run_id
) AS has_parent_row
FROM {RUNS_TABLE} r
WHERE r.tenant = $1 AND r.run_id = $2
FOR UPDATE OF r
"""
SELECT_TREE_MEMBERS = f"""
{TREE_OF_RUN}
SELECT r.run_id, r.closed FROM {TREE_MEMBER_ROWS}
ORDER BY r.created_at, r.run_id
"""
DELETE_ENTRIES_OF_RUNS = """
DELETE FROM hawser_agents_entries WHERE tenant = $1 AND run_id = ANY($2::text[])
"""
DELETE_RUNS = f"""
DELETE FROM {RUNS_TABLE} WHERE tenant = $1 AND run_id = ANY($2::text[])
"""
PURGE_CUTOFF = at_ms("$2")
PURGE_CANDIDATES = {
    after_cursor: closed_root_candidates(
        tenant_param="$1",
        cutoff=PURGE_CUTOFF,
        after=f"({at_ms('$4')}, $5)" if after_cursor else None,
        limit_param="$3",
    )
    + " FOR UPDATE SKIP LOCKED"
    for after_cursor in (False, True)
}
MEMBER_CLOSED_BEFORE_CUTOFF = f"""
SELECT r.closed AND r.closed_at < {PURGE_CUTOFF} FROM {RUNS_TABLE} r
WHERE r.tenant = t.tenant AND r.run_id = t.run_id
"""
SELECT_PURGE_CANDIDATES = {
    after_cursor: f"""
    WITH RECURSIVE candidates AS ({candidates}),
    start_runs (run_id) AS (SELECT run_id FROM candidates), {CLOSURE},
    eligible AS (
        SELECT t.root_run_id, array_agg(t.run_id) AS member_ids
        FROM run_tree t
        GROUP BY t.root_run_id
        HAVING bool_and(coalesce(({MEMBER_CLOSED_BEFORE_CUTOFF}), false))
    )
    SELECT c.run_id, {ms_of("c.closed_at")} AS closed_at_ms, e.member_ids
    FROM candidates c
    LEFT JOIN eligible e ON e.root_run_id = c.run_id
    ORDER BY c.closed_at, c.run_id
    """
    for after_cursor, candidates in PURGE_CANDIDATES.items()
}
LOCK_SCHEMA = "SELECT pg_advisory_xact_lock(hashtext('hawser_agents_schema'))"
MARKER_TABLE_EXISTS = "SELECT to_regclass('hawser_agents_schema') IS NOT NULL"
SELECT_SCHEMA_VERSION = "SELECT version FROM hawser_agents_schema"
RECORD_SCHEMA_VERSION = f"UPDATE hawser_agents_schema SET version = {SCHEMA_VERSION}"
CREATE_SCHEMA = f"""
CREATE TABLE {RUNS_TABLE} (
    tenant text NOT NULL,
    run_id text NOT NULL,
    next_seq bigint NOT NULL,
    epoch bigint NOT NULL,
    journal_version smallint NOT NULL,
    closed boolean NOT NULL DEFAULT false,
    parent_run_id text NULL,
    parent_effect bigint NULL,
    created_at timestamptz NOT NULL,
    closed_at timestamptz NULL,
    PRIMARY KEY (tenant, run_id),
    CONSTRAINT {PARENT_CONSTRAINT} CHECK ({WHOLE_PARENT_LINK}),
    CONSTRAINT {CLOSED_AT_CONSTRAINT} CHECK ({CLOSED_MATCHES_CLOSED_AT})
);
{CREATE_RUNS_INDEXES};
CREATE TABLE hawser_agents_entries (
    seq integer NOT NULL,
    tenant text NOT NULL,
    run_id text NOT NULL,
    entry text NOT NULL,
    PRIMARY KEY (tenant, run_id, seq)
);
CREATE TABLE hawser_agents_tenants (
    tenant text PRIMARY KEY,
    open_runs integer NOT NULL CHECK (open_runs >= 0)
);
CREATE TABLE hawser_agents_schema (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    version integer NOT NULL
);
INSERT INTO hawser_agents_schema (version) VALUES ({SCHEMA_VERSION})"""
UPGRADE_SCHEMA = f"""
{BOUND_MIGRATE_LOCK_WAIT};
ALTER TABLE {RUNS_TABLE}
    ADD COLUMN created_at timestamptz NOT NULL DEFAULT {NOW_MS},
    ADD COLUMN closed_at timestamptz NULL DEFAULT {NOW_MS};
ALTER TABLE {RUNS_TABLE}
    ALTER COLUMN created_at DROP DEFAULT,
    ALTER COLUMN closed_at DROP DEFAULT;
UPDATE {RUNS_TABLE} SET closed_at = NULL WHERE NOT closed;
ALTER TABLE {RUNS_TABLE}
    ADD CONSTRAINT {CLOSED_AT_CONSTRAINT} CHECK ({CLOSED_MATCHES_CLOSED_AT});
{CREATE_RUNS_INDEXES};
{RECORD_SCHEMA_VERSION}"""
SHOW_SESSION_DEFAULTS = "SELECT current_setting('default_transaction_isolation')"
COMMIT_DURABILITY = f"""CASE
    WHEN current_setting('synchronous_commit') = '{NON_DURABLE_SYNCHRONOUS_COMMIT}'
    THEN set_config('synchronous_commit', '{DURABLE_SYNCHRONOUS_COMMIT}', true)
    ELSE current_setting('synchronous_commit')
END"""
DURABLE_COMMIT = f"({COMMIT_DURABILITY}) <> '{NON_DURABLE_SYNCHRONOUS_COMMIT}'"
FORCE_DURABLE_COMMIT = f"SELECT {COMMIT_DURABILITY}"
CREATE_RUN = f"""
WITH existing AS (
    SELECT 1 FROM {RUNS_TABLE} WHERE tenant = $1 AND run_id = $2
), slot AS (
    INSERT INTO hawser_agents_tenants (tenant, open_runs)
    SELECT $1, 1
    WHERE NOT EXISTS (SELECT 1 FROM existing) AND NOT $9::boolean
        AND {DURABLE_COMMIT}
    ON CONFLICT (tenant) DO UPDATE SET open_runs = hawser_agents_tenants.open_runs + 1
    WHERE $7::integer IS NULL OR hawser_agents_tenants.open_runs < $7
    RETURNING 1
), run AS (
    INSERT INTO {RUNS_TABLE}
        (tenant, run_id, next_seq, epoch, journal_version, closed,
         parent_run_id, parent_effect, created_at, closed_at)
    SELECT $1, $2, $3::bigint, $4::bigint, $8::smallint, $9::boolean,
        $10::text, $11::bigint, {NOW_MS}, CASE WHEN $9::boolean THEN {NOW_MS} END
    WHERE NOT EXISTS (SELECT 1 FROM existing)
        AND ($9::boolean OR EXISTS (SELECT 1 FROM slot))
        AND {DURABLE_COMMIT}
    RETURNING 1
), entries AS (
    INSERT INTO hawser_agents_entries (tenant, run_id, seq, entry)
    SELECT $1, $2, s, e FROM unnest($5::integer[], $6::text[]) AS t(s, e)
    WHERE EXISTS (SELECT 1 FROM run)
)
SELECT
    EXISTS (SELECT 1 FROM existing) AS run_exists,
    EXISTS (SELECT 1 FROM slot) AS slot_taken
"""
APPEND_ENTRIES = f"""
WITH tenant_lock AS (
    SELECT 1 FROM hawser_agents_tenants WHERE tenant = $1 AND $8 FOR UPDATE
), bump AS (
    UPDATE {RUNS_TABLE} SET next_seq = $4, closed = $8,
        closed_at = CASE WHEN $8 THEN {NOW_MS} ELSE closed_at END
    WHERE tenant = $1 AND run_id = $2 AND next_seq = $3 AND epoch = $5
        AND NOT closed
        AND (NOT $8 OR EXISTS (SELECT 1 FROM tenant_lock))
        AND {DURABLE_COMMIT}
    RETURNING 1
), slot AS (
    UPDATE hawser_agents_tenants SET open_runs = open_runs - 1
    WHERE tenant = $1 AND $8 AND EXISTS (SELECT 1 FROM bump)
)
INSERT INTO hawser_agents_entries (tenant, run_id, seq, entry)
SELECT $1, $2, s, e FROM unnest($6::integer[], $7::text[]) AS t(s, e)
WHERE EXISTS (SELECT 1 FROM bump)
"""
CLAIM_RUN = f"""
UPDATE {RUNS_TABLE} SET epoch = epoch + 1
WHERE tenant = $1 AND run_id = $2 AND epoch = $3 AND next_seq = $4
    AND {DURABLE_COMMIT}
RETURNING epoch
"""
SELECT_RUN = f"""
SELECT next_seq, epoch, journal_version, closed, parent_run_id, parent_effect
FROM {RUNS_TABLE}
WHERE tenant = $1 AND run_id = $2
"""
SELECT_ENTRIES = """
SELECT seq, entry FROM hawser_agents_entries
WHERE tenant = $1 AND run_id = $2
ORDER BY seq
"""


class Queries(Protocol):
    async def fetchval(self, query: str, *args: Any) -> Any: ...


class Connection(Queries, Protocol):
    def transaction(
        self, *, isolation: str, readonly: bool
    ) -> AbstractAsyncContextManager[Any]: ...

    async def execute(self, query: str, *args: Any) -> str: ...

    async def fetchrow(self, query: str, *args: Any) -> Any: ...

    async def fetch(self, query: str, *args: Any) -> Sequence[Any]: ...


class Pool(Queries, Protocol):
    def acquire(self) -> AbstractAsyncContextManager[Connection]: ...

    async def execute(self, query: str, *args: Any) -> str: ...

    async def fetchrow(self, query: str, *args: Any) -> Any: ...

    async def fetch(self, query: str, *args: Any) -> Sequence[Any]: ...


def is_transient(error: Exception) -> bool:
    if isinstance(error, OSError):
        return True
    sqlstate = getattr(error, "sqlstate", None)
    return isinstance(sqlstate, str) and (
        sqlstate.startswith(CONNECTION_EXCEPTION_SQLSTATE_CLASS)
        or sqlstate in SERVER_UNREACHABLE_SQLSTATES
    )


def is_existing_run(error: Exception) -> bool:
    return (
        getattr(error, "sqlstate", None) == UNIQUE_VIOLATION_SQLSTATE
        and getattr(error, "table_name", None) == RUNS_TABLE
    )


@contextmanager
def transient_failures_as_unavailable(action: str) -> Iterator[None]:
    try:
        yield
    except Exception as error:
        if is_transient(error):
            raise unavailable(action, type(error).__name__) from error
        raise


@contextmanager
def _existing_run_as_conflict(run_id: str) -> Iterator[None]:
    try:
        yield
    except Exception as error:
        if is_existing_run(error):
            raise conflict("create", run_id) from error
        raise


@asynccontextmanager
async def _durable_transaction(
    connection: Connection, *, readonly: bool
) -> AsyncIterator[None]:
    async with connection.transaction(isolation="read_committed", readonly=readonly):
        await connection.execute(FORCE_DURABLE_COMMIT)
        yield


def _inserted_rows(command_status: str) -> int:
    return int(command_status.rpartition(" ")[2])


async def _found_schema_version(queries: Queries) -> int | None:
    if await queries.fetchval(MARKER_TABLE_EXISTS):
        version = await queries.fetchval(SELECT_SCHEMA_VERSION)
        if version is not None:
            return int(version)
    return None


async def _locked_schema_version(connection: Connection) -> int | None:
    await connection.execute(LOCK_SCHEMA)
    return await _found_schema_version(connection)


async def _delete_runs(
    connection: Connection, tenant: str, run_ids: Sequence[str]
) -> None:
    await connection.execute(DELETE_ENTRIES_OF_RUNS, tenant, run_ids)
    await connection.execute(DELETE_RUNS, tenant, run_ids)


async def _delete_closed_tree(connection: Connection, tenant: str, run_id: str) -> bool:
    run = await connection.fetchrow(LOCK_RUN, tenant, run_id)
    if run is None:
        return False
    if run["has_parent_row"]:
        raise RunNotDeletable(run_id, "child_run")
    members = await connection.fetch(SELECT_TREE_MEMBERS, tenant, run_id)
    open_members = [member["run_id"] for member in members if not member["closed"]]
    if open_members:
        raise RunNotDeletable(open_members[0], "open_run")
    await _delete_runs(connection, tenant, [member["run_id"] for member in members])
    return True


class PostgresStore:
    def __init__(
        self,
        pool: Pool,
        *,
        tenant_run_cap: int | None = None,
        encryption: JournalEncryption | None = None,
    ) -> None:
        self._entries = entry_codec(encryption)
        self._tenant_run_cap = checked_tenant_run_cap(tenant_run_cap)
        self._pool = pool
        self._session_defaults_confirmed = False
        self._schema_confirmed = False

    async def create_schema(self) -> None:
        action = "create_schema"
        with transient_failures_as_unavailable(action):
            await self._require_session_defaults(action)
            async with (
                self._pool.acquire() as connection,
                _durable_transaction(connection, readonly=False),
            ):
                found = await _locked_schema_version(connection)
                if found is None:
                    await connection.execute(CREATE_SCHEMA)
                else:
                    require_schema_version(found, MIGRATE_COMMAND)
        self._schema_confirmed = True

    async def migrate(self, *, dry_run: bool = False) -> MigrationReport:
        with transient_failures_as_unavailable(MIGRATE_ACTION):
            async with (
                self._pool.acquire() as connection,
                _durable_transaction(connection, readonly=dry_run),
            ):
                if dry_run:
                    found = await _found_schema_version(connection)
                else:
                    found = await _locked_schema_version(connection)
                steps = migration_steps(found)
                if steps and not dry_run:
                    await connection.execute(
                        CREATE_SCHEMA if found is None else UPGRADE_SCHEMA
                    )
        return migration_report(found, steps, dry_run)

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        require_entries("create", run_id, entries)
        require_whole_parent(run_id, parent)
        sealed = self._entries.seal_new_run(
            tenant, run_id, entries, journal_version, parent, closes
        )
        action = run_action("create", run_id)
        seqs = list(range(len(sealed)))
        new_run = (
            tenant,
            run_id,
            len(seqs),
            INITIAL_EPOCH,
            seqs,
            list(sealed),
            self._tenant_run_cap,
            journal_version,
            closes,
            *parent_columns(parent),
        )
        with transient_failures_as_unavailable(action):
            await self._require_usable(action)
            with _existing_run_as_conflict(run_id):
                outcome = await self._pool.fetchrow(CREATE_RUN, *new_run)
        if outcome["run_exists"]:
            raise conflict("create", run_id)
        if not closes and not outcome["slot_taken"]:
            raise cap_reached(tenant)
        return INITIAL_EPOCH

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        action = run_action("load", run_id)
        with transient_failures_as_unavailable(action):
            await self._require_usable(action)
            async with (
                self._pool.acquire() as connection,
                connection.transaction(isolation="repeatable_read", readonly=True),
            ):
                run = await connection.fetchrow(SELECT_RUN, tenant, run_id)
                if run is None:
                    return None
                rows = await connection.fetch(SELECT_ENTRIES, tenant, run_id)
        numbered_entries = ((row["seq"], row["entry"]) for row in rows)
        entries = entries_from_rows(run_id, run["next_seq"], numbered_entries)
        parent = parent_from_columns(run_id, run["parent_run_id"], run["parent_effect"])
        journal = Journal(
            entries, run["epoch"], run["journal_version"], run["closed"], parent
        )
        return self._entries.open(tenant, run_id, journal)

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        action = run_action("claim", run_id)
        with transient_failures_as_unavailable(action):
            await self._require_usable(action)
            claimed_epoch = await self._pool.fetchval(
                CLAIM_RUN, tenant, run_id, epoch, length
            )
        if claimed_epoch is None:
            raise conflict("claim", run_id)
        return int(claimed_epoch)

    async def list_runs(self, tenant: str, query: RunQuery) -> tuple[RunSummary, ...]:
        statement = LIST_RUNS[(query.state, query.root_only)]
        page = (tenant, query.after or "", query.limit + 1)
        with transient_failures_as_unavailable(LIST_RUNS_ACTION):
            await self._require_usable(LIST_RUNS_ACTION)
            rows = await self._pool.fetch(statement, *page)
        return tuple(
            run_summary(
                row["run_id"],
                row["closed"],
                row["parent_run_id"],
                row["created_at_ms"],
                row["closed_at_ms"],
            )
            for row in rows
        )

    async def run_tree(self, tenant: str, run_id: str) -> tuple[str, ...] | None:
        action = run_action("run_tree", run_id)
        with transient_failures_as_unavailable(action):
            await self._require_usable(action)
            rows = await self._pool.fetch(SELECT_RUN_TREE, tenant, run_id)
        return tuple(row["run_id"] for row in rows) or None

    async def delete_tree(self, tenant: str, run_id: str) -> bool:
        action = run_action("delete_tree", run_id)
        with transient_failures_as_unavailable(action):
            await self._require_usable(action)
            async with (
                self._pool.acquire() as connection,
                _durable_transaction(connection, readonly=False),
            ):
                return await _delete_closed_tree(connection, tenant, run_id)

    async def purge_closed(
        self,
        tenant: str,
        closed_before_ms: int,
        after: PurgeCursor | None,
        limit: int,
    ) -> PurgeBatch:
        statement = SELECT_PURGE_CANDIDATES[after is not None]
        params = purge_params(tenant, closed_before_ms, after, limit)
        with transient_failures_as_unavailable(PURGE_CLOSED_ACTION):
            await self._require_usable(PURGE_CLOSED_ACTION)
            async with (
                self._pool.acquire() as connection,
                _durable_transaction(connection, readonly=False),
            ):
                rows = await connection.fetch(statement, *params)
                eligible_trees = [
                    row["member_ids"] for row in rows if row["member_ids"] is not None
                ]
                if eligible_trees:
                    members = [member for tree in eligible_trees for member in tree]
                    await _delete_runs(connection, tenant, members)
        candidates = [PurgeCursor(row["closed_at_ms"], row["run_id"]) for row in rows]
        return purge_batch(len(eligible_trees), candidates, limit)

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        require_entries("append", run_id, entries)
        sealed = self._entries.seal_append(tenant, run_id, seq, entries, closes)
        action = run_action("append", run_id)
        next_seq = seq + len(sealed)
        seqs = list(range(seq, next_seq))
        batch = (tenant, run_id, seq, next_seq, epoch, seqs, list(sealed), closes)
        with transient_failures_as_unavailable(action):
            await self._require_usable(action)
            status = await self._pool.execute(APPEND_ENTRIES, *batch)
        if _inserted_rows(status) == 0:
            raise conflict("append", run_id)

    async def _require_usable(self, action: str) -> None:
        await self._require_session_defaults(action)
        await self._require_current_schema()

    async def _require_session_defaults(self, action: str) -> None:
        if self._session_defaults_confirmed:
            return
        isolation = await self._pool.fetchval(SHOW_SESSION_DEFAULTS)
        if isolation in NON_READ_COMMITTED_ISOLATIONS:
            cause = (
                f"postgres default_transaction_isolation is {isolation}, "
                f"the store needs {READ_COMMITTED_ISOLATION}"
            )
            raise misconfigured(action, cause)
        self._session_defaults_confirmed = True

    async def _require_current_schema(self) -> None:
        if self._schema_confirmed:
            return
        found = await _found_schema_version(self._pool)
        require_schema_version(
            EMPTY_STORE_VERSION if found is None else found, MIGRATE_COMMAND
        )
        self._schema_confirmed = True
