import asyncio
import os
import pathlib
import shlex
import sqlite3
import time
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import dataclass
from functools import partial
from typing import TypeVar

from hawser_agents.errors import RunConflict, RunNotDeletable
from hawser_agents.stores.contract import (
    CHILD_RUNS_INDEX,
    INITIAL_EPOCH,
    OPEN_RUNS_INDEX,
    PARENT_CONSTRAINT,
    RUNS_TABLE,
    SCHEMA_VERSION,
    UPGRADABLE_SCHEMA_VERSION,
    WHOLE_PARENT_LINK,
    Journal,
    MigrationReport,
    Parent,
    PurgeBatch,
    PurgeCursor,
    RunQuery,
    RunState,
    RunSummary,
    cap_reached,
    checked_tenant_run_cap,
    closed_root_candidates,
    conflict,
    create_runs_indexes,
    entries_from_rows,
    host_now_ms,
    migration_report,
    migration_steps,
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

BUSY_TIMEOUT_MS = 5000
CHECKPOINT_WAIT_MS = 1000
WAIT_FOR_LOCKS = f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}"
WAIT_FOR_CHECKPOINT = f"PRAGMA busy_timeout = {CHECKPOINT_WAIT_MS}"
CHECKPOINT_TRUNCATE = "PRAGMA wal_checkpoint(TRUNCATE)"
REWRITE_WITHOUT_FREE_SPACE = "VACUUM"
MAX_APPENDS_PER_COMMIT = 64
MAX_ENTRY_BYTES_PER_COMMIT = 1024 * 1024
PRIMARY_RESULT_CODE_MASK = 0xFF
UNVERSIONED = 0
MS_PER_S = 1000
WAL_RETRY_INTERVAL_S = 0.005
BUSY_RESULT_CODES = frozenset({sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED})
TRANSIENT_RESULT_CODES = BUSY_RESULT_CODES | frozenset(
    {
        sqlite3.SQLITE_IOERR,
        sqlite3.SQLITE_FULL,
        sqlite3.SQLITE_CANTOPEN,
        sqlite3.SQLITE_PROTOCOL,
    }
)

RECORD_SCHEMA_VERSION = f"PRAGMA user_version = {SCHEMA_VERSION}"
CREATED_AT_COLUMN = "created_at INTEGER NOT NULL DEFAULT 0"
CLOSED_AT_COLUMN = "closed_at INTEGER NULL"
OPEN_RUN = "closed = 0"
CLOSED_RUN = "closed = 1"
CREATE_RUNS_INDEXES = create_runs_indexes(open_run=OPEN_RUN)
RUNS_KEY_INDEX = f"sqlite_autoindex_{RUNS_TABLE}_1"
RUNS_BY_KEY = f"{RUNS_TABLE} INDEXED BY {RUNS_KEY_INDEX}"
CLOSURE = run_closure(
    tenant_param="?1",
    join_child_rows=f"CROSS JOIN {RUNS_TABLE} c INDEXED BY {CHILD_RUNS_INDEX}",
)


def list_runs_statement(state: RunState, filters: str) -> str:
    index_hint = f" INDEXED BY {OPEN_RUNS_INDEX}" if state == "open" else ""
    return f"""
    SELECT run_id, closed, parent_run_id, created_at, closed_at
    FROM {RUNS_TABLE}{index_hint}
    WHERE tenant = ?1{filters} AND run_id > ?2
    ORDER BY run_id LIMIT ?3
    """


LIST_RUNS = {
    (state, root_only): list_runs_statement(state, filters)
    for (state, root_only), filters in run_list_filters(OPEN_RUN, CLOSED_RUN).items()
}
TREE_OF_RUN = f"WITH RECURSIVE start_runs (run_id) AS (SELECT ?2), {CLOSURE}"
TREE_MEMBER_ROWS = f"""
run_tree t
CROSS JOIN {RUNS_TABLE} r INDEXED BY {RUNS_KEY_INDEX}
WHERE r.tenant = t.tenant AND r.run_id = t.run_id
"""
SELECT_RUN_TREE = f"""
{TREE_OF_RUN}
SELECT r.run_id FROM {TREE_MEMBER_ROWS}
ORDER BY r.run_id <> t.root_run_id, r.created_at, r.run_id
"""
SELECT_PARENT_ROW = f"""
SELECT EXISTS (
    SELECT 1 FROM {RUNS_TABLE} p
    WHERE p.tenant = r.tenant AND p.run_id = r.parent_run_id
)
FROM {RUNS_TABLE} r
WHERE r.tenant = ?1 AND r.run_id = ?2
"""
SELECT_FIRST_OPEN_MEMBER = f"""
{TREE_OF_RUN}
SELECT r.run_id FROM {TREE_MEMBER_ROWS} AND NOT r.closed
ORDER BY r.created_at, r.run_id LIMIT 1
"""
ENTRIES_BY_KEY = (
    "hawser_agents_entries INDEXED BY sqlite_autoindex_hawser_agents_entries_1"
)
DELETE_TREE_ENTRIES = f"""
{TREE_OF_RUN}
DELETE FROM {ENTRIES_BY_KEY}
WHERE tenant = ?1 AND run_id IN (SELECT run_id FROM run_tree)
"""
DELETE_TREE_RUNS = f"""
{TREE_OF_RUN}
DELETE FROM {RUNS_BY_KEY}
WHERE tenant = ?1 AND run_id IN (SELECT run_id FROM run_tree)
"""
PURGE_CUTOFF = "?2"
PURGE_CANDIDATES = {
    after_cursor: closed_root_candidates(
        tenant_param="?1",
        cutoff=PURGE_CUTOFF,
        after="(?4, ?5)" if after_cursor else None,
        limit_param="?3",
    )
    for after_cursor in (False, True)
}
TREES_OF_CANDIDATES = {
    after_cursor: f"""
    WITH RECURSIVE candidates (run_id, closed_at) AS ({candidates}),
    start_runs (run_id) AS (SELECT run_id FROM candidates), {CLOSURE},
    eligible (root_run_id) AS (
        SELECT t.root_run_id FROM {TREE_MEMBER_ROWS}
        GROUP BY t.root_run_id
        HAVING min(coalesce(r.closed AND r.closed_at < {PURGE_CUTOFF}, 0)) = 1
    )"""
    for after_cursor, candidates in PURGE_CANDIDATES.items()
}
ELIGIBLE_MEMBERS = """
SELECT run_id FROM run_tree
WHERE root_run_id IN (SELECT root_run_id FROM eligible)
"""
SELECT_PURGE_CANDIDATES = {
    after_cursor: f"""
    {trees}
    SELECT run_id, closed_at, run_id IN (SELECT root_run_id FROM eligible)
    FROM candidates
    ORDER BY closed_at, run_id
    """
    for after_cursor, trees in TREES_OF_CANDIDATES.items()
}
DELETE_PURGED_ENTRIES = {
    after_cursor: f"""
    {trees}
    DELETE FROM {ENTRIES_BY_KEY}
    WHERE tenant = ?1 AND run_id IN ({ELIGIBLE_MEMBERS})
    """
    for after_cursor, trees in TREES_OF_CANDIDATES.items()
}
DELETE_PURGED_RUNS = {
    after_cursor: f"""
    {trees}
    DELETE FROM {RUNS_BY_KEY}
    WHERE tenant = ?1 AND run_id IN ({ELIGIBLE_MEMBERS})
    """
    for after_cursor, trees in TREES_OF_CANDIDATES.items()
}
CREATE_SCHEMA = (
    f"""
    CREATE TABLE {RUNS_TABLE} (
        tenant TEXT NOT NULL,
        run_id TEXT NOT NULL,
        next_seq INTEGER NOT NULL,
        epoch INTEGER NOT NULL,
        journal_version INTEGER NOT NULL,
        closed INTEGER NOT NULL DEFAULT 0,
        parent_run_id TEXT NULL,
        parent_effect INTEGER NULL,
        {CREATED_AT_COLUMN},
        {CLOSED_AT_COLUMN},
        PRIMARY KEY (tenant, run_id),
        CONSTRAINT {PARENT_CONSTRAINT} CHECK ({WHOLE_PARENT_LINK})
    )
    """,
    *CREATE_RUNS_INDEXES,
    """
    CREATE TABLE hawser_agents_entries (
        tenant TEXT NOT NULL,
        run_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        entry TEXT NOT NULL,
        PRIMARY KEY (tenant, run_id, seq)
    )
    """,
    """
    CREATE TABLE hawser_agents_tenants (
        tenant TEXT NOT NULL PRIMARY KEY,
        open_runs INTEGER NOT NULL CHECK (open_runs >= 0)
    )
    """,
    RECORD_SCHEMA_VERSION,
)
ADD_RUN_TIMES = (
    f"ALTER TABLE {RUNS_TABLE} ADD COLUMN {CREATED_AT_COLUMN}",
    f"ALTER TABLE {RUNS_TABLE} ADD COLUMN {CLOSED_AT_COLUMN}",
)
STAMP_UPGRADED_RUNS = f"""
UPDATE {RUNS_TABLE} SET created_at = ?1, closed_at = CASE WHEN closed = 1 THEN ?1 END
"""
SELECT_USER_VERSION = "PRAGMA user_version"
BEGIN_WRITE = "BEGIN IMMEDIATE"
BEGIN_SNAPSHOT = "BEGIN"
TAKE_TENANT_SLOT = """
INSERT INTO hawser_agents_tenants (tenant, open_runs)
VALUES (?1, 1)
ON CONFLICT (tenant) DO UPDATE SET open_runs = open_runs + 1
WHERE ?2 IS NULL OR open_runs < ?2
"""
RELEASE_TENANT_SLOT = """
UPDATE hawser_agents_tenants SET open_runs = open_runs - 1
WHERE tenant = ?
"""
INSERT_RUN = f"""
INSERT INTO {RUNS_TABLE}
    (tenant, run_id, next_seq, epoch, journal_version, closed,
     parent_run_id, parent_effect, created_at, closed_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""
INSERT_ENTRY = """
INSERT INTO hawser_agents_entries (tenant, run_id, seq, entry)
VALUES (?, ?, ?, ?)
"""
AT_EXPECTED_OPEN_RUN = """
WHERE tenant = ? AND run_id = ? AND next_seq = ? AND epoch = ? AND NOT closed
"""
ADVANCE_NEXT_SEQ = f"UPDATE {RUNS_TABLE} SET next_seq = ? {AT_EXPECTED_OPEN_RUN}"
ADVANCE_NEXT_SEQ_AND_CLOSE = f"""
UPDATE {RUNS_TABLE} SET next_seq = ?, closed = 1, closed_at = ? {AT_EXPECTED_OPEN_RUN}
"""
ADVANCE_EPOCH = """
UPDATE hawser_agents_runs SET epoch = epoch + 1
WHERE tenant = ? AND run_id = ? AND epoch = ? AND next_seq = ?
"""
SELECT_RUN = """
SELECT next_seq, epoch, journal_version, closed, parent_run_id, parent_effect
FROM hawser_agents_runs
WHERE tenant = ? AND run_id = ?
"""
SELECT_ENTRIES = """
SELECT seq, entry FROM hawser_agents_entries
WHERE tenant = ? AND run_id = ?
ORDER BY seq
"""

SAVEPOINT_APPEND = "SAVEPOINT hawser_agents_append"
ROLLBACK_TO_APPEND = "ROLLBACK TO hawser_agents_append"
RELEASE_APPEND = "RELEASE hawser_agents_append"
APPEND = "append"
CREATE_SCHEMA_ACTION = "create_schema"
MIGRATE_ACTION = "migrate"
LIST_RUNS_ACTION = "list_runs"
PURGE_CLOSED_ACTION = "purge_closed"

Result = TypeVar("Result")
AppendFailure = RunConflict | sqlite3.Error


@dataclass(frozen=True)
class AppendRequest:
    tenant: str
    run_id: str
    epoch: int
    seq: int
    entries: tuple[str, ...]
    closes: bool


@dataclass(frozen=True)
class PendingAppend:
    request: AppendRequest
    entry_bytes: int
    outcome: asyncio.Future[None]


def utf8_size(entries: Sequence[str]) -> int:
    return sum(len(entry.encode()) for entry in entries)


def split_commit_batch(
    queue: Sequence[PendingAppend],
) -> tuple[list[PendingAppend], list[PendingAppend]]:
    batch: list[PendingAppend] = []
    batch_bytes = 0
    for position, pending in enumerate(queue):
        batch_is_full = len(batch) == MAX_APPENDS_PER_COMMIT
        exceeds_bytes = batch_bytes + pending.entry_bytes > MAX_ENTRY_BYTES_PER_COMMIT
        if batch and (batch_is_full or exceeds_bytes):
            return batch, list(queue[position:])
        batch.append(pending)
        batch_bytes += pending.entry_bytes
    return batch, []


def _has_primary_result_code(error: sqlite3.Error, codes: frozenset[int]) -> bool:
    result_code = getattr(error, "sqlite_errorcode", None)
    return result_code is not None and result_code & PRIMARY_RESULT_CODE_MASK in codes


def is_transient(error: sqlite3.Error) -> bool:
    return _has_primary_result_code(error, TRANSIENT_RESULT_CODES)


def _enter_wal_mode(connection: sqlite3.Connection) -> None:
    deadline = time.monotonic() + BUSY_TIMEOUT_MS / MS_PER_S
    while True:
        try:
            connection.execute("PRAGMA journal_mode=WAL")
        except sqlite3.OperationalError as error:
            if (
                not _has_primary_result_code(error, BUSY_RESULT_CODES)
                or time.monotonic() >= deadline
            ):
                raise
            time.sleep(WAL_RETRY_INTERVAL_S)
        else:
            return


def migrate_command(path: str) -> str:
    return f"hawser-agents-migrate --sqlite {shlex.quote(path)}"


def connect_durable(path: str) -> sqlite3.Connection:
    connection = sqlite3.connect(path, isolation_level=None)
    try:
        connection.execute(WAIT_FOR_LOCKS)
        _enter_wal_mode(connection)
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("PRAGMA secure_delete = ON")
    except BaseException:
        connection.close()
        raise
    return connection


def connect_read_only(path: str) -> sqlite3.Connection:
    address = f"{pathlib.Path(path).resolve().as_uri()}?mode=ro"
    connection = sqlite3.connect(address, uri=True, isolation_level=None)
    try:
        connection.execute(WAIT_FOR_LOCKS)
    except BaseException:
        connection.close()
        raise
    return connection


def _connect_current(path: str) -> sqlite3.Connection:
    connection = connect_durable(path)
    try:
        _require_current_schema(connection, path)
    except BaseException:
        connection.close()
        raise
    return connection


@contextmanager
def _transaction(connection: sqlite3.Connection, begin: str) -> Iterator[None]:
    connection.execute(begin)
    try:
        yield
        connection.execute("COMMIT")
    except BaseException:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise


def _found_schema_version(connection: sqlite3.Connection) -> int | None:
    (user_version,) = connection.execute(SELECT_USER_VERSION).fetchone()
    return None if user_version == UNVERSIONED else int(user_version)


def _require_current_schema(connection: sqlite3.Connection, path: str) -> None:
    if _found_schema_version(connection) == SCHEMA_VERSION:
        return
    with _transaction(connection, BEGIN_WRITE):
        found = _found_schema_version(connection)
        if found is not None:
            require_schema_version(found, migrate_command(path))
            return
        _create_schema(connection)


def _create_schema(connection: sqlite3.Connection) -> None:
    for statement in CREATE_SCHEMA:
        connection.execute(statement)


def _upgrade_schema(connection: sqlite3.Connection) -> None:
    for statement in ADD_RUN_TIMES:
        connection.execute(statement)
    connection.execute(STAMP_UPGRADED_RUNS, (host_now_ms(),))
    for statement in (*CREATE_RUNS_INDEXES, RECORD_SCHEMA_VERSION):
        connection.execute(statement)


def _migrate(connection: sqlite3.Connection, dry_run: bool) -> MigrationReport:
    with _transaction(connection, BEGIN_SNAPSHOT if dry_run else BEGIN_WRITE):
        found = _found_schema_version(connection)
        steps = migration_steps(found)
        if steps and not dry_run:
            if found is None:
                _create_schema(connection)
            else:
                _upgrade_schema(connection)
    return migration_report(found, steps, dry_run)


def _plan_file(path: str) -> MigrationReport:
    if not os.path.exists(path):
        return migration_report(None, migration_steps(None), dry_run=True)
    with closing(connect_read_only(path)) as connection:
        return _migrate(connection, dry_run=True)


def _migrate_file(path: str, dry_run: bool) -> MigrationReport:
    if dry_run:
        return _plan_file(path)
    with closing(connect_durable(path)) as connection:
        if _found_schema_version(connection) != UPGRADABLE_SCHEMA_VERSION:
            return _migrate(connection, dry_run=False)
        connection.execute(REWRITE_WITHOUT_FREE_SPACE)
        report = _migrate(connection, dry_run=False)
        _checkpoint_truncate(connection)
        return report


def _insert_entries(
    connection: sqlite3.Connection,
    tenant: str,
    run_id: str,
    first_seq: int,
    entries: Sequence[str],
) -> None:
    numbered_entries = enumerate(entries, start=first_seq)
    connection.executemany(
        INSERT_ENTRY, ((tenant, run_id, seq, entry) for seq, entry in numbered_entries)
    )


def _create(
    connection: sqlite3.Connection,
    tenant: str,
    run_id: str,
    entries: Sequence[str],
    journal_version: int,
    closes: bool,
    parent: Parent | None,
    tenant_run_cap: int | None,
) -> int:
    with _transaction(connection, BEGIN_WRITE):
        if connection.execute(SELECT_RUN, (tenant, run_id)).fetchone() is not None:
            raise conflict("create", run_id)
        if not closes:
            slot = connection.execute(TAKE_TENANT_SLOT, (tenant, tenant_run_cap))
            if slot.rowcount != 1:
                raise cap_reached(tenant)
        created_at_ms = host_now_ms()
        new_run = (
            tenant,
            run_id,
            len(entries),
            INITIAL_EPOCH,
            journal_version,
            closes,
            *parent_columns(parent),
            created_at_ms,
            created_at_ms if closes else None,
        )
        connection.execute(INSERT_RUN, new_run)
        _insert_entries(connection, tenant, run_id, 0, entries)
    return INITIAL_EPOCH


def _load(connection: sqlite3.Connection, tenant: str, run_id: str) -> Journal | None:
    with _transaction(connection, BEGIN_SNAPSHOT):
        run = connection.execute(SELECT_RUN, (tenant, run_id)).fetchone()
        if run is None:
            return None
        rows = connection.execute(SELECT_ENTRIES, (tenant, run_id)).fetchall()
    next_seq, epoch, journal_version, closed, parent_run_id, parent_effect = run
    entries = entries_from_rows(run_id, next_seq, rows)
    parent = parent_from_columns(run_id, parent_run_id, parent_effect)
    return Journal(entries, epoch, journal_version, bool(closed), parent)


def _list_runs(
    connection: sqlite3.Connection, tenant: str, query: RunQuery
) -> tuple[RunSummary, ...]:
    statement = LIST_RUNS[(query.state, query.root_only)]
    rows = connection.execute(statement, (tenant, query.after or "", query.limit + 1))
    return tuple(
        run_summary(run_id, bool(closed), parent_run_id, created_at_ms, closed_at_ms)
        for run_id, closed, parent_run_id, created_at_ms, closed_at_ms in rows
    )


def _run_tree(
    connection: sqlite3.Connection, tenant: str, run_id: str
) -> tuple[str, ...] | None:
    rows = connection.execute(SELECT_RUN_TREE, (tenant, run_id)).fetchall()
    return tuple(member for (member,) in rows) or None


def _delete_closed_tree(
    connection: sqlite3.Connection, tenant: str, run_id: str
) -> bool:
    run = (tenant, run_id)
    parent_row = connection.execute(SELECT_PARENT_ROW, run).fetchone()
    if parent_row is None:
        return False
    (has_parent_row,) = parent_row
    if has_parent_row:
        raise RunNotDeletable(run_id, "child_run")
    open_member = connection.execute(SELECT_FIRST_OPEN_MEMBER, run).fetchone()
    if open_member is not None:
        (open_run_id,) = open_member
        raise RunNotDeletable(open_run_id, "open_run")
    connection.execute(DELETE_TREE_ENTRIES, run)
    connection.execute(DELETE_TREE_RUNS, run)
    return True


def _checkpoint_truncate(connection: sqlite3.Connection) -> None:
    connection.execute(WAIT_FOR_CHECKPOINT)
    try:
        connection.execute(CHECKPOINT_TRUNCATE).fetchall()
    finally:
        connection.execute(WAIT_FOR_LOCKS)


def _delete_tree(connection: sqlite3.Connection, tenant: str, run_id: str) -> bool:
    with _transaction(connection, BEGIN_WRITE):
        deleted = _delete_closed_tree(connection, tenant, run_id)
    _checkpoint_truncate(connection)
    return deleted


def _purge_closed(
    connection: sqlite3.Connection,
    tenant: str,
    closed_before_ms: int,
    after: PurgeCursor | None,
    limit: int,
) -> PurgeBatch:
    after_cursor = after is not None
    params = purge_params(tenant, closed_before_ms, after, limit)
    with _transaction(connection, BEGIN_WRITE):
        rows = connection.execute(
            SELECT_PURGE_CANDIDATES[after_cursor], params
        ).fetchall()
        deleted = sum(eligible for _, _, eligible in rows)
        if deleted:
            connection.execute(DELETE_PURGED_ENTRIES[after_cursor], params)
            connection.execute(DELETE_PURGED_RUNS[after_cursor], params)
    _checkpoint_truncate(connection)
    candidates = [PurgeCursor(closed_at_ms, root) for root, closed_at_ms, _ in rows]
    return purge_batch(deleted, candidates, limit)


def _claim(
    connection: sqlite3.Connection, tenant: str, run_id: str, epoch: int, length: int
) -> int:
    claimed = connection.execute(ADVANCE_EPOCH, (tenant, run_id, epoch, length))
    if claimed.rowcount != 1:
        raise conflict("claim", run_id)
    return epoch + 1


def _advance_run(
    connection: sqlite3.Connection, request: AppendRequest, now_ms: int
) -> bool:
    next_seq = request.seq + len(request.entries)
    expected_run = (request.tenant, request.run_id, request.seq, request.epoch)
    if request.closes:
        advanced = connection.execute(
            ADVANCE_NEXT_SEQ_AND_CLOSE, (next_seq, now_ms, *expected_run)
        )
    else:
        advanced = connection.execute(ADVANCE_NEXT_SEQ, (next_seq, *expected_run))
    return advanced.rowcount == 1


def _append_rows(
    connection: sqlite3.Connection, request: AppendRequest, now_ms: int
) -> RunConflict | None:
    if not _advance_run(connection, request, now_ms):
        return conflict(APPEND, request.run_id)
    _insert_entries(
        connection, request.tenant, request.run_id, request.seq, request.entries
    )
    if request.closes:
        connection.execute(RELEASE_TENANT_SLOT, (request.tenant,))
    return None


def _append_isolated(
    connection: sqlite3.Connection, request: AppendRequest, now_ms: int
) -> AppendFailure | None:
    connection.execute(SAVEPOINT_APPEND)
    try:
        failure: AppendFailure | None = _append_rows(connection, request, now_ms)
    except sqlite3.Error as error:
        if is_transient(error):
            raise
        connection.execute(ROLLBACK_TO_APPEND)
        failure = error
    connection.execute(RELEASE_APPEND)
    return failure


def _append_in_one_commit(
    connection: sqlite3.Connection, requests: Sequence[AppendRequest]
) -> list[AppendFailure | None]:
    with _transaction(connection, BEGIN_WRITE):
        now_ms = host_now_ms()
        return [_append_isolated(connection, request, now_ms) for request in requests]


def _store_failure(action: str, error: Exception) -> Exception:
    if not (isinstance(error, sqlite3.Error) and is_transient(error)):
        return error
    failure = unavailable(action, f"sqlite {error.sqlite_errorname}")
    failure.__cause__ = error
    return failure


def _settle(pending: PendingAppend, failure: Exception | None) -> None:
    if pending.outcome.done():
        return
    if failure is None:
        pending.outcome.set_result(None)
        return
    action = run_action(APPEND, pending.request.run_id)
    pending.outcome.set_exception(_store_failure(action, failure))


def _abandon(pending: PendingAppend, error: BaseException) -> None:
    if pending.outcome.done():
        return
    if isinstance(error, asyncio.CancelledError):
        pending.outcome.cancel()
        return
    pending.outcome.set_exception(error)


def _connect_only(connection: sqlite3.Connection) -> None:
    return None


class SQLiteStore:
    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        tenant_run_cap: int | None = None,
        encryption: JournalEncryption | None = None,
    ) -> None:
        self._entries = entry_codec(encryption)
        self._tenant_run_cap = checked_tenant_run_cap(tenant_run_cap)
        self._path = os.fspath(path)
        self._executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="hawser-agents-sqlite"
        )
        self._connection: sqlite3.Connection | None = None
        self._pending_appends: list[PendingAppend] = []
        self._committer: asyncio.Task[None] | None = None

    async def close(self) -> None:
        if self._committer is not None:
            await asyncio.wait((self._committer,))
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(self._executor, self._disconnect)
        self._executor.shutdown()

    async def create_schema(self) -> None:
        await self._on_store_thread(CREATE_SCHEMA_ACTION, _connect_only)

    async def migrate(self, *, dry_run: bool = False) -> MigrationReport:
        work = partial(_migrate_file, path=self._path, dry_run=dry_run)
        return await self._on_executor(MIGRATE_ACTION, work)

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
        work = partial(
            _create,
            tenant=tenant,
            run_id=run_id,
            entries=sealed,
            journal_version=journal_version,
            closes=closes,
            parent=parent,
            tenant_run_cap=self._tenant_run_cap,
        )
        return await self._on_store_thread(run_action("create", run_id), work)

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        work = partial(_load, tenant=tenant, run_id=run_id)
        journal = await self._on_store_thread(run_action("load", run_id), work)
        if journal is None:
            return None
        return self._entries.open(tenant, run_id, journal)

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        work = partial(_claim, tenant=tenant, run_id=run_id, epoch=epoch, length=length)
        return await self._on_store_thread(run_action("claim", run_id), work)

    async def list_runs(self, tenant: str, query: RunQuery) -> tuple[RunSummary, ...]:
        work = partial(_list_runs, tenant=tenant, query=query)
        return await self._on_store_thread(LIST_RUNS_ACTION, work)

    async def run_tree(self, tenant: str, run_id: str) -> tuple[str, ...] | None:
        work = partial(_run_tree, tenant=tenant, run_id=run_id)
        return await self._on_store_thread(run_action("run_tree", run_id), work)

    async def delete_tree(self, tenant: str, run_id: str) -> bool:
        work = partial(_delete_tree, tenant=tenant, run_id=run_id)
        return await self._on_store_thread(run_action("delete_tree", run_id), work)

    async def purge_closed(
        self,
        tenant: str,
        closed_before_ms: int,
        after: PurgeCursor | None,
        limit: int,
    ) -> PurgeBatch:
        work = partial(
            _purge_closed,
            tenant=tenant,
            closed_before_ms=closed_before_ms,
            after=after,
            limit=limit,
        )
        return await self._on_store_thread(PURGE_CLOSED_ACTION, work)

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        require_entries(APPEND, run_id, entries)
        sealed = self._entries.seal_append(tenant, run_id, seq, entries, closes)
        request = AppendRequest(tenant, run_id, epoch, seq, sealed, closes)
        outcome = asyncio.get_running_loop().create_future()
        self._pending_appends.append(
            PendingAppend(request, utf8_size(request.entries), outcome)
        )
        if self._committer is None or self._committer.done():
            self._committer = asyncio.create_task(self._commit_pending_appends())
        await outcome

    async def _commit_pending_appends(self) -> None:
        while self._pending_appends:
            waiting = [
                pending
                for pending in self._pending_appends
                if not pending.outcome.done()
            ]
            batch, self._pending_appends = split_commit_batch(waiting)
            if batch:
                await self._commit(batch)

    async def _commit(self, batch: Sequence[PendingAppend]) -> None:
        requests = tuple(pending.request for pending in batch)
        failures: Sequence[Exception | None]
        try:
            failures = await self._run_on_store_thread(
                partial(_append_in_one_commit, requests=requests)
            )
        except sqlite3.Error as error:
            failures = [error] * len(batch)
        except BaseException as error:
            for pending in (*batch, *self._pending_appends):
                _abandon(pending, error)
            self._pending_appends = []
            if isinstance(error, Exception):
                return
            raise
        for pending, failure in zip(batch, failures, strict=True):
            _settle(pending, failure)

    async def _on_store_thread(
        self, action: str, work: Callable[[sqlite3.Connection], Result]
    ) -> Result:
        return await self._on_executor(action, lambda: work(self._connected()))

    async def _on_executor(self, action: str, work: Callable[[], Result]) -> Result:
        loop = asyncio.get_running_loop()
        try:
            return await loop.run_in_executor(self._executor, work)
        except sqlite3.Error as error:
            raise _store_failure(action, error)

    async def _run_on_store_thread(
        self, work: Callable[[sqlite3.Connection], Result]
    ) -> Result:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._executor, lambda: work(self._connected())
        )

    def _connected(self) -> sqlite3.Connection:
        if self._connection is None:
            self._connection = _connect_current(self._path)
        return self._connection

    def _disconnect(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None
