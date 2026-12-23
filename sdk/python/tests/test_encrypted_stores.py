import asyncio
import re
import shutil
import subprocess
import sys
import traceback
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from crash_child import (
    DENIAL_REASON,
    MODEL,
    USER_INPUT,
    SchemaStore,
    StoreLocation,
    build_agent,
    deterministic_providers,
    executed_keys,
    recorded_tools,
)
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from fake_provider import (
    FakeProvider,
    ReplyScript,
    openai_text,
    openai_tool_calls,
    reply_by_tool_results,
)
from store_harness import (
    DurableBackend,
    RecordingPool,
    Row,
    open_postgres_pool,
    trace_sqlite_statements,
)
from test_resume import (
    APPROVAL_CALL_ID,
    APPROVAL_TASK,
    ONE_TOOL_TASK,
    ONE_TOOL_TASK_ENTRY_TYPES,
    LostAcknowledgementStore,
    PassThroughStore,
    entry_types,
)
from tracing_harness import instant

from hawser_agents import (
    Agent,
    JournalEncryption,
    JournalError,
    JournalKeyMissing,
    JournalSealCap,
    JournalTampered,
    PostgresStore,
    RunConflict,
    RunResult,
    SQLiteStore,
    tool,
)
from hawser_agents.run.store_calls import StoreCalls
from hawser_agents.stores import Journal, Parent, Store
from hawser_agents.stores.contract import DEFAULT_TENANT
from hawser_agents.stores.journal_cipher import (
    NONCE_BYTES,
    EntryAad,
    key_id,
    run_key,
    run_scope,
    seal_entry,
)
from hawser_agents.tools import Tool

K1 = bytes(range(32))
K2 = bytes(range(100, 132))
SEALED_START = "hae2:"
JOURNAL_VERSION = 2
PARENT = Parent(run_id="parent-run", effect=4)
UPDATE_RUN = "UPDATE hawser_agents_runs SET"
OF_RUN = "WHERE run_id = '{run_id}'"
CLOSE_ROW = {
    "sqlite": "closed = 1, closed_at = 0",
    "postgres": "closed = true, closed_at = now()",
}
REOPEN_ROW = "closed = false, closed_at = NULL"
SEAL_CAP = 2**30
MARK = "MARK-"
ENTRIES = (
    '{"type":"start","note":"plain-zero"}',
    '{"type":"step","note":"plain-one"}',
    '{"type":"end","note":"plain-two"}',
)
RIVAL_ENTRIES = ('{"type":"rival","note":"first"}', '{"type":"rival","note":"second"}')
APPENDED_ENTRY = '{"type":"appended","note":"after-upgrade"}'
CLOSING_ENTRY = '{"type":"closing","note":"after-upgrade"}'
APPROVED_OUTPUT = "The report was handled."
V2_SQLITE_STORE = (
    Path(__file__).resolve().parents[3] / "conformance" / "stores" / "v2" / "sqlite.db"
)
FIXTURE_TENANT = "fixture"
SQL_STRING = re.compile(r"'(?:[^']|'')*'")
SQL_NUMBER = re.compile(r"\b\d+\b")
MARKED_TASK = reply_by_tool_results(
    {
        0: openai_tool_calls(("call_weather", "get_weather", {"city": "MARK-args"})),
        1: openai_tool_calls(
            (APPROVAL_CALL_ID, "send_report", {"summary": "MARK-summary"})
        ),
        2: openai_text("MARK-output"),
    }
)
WITHOUT_CRYPTOGRAPHY = """
import asyncio
import sys


class NoCryptography:
    def find_spec(self, name, path=None, target=None):
        if name == "cryptography" or name.startswith("cryptography."):
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return None


sys.meta_path.insert(0, NoCryptography())

from hawser_agents import JournalEncryption, PostgresStore, SQLiteStore


async def main(plain_path, sealed_path):
    store = SQLiteStore(plain_path)
    await store.create("t", "r", ['{"a":1}'], 2, closes=False, parent=None)
    print((await store.load("t", "r")).entries)
    await store.close()
    encryption = JournalEncryption([bytes(32)])
    for build in (
        lambda: SQLiteStore(sealed_path, encryption=encryption),
        lambda: PostgresStore(object(), encryption=encryption),
    ):
        try:
            build()
        except ImportError as error:
            print(error)


asyncio.run(main(sys.argv[1], sys.argv[2]))
"""
NEEDS_CRYPTOGRAPHY = (
    "journal encryption needs the cryptography package: "
    "pip install 'hawser-agents[encryption]'"
)

Operation = Callable[[Agent, str], Awaitable[RunResult]]
Scenario = Callable[[Agent, str], Awaitable[list[RunResult]]]


def sealing(*keys: bytes, allow_plaintext_rows: bool = False) -> JournalEncryption:
    return JournalEncryption(keys, allow_plaintext_rows)


def sealed_by(key: bytes) -> str:
    return f"{SEALED_START}{key_id(key)}:"


def key_not_configured(run_id: str, key: bytes) -> str:
    return (
        f"run {run_id!r} entry 0 is sealed with journal key {key_id(key)}, "
        "which is not configured"
    )


def flipped(text: str) -> str:
    middle = len(text) // 2
    replacement = "B" if text[middle] == "A" else "A"
    return text[:middle] + replacement + text[middle + 1 :]


def normalized(statements: Sequence[str]) -> list[str]:
    return [SQL_NUMBER.sub("?", SQL_STRING.sub("?", sql)) for sql in statements]


def sqlite_bytes(location: StoreLocation) -> bytes:
    if location.kind != "sqlite":
        return b""
    files = (Path(location.address), Path(f"{location.address}-wal"))
    return b"".join(path.read_bytes() for path in files if path.exists())


def marked_tools() -> tuple[Tool, ...]:
    @tool
    async def get_weather(city: str) -> str:
        return "MARK-result"

    @tool(requires_approval=True)
    async def send_report(summary: str) -> str:
        return "MARK-sent"

    return get_weather, send_report


@asynccontextmanager
async def open_keyed_store(
    location: StoreLocation, encryption: JournalEncryption | None
) -> AsyncIterator[SchemaStore]:
    if location.kind == "sqlite":
        store = SQLiteStore(location.address, encryption=encryption)
        try:
            yield store
        finally:
            await store.close()
        return
    async with open_postgres_pool(location.address) as pool:
        postgres = PostgresStore(pool, encryption=encryption)
        await postgres.create_schema()
        yield postgres


async def stored_rows(backend: DurableBackend, run_id: str) -> list[str]:
    rows = await backend.query(
        "SELECT entry FROM hawser_agents_entries "
        f"WHERE run_id = '{run_id}' ORDER BY seq"
    )
    return [str(entry) for (entry,) in rows]


async def set_row(backend: DurableBackend, run_id: str, seq: int, text: str) -> None:
    assert "'" not in text
    await backend.query(
        f"UPDATE hawser_agents_entries SET entry = '{text}' "
        f"WHERE run_id = '{run_id}' AND seq = {seq}"
    )


async def run_state(backend: DurableBackend, run_id: str) -> list[Row]:
    runs = await backend.query(
        f"SELECT next_seq, epoch FROM hawser_agents_runs WHERE run_id = '{run_id}'"
    )
    entries = await backend.query(
        f"SELECT count(*) FROM hawser_agents_entries WHERE run_id = '{run_id}'"
    )
    return [*runs, *entries]


async def create_sealed_run(location: StoreLocation, run_id: str) -> None:
    async with open_keyed_store(location, sealing(K1)) as store:
        await store.create(
            DEFAULT_TENANT, run_id, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
        )


async def suspend_on_approval(
    location: StoreLocation, run_id: str, executions: Path, provider_url: str
) -> None:
    async with open_keyed_store(location, sealing(K1)) as store:
        agent = build_agent(store, provider_url, recorded_tools(executions))
        suspended = await agent.run(USER_INPUT, run_id=run_id)
    assert [approval.call_id for approval in suspended.pending_approvals] == [
        APPROVAL_CALL_ID
    ]


async def loaded(store: SchemaStore, tenant: str, run_id: str) -> Journal:
    journal = await store.load(tenant, run_id)
    assert journal is not None
    return journal


@pytest.fixture
def executions(tmp_path: Path) -> Path:
    return tmp_path / "executions"


def test_sealed_store_holds_no_plaintext_content(
    durable: DurableBackend, run_id: str
) -> None:
    location = durable.location

    async def scenario(provider_url: str) -> tuple[RunResult, bytes]:
        async with open_keyed_store(location, sealing(K1)) as store:
            agent = Agent(
                "assistant",
                MODEL,
                "MARK-instructions",
                marked_tools(),
                store=store,
                providers=deterministic_providers(provider_url, asyncio.sleep),
            )
            await agent.run("MARK-input", run_id=run_id)
            denied = await agent.deny(run_id, APPROVAL_CALL_ID, "MARK-deny")
            while_open = sqlite_bytes(location)
        return denied, while_open + sqlite_bytes(location)

    with FakeProvider((), reply_to=MARKED_TASK) as fake:
        denied, file_bytes = asyncio.run(scenario(fake.url))
    rows = asyncio.run(stored_rows(durable, run_id))

    assert (denied.status, denied.output) == ("completed", "MARK-output")
    assert MARK.encode() not in file_bytes
    assert [row for row in rows if MARK in row] == []
    assert [row[: len(SEALED_START)] for row in rows] == [SEALED_START] * len(rows)
    assert len(rows) > len(ONE_TOOL_TASK_ENTRY_TYPES)


TAMPERINGS = ["swapped rows", "row of another run", "flipped payload char"]


async def tamper(backend: DurableBackend, how: str, run_id: str, other: str) -> None:
    rows = await stored_rows(backend, run_id)
    if how == "swapped rows":
        await set_row(backend, run_id, 1, rows[2])
        await set_row(backend, run_id, 2, rows[1])
    elif how == "row of another run":
        await set_row(backend, run_id, 0, (await stored_rows(backend, other))[0])
    else:
        await set_row(backend, run_id, 1, flipped(rows[1]))


@pytest.mark.parametrize("how", TAMPERINGS)
def test_moved_or_edited_row_fails_authentication(
    durable: DurableBackend, run_id: str, how: str
) -> None:
    location = durable.location
    other = f"{run_id}-other"

    async def scenario() -> JournalTampered:
        await create_sealed_run(location, run_id)
        await create_sealed_run(location, other)
        await tamper(durable, how, run_id, other)
        async with open_keyed_store(location, sealing(K1)) as store:
            with pytest.raises(JournalTampered) as raised:
                await store.load(DEFAULT_TENANT, run_id)
        return raised.value

    message = str(asyncio.run(scenario()))

    assert " failed authentication" in message
    assert [entry for entry in ENTRIES if entry in message] == []


@dataclass(frozen=True)
class RunRowEdit:
    parent: Parent | None
    closes: bool
    statements: tuple[str, ...]
    tampered_seq: int


RUN_ROW_EDITS: Mapping[str, RunRowEdit] = {
    "parent run id changed": RunRowEdit(
        PARENT, False, (f"{UPDATE_RUN} parent_run_id = 'other-run' {OF_RUN}",), 0
    ),
    "parent effect changed": RunRowEdit(
        PARENT, False, (f"{UPDATE_RUN} parent_effect = 5 {OF_RUN}",), 0
    ),
    "parent added to a root": RunRowEdit(
        None,
        False,
        (f"{UPDATE_RUN} parent_run_id = 'parent-run', parent_effect = 4 {OF_RUN}",),
        0,
    ),
    "parent removed": RunRowEdit(
        PARENT,
        False,
        (f"{UPDATE_RUN} parent_run_id = NULL, parent_effect = NULL {OF_RUN}",),
        0,
    ),
    "journal version changed": RunRowEdit(
        PARENT, False, (f"{UPDATE_RUN} journal_version = 3 {OF_RUN}",), 0
    ),
    "open run closed": RunRowEdit(
        PARENT, False, (f"{UPDATE_RUN} {{close_row}} {OF_RUN}",), 2
    ),
    "close entry deleted": RunRowEdit(
        PARENT,
        True,
        (
            f"DELETE FROM hawser_agents_entries {OF_RUN} AND seq = 2",
            f"{UPDATE_RUN} next_seq = 2 {OF_RUN}",
        ),
        1,
    ),
    "closed run reopened": RunRowEdit(
        PARENT, True, (f"{UPDATE_RUN} {REOPEN_ROW} {OF_RUN}",), 2
    ),
}


async def edit_run(backend: DurableBackend, run_id: str, statement: str) -> None:
    await backend.query(
        statement.format(run_id=run_id, close_row=CLOSE_ROW[backend.location.kind])
    )


@pytest.mark.parametrize("edit", RUN_ROW_EDITS)
def test_edited_run_row_is_tampered(
    durable: DurableBackend, run_id: str, edit: str
) -> None:
    location = durable.location
    row_edit = RUN_ROW_EDITS[edit]

    async def scenario() -> str:
        async with open_keyed_store(location, sealing(K1)) as store:
            await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=row_edit.closes,
                parent=row_edit.parent,
            )
        for statement in row_edit.statements:
            await edit_run(durable, run_id, statement)
        async with open_keyed_store(location, sealing(K1)) as store:
            with pytest.raises(JournalTampered) as raised:
                await store.load(DEFAULT_TENANT, run_id)
        return str(raised.value)

    assert asyncio.run(scenario()) == (
        f"run {run_id!r} entry {row_edit.tampered_seq} failed authentication"
    )


def test_entry_after_final_is_tampered(durable: DurableBackend, run_id: str) -> None:
    location = durable.location

    async def scenario() -> str:
        async with open_keyed_store(location, sealing(K1)) as store:
            epoch = await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=True,
                parent=None,
            )
        await edit_run(durable, run_id, f"{UPDATE_RUN} {REOPEN_ROW} {OF_RUN}")
        async with open_keyed_store(location, sealing(K1)) as store:
            await store.append(
                DEFAULT_TENANT,
                run_id,
                epoch,
                len(ENTRIES),
                (APPENDED_ENTRY,),
                closes=False,
            )
            with pytest.raises(JournalTampered) as raised:
                await store.load(DEFAULT_TENANT, run_id)
        return str(raised.value)

    assert asyncio.run(scenario()) == (
        f"run {run_id!r} entry {len(ENTRIES) - 1} failed authentication"
    )


SQLITE_BOUND_VALUE_EDITS = {
    "journal version as text": "journal_version = 'two'",
    "journal version as real": "journal_version = 2.5",
    "journal version as blob": "journal_version = x'02'",
    "parent effect as text": "parent_effect = 'four'",
    "parent effect as real": "parent_effect = 4.5",
    "parent effect as blob": "parent_effect = x'04'",
}


async def load_edited_sqlite_child_run(
    sqlite_path: Path, run_id: str, statement: str
) -> None:
    sqlite = DurableBackend(StoreLocation("sqlite", str(sqlite_path)))
    async with open_keyed_store(sqlite.location, sealing(K1)) as store:
        await store.create(
            DEFAULT_TENANT,
            run_id,
            ENTRIES,
            JOURNAL_VERSION,
            closes=False,
            parent=PARENT,
        )
    await edit_run(sqlite, run_id, statement)
    async with open_keyed_store(sqlite.location, sealing(K1)) as store:
        await store.load(DEFAULT_TENANT, run_id)


@pytest.mark.parametrize("edit", SQLITE_BOUND_VALUE_EDITS)
def test_sqlite_bound_value_of_another_type_is_tampered(
    sqlite_path: Path, run_id: str, edit: str
) -> None:
    statement = f"{UPDATE_RUN} {SQLITE_BOUND_VALUE_EDITS[edit]} {OF_RUN}"

    with pytest.raises(JournalTampered) as raised:
        asyncio.run(load_edited_sqlite_child_run(sqlite_path, run_id, statement))

    assert str(raised.value) == (
        f"run {run_id!r} entry 0 has a run row parent or journal version "
        "that cannot be authenticated"
    )


SQLITE_NON_TEXT_EDITS = {
    "parent run id as blob": (
        f"{UPDATE_RUN} parent_run_id = x'00' {OF_RUN}",
        "run {run_id!r} has a parent run id that is not text",
    ),
    "entry as blob": (
        f"UPDATE hawser_agents_entries SET entry = x'00' {OF_RUN} AND seq = 1",
        "journal of run {run_id!r} has an entry at seq 1 that is not text",
    ),
}


@pytest.mark.parametrize("edit", SQLITE_NON_TEXT_EDITS)
def test_sqlite_non_text_parent_run_id_or_entry_is_a_journal_error(
    sqlite_path: Path, run_id: str, edit: str
) -> None:
    statement, message = SQLITE_NON_TEXT_EDITS[edit]

    with pytest.raises(JournalError) as raised:
        asyncio.run(load_edited_sqlite_child_run(sqlite_path, run_id, statement))

    assert type(raised.value) is JournalError
    assert str(raised.value) == message.format(run_id=run_id)


def hae1_rows(run_id: str, entries: Sequence[str]) -> list[str]:
    cipher = AESGCM(run_key(K1, run_scope(DEFAULT_TENANT, run_id)))
    return [
        seal_entry(
            cipher,
            EntryAad(
                envelope="hae1",
                kid=key_id(K1),
                tenant=DEFAULT_TENANT,
                run_id=run_id,
                seq=seq,
                final=False,
                binding=None,
            ),
            bytes([seq]) * NONCE_BYTES,
            entry,
        )
        for seq, entry in enumerate(entries)
    ]


def test_hae1_run_resumes_with_hae2_appends(
    durable: DurableBackend, run_id: str
) -> None:
    location = durable.location

    async def scenario() -> tuple[Journal, Journal]:
        await create_sealed_run(location, run_id)
        for seq, text in enumerate(hae1_rows(run_id, ENTRIES)):
            await set_row(durable, run_id, seq, text)
        async with open_keyed_store(location, sealing(K1)) as store:
            resumed = await loaded(store, DEFAULT_TENANT, run_id)
            epoch = await store.claim(
                DEFAULT_TENANT, run_id, resumed.epoch, len(resumed.entries)
            )
            await store.append(
                DEFAULT_TENANT, run_id, epoch, 3, (APPENDED_ENTRY,), closes=False
            )
            await store.append(
                DEFAULT_TENANT, run_id, epoch, 4, (CLOSING_ENTRY,), closes=True
            )
            return resumed, await loaded(store, DEFAULT_TENANT, run_id)

    resumed, closed = asyncio.run(scenario())
    rows = asyncio.run(stored_rows(durable, run_id))

    assert resumed.entries == ENTRIES
    assert (closed.entries, closed.closed) == (
        (*ENTRIES, APPENDED_ENTRY, CLOSING_ENTRY),
        True,
    )
    assert [row[: len(SEALED_START)] for row in rows] == ["hae1:"] * 3 + ["hae2:"] * 2


def past_seal_cap(run_id: str) -> str:
    return (
        f"run {run_id!r} entry {SEAL_CAP} is past the seal cap of {SEAL_CAP} "
        "entries per run key; start a new run"
    )


def test_append_at_seal_cap_writes_nothing(
    durable: DurableBackend, run_id: str
) -> None:
    location = durable.location

    async def append_at(seq: int, epoch: int) -> None:
        await edit_run(durable, run_id, f"{UPDATE_RUN} next_seq = {seq} {OF_RUN}")
        async with open_keyed_store(location, sealing(K1)) as store:
            await store.append(
                DEFAULT_TENANT, run_id, epoch, seq, (APPENDED_ENTRY,), closes=False
            )

    async def scenario() -> tuple[str, int, list[Row], list[Row]]:
        async with open_keyed_store(location, sealing(K1)) as store:
            epoch = await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
        with pytest.raises(JournalSealCap) as raised:
            await append_at(SEAL_CAP, epoch)
        at_cap = await run_state(durable, run_id)
        await append_at(SEAL_CAP - 1, epoch)
        return str(raised.value), epoch, at_cap, await run_state(durable, run_id)

    message, epoch, at_cap, below_cap = asyncio.run(scenario())

    assert message == past_seal_cap(run_id)
    assert at_cap == [(SEAL_CAP, epoch), (len(ENTRIES),)]
    assert below_cap == [(SEAL_CAP, epoch), (len(ENTRIES) + 1,)]


class CountedAppends(PassThroughStore):
    def __init__(self, store: Store) -> None:
        super().__init__(store)
        self.appends = 0

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        self.appends += 1
        await self._store.append(tenant, run_id, epoch, seq, entries, closes)


def test_seal_cap_is_not_retried(durable: DurableBackend, run_id: str) -> None:
    location = durable.location
    sleeps: list[float] = []

    async def recorded_sleep(delay_s: float) -> None:
        sleeps.append(delay_s)

    async def scenario() -> tuple[str, int]:
        async with open_keyed_store(location, sealing(K1)) as store:
            epoch = await store.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES,
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            counted = CountedAppends(store)
            calls = StoreCalls(counted, recorded_sleep, DEFAULT_TENANT)
            with pytest.raises(JournalSealCap) as raised:
                await calls.append(
                    run_id, epoch, SEAL_CAP, (APPENDED_ENTRY,), closes=False
                )
        return str(raised.value), counted.appends

    assert asyncio.run(scenario()) == (past_seal_cap(run_id), 1)
    assert sleeps == []


OPERATIONS: Mapping[str, Operation] = {
    "resume": lambda agent, run_id: agent.resume(run_id),
    "approve": lambda agent, run_id: agent.approve(run_id, APPROVAL_CALL_ID),
    "deny": lambda agent, run_id: agent.deny(run_id, APPROVAL_CALL_ID, DENIAL_REASON),
    "get": lambda agent, run_id: agent.get(run_id),
}


@pytest.mark.parametrize("operation", OPERATIONS)
def test_wrong_ring_raises_before_any_write(
    durable: DurableBackend, run_id: str, executions: Path, operation: str
) -> None:
    location = durable.location

    async def scenario(provider_url: str) -> tuple[list[Row], list[Row], str]:
        await suspend_on_approval(location, run_id, executions, provider_url)
        before = await run_state(durable, run_id)
        async with open_keyed_store(location, sealing(K2)) as store:
            agent = build_agent(store, provider_url, recorded_tools(executions))
            with pytest.raises(JournalKeyMissing) as raised:
                await OPERATIONS[operation](agent, run_id)
        return before, await run_state(durable, run_id), str(raised.value)

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        before, after, message = asyncio.run(scenario(fake.url))
        model_calls = len(fake.requests)

    assert message == key_not_configured(run_id, K1)
    assert after == before
    assert (model_calls, executed_keys(executions)) == (1, [])


def test_store_without_key_refuses_sealed_rows(
    durable: DurableBackend, run_id: str, executions: Path
) -> None:
    location = durable.location

    async def scenario(provider_url: str) -> list[str]:
        await suspend_on_approval(location, run_id, executions, provider_url)
        async with open_keyed_store(location, None) as store:
            with pytest.raises(JournalKeyMissing) as loading:
                await store.load(DEFAULT_TENANT, run_id)
            agent = build_agent(store, provider_url, recorded_tools(executions))
            with pytest.raises(JournalKeyMissing) as resuming:
                await agent.resume(run_id)
        return [str(loading.value), str(resuming.value)]

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        messages = asyncio.run(scenario(fake.url))

    assert (
        messages
        == [f"run {run_id!r} entry 0 is encrypted and the store has no journal key"] * 2
    )


def test_rotated_ring_reads_rows_of_earlier_key(
    sqlite_path: Path, run_id: str, executions: Path
) -> None:
    location = StoreLocation("sqlite", str(sqlite_path))
    backend = DurableBackend(location)

    async def scenario(provider_url: str) -> tuple[list[str], RunResult, str]:
        await suspend_on_approval(location, run_id, executions, provider_url)
        suspended_rows = await stored_rows(backend, run_id)
        async with open_keyed_store(location, sealing(K2, K1)) as store:
            agent = build_agent(store, provider_url, recorded_tools(executions))
            approved = await agent.approve(run_id, APPROVAL_CALL_ID)
        async with open_keyed_store(location, sealing(K2)) as store:
            with pytest.raises(JournalKeyMissing) as raised:
                await store.load(DEFAULT_TENANT, run_id)
        return suspended_rows, approved, str(raised.value)

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        suspended_rows, approved, message = asyncio.run(scenario(fake.url))
    rows = asyncio.run(stored_rows(backend, run_id))
    rotated = len(rows) - len(suspended_rows)

    assert (approved.status, approved.output) == ("completed", APPROVED_OUTPUT)
    assert rows[: len(suspended_rows)] == suspended_rows
    assert rotated > 0
    assert [row[: len(sealed_by(K1))] for row in rows] == [sealed_by(K1)] * len(
        suspended_rows
    ) + [sealed_by(K2)] * rotated
    assert message == key_not_configured(run_id, K1)


async def approve_after_get(agent: Agent, run_id: str) -> list[RunResult]:
    started = await agent.run(USER_INPUT, run_id=run_id)
    read = await agent.get(run_id)
    return [started, read, await agent.approve(run_id, APPROVAL_CALL_ID)]


async def deny_after_run(agent: Agent, run_id: str) -> list[RunResult]:
    started = await agent.run(USER_INPUT, run_id=run_id)
    return [started, await agent.deny(run_id, APPROVAL_CALL_ID, DENIAL_REASON)]


async def resume_completed(agent: Agent, run_id: str) -> list[RunResult]:
    completed = await agent.run(USER_INPUT, run_id=run_id)
    return [completed, await agent.resume(run_id)]


SCENARIOS: Mapping[str, tuple[ReplyScript, Scenario]] = {
    "run, get, approve": (APPROVAL_TASK, approve_after_get),
    "run, deny": (APPROVAL_TASK, deny_after_run),
    "resume completed": (ONE_TOOL_TASK, resume_completed),
}


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_run_operations_with_key_match_operations_without(
    durable: DurableBackend, run_id: str, tmp_path: Path, scenario: str
) -> None:
    location = durable.location
    task, operations = SCENARIOS[scenario]
    sealed_run = f"{run_id}-sealed"

    async def outcome(
        provider_url: str, encryption: JournalEncryption | None, run: str
    ) -> tuple[list[tuple[str, str | None]], list[str]]:
        async with open_keyed_store(location, encryption) as store:
            agent = build_agent(store, provider_url, recorded_tools(tmp_path / run))
            results = await operations(agent, run)
            journal = await loaded(store, DEFAULT_TENANT, run)
        return [(result.status, result.output) for result in results], entry_types(
            journal
        )

    async def both(provider_url: str) -> tuple[object, object, list[str]]:
        plain = await outcome(provider_url, None, f"{run_id}-plain")
        sealed = await outcome(provider_url, sealing(K1), sealed_run)
        return plain, sealed, await stored_rows(durable, sealed_run)

    with FakeProvider((), reply_to=task) as fake:
        plain, sealed, sealed_rows = asyncio.run(both(fake.url))

    assert sealed == plain
    assert sealed_rows
    assert [row[: len(SEALED_START)] for row in sealed_rows] == [SEALED_START] * len(
        sealed_rows
    )


CATALOG_RUNS = ("catalog-a", "catalog-b", "catalog-c")


def test_catalog_operations_with_key(durable: DurableBackend, tmp_path: Path) -> None:
    location = durable.location

    async def catalog_results(
        provider_url: str, encryption: JournalEncryption | None, tenant: str
    ) -> tuple[object, ...]:
        async with open_keyed_store(location, encryption) as store:
            agent = build_agent(store, provider_url, recorded_tools(tmp_path / tenant))
            for run in CATALOG_RUNS:
                await agent.run(USER_INPUT, run_id=run, tenant=tenant)
            for run in CATALOG_RUNS[:2]:
                await agent.approve(run, APPROVAL_CALL_ID, tenant=tenant)
            listed = await agent.list_runs(tenant=tenant)
            await agent.delete_tree(CATALOG_RUNS[0], tenant=tenant)
            purged = await agent.purge_runs(
                datetime.now(UTC) + timedelta(minutes=1), tenant=tenant
            )
            remaining = await agent.list_runs(tenant=tenant)
            report = await store.migrate(dry_run=True)
        return (
            [(run.run_id, run.closed, run.parent_run_id) for run in listed.runs],
            listed.next_after,
            purged,
            [(run.run_id, run.closed) for run in remaining.runs],
            report,
        )

    async def both(provider_url: str) -> tuple[tuple[object, ...], tuple[object, ...]]:
        return (
            await catalog_results(provider_url, None, "plain"),
            await catalog_results(provider_url, sealing(K1), "sealed"),
        )

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        plain, sealed = asyncio.run(both(fake.url))

    assert sealed == plain
    assert plain[2:4] == (1, [(CATALOG_RUNS[2], False)])


def test_append_conflict_retry_compares_plaintext(
    durable: DurableBackend, run_id: str, executions: Path
) -> None:
    location = durable.location

    async def scenario(provider_url: str) -> tuple[RunResult, Journal]:
        async with open_keyed_store(location, sealing(K1)) as store:
            agent = build_agent(
                LostAcknowledgementStore(store, rival_claims=False),
                provider_url,
                recorded_tools(executions),
                sleep=instant,
            )
            result = await agent.run(USER_INPUT, run_id=run_id)
            return result, await loaded(store, DEFAULT_TENANT, run_id)

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        result, journal = asyncio.run(scenario(fake.url))

    assert result.status == "completed"
    assert entry_types(journal) == ONE_TOOL_TASK_ENTRY_TYPES
    assert executed_keys(executions) == [f"{DEFAULT_TENANT}/{run_id}/3"]


def test_racing_appends_keep_one_sealed_row(
    durable: DurableBackend, run_id: str
) -> None:
    location = durable.location

    async def scenario() -> tuple[list[BaseException | None], Journal, list[str]]:
        async with (
            open_keyed_store(location, sealing(K1)) as first,
            open_keyed_store(location, sealing(K1)) as second,
        ):
            epoch = await first.create(
                DEFAULT_TENANT,
                run_id,
                ENTRIES[:1],
                JOURNAL_VERSION,
                closes=False,
                parent=None,
            )
            outcomes = await asyncio.gather(
                *(
                    store.append(
                        DEFAULT_TENANT, run_id, epoch, 1, (entry,), closes=False
                    )
                    for store, entry in zip((first, second), RIVAL_ENTRIES, strict=True)
                ),
                return_exceptions=True,
            )
            journal = await loaded(first, DEFAULT_TENANT, run_id)
        return outcomes, journal, await stored_rows(durable, run_id)

    outcomes, journal, rows = asyncio.run(scenario())
    conflicts = [outcome for outcome in outcomes if isinstance(outcome, RunConflict)]
    winners = [
        entry
        for entry, outcome in zip(RIVAL_ENTRIES, outcomes, strict=True)
        if outcome is None
    ]

    assert (len(conflicts), len(winners)) == (1, 1)
    assert journal.entries == (ENTRIES[0], *winners)
    assert [row[: len(SEALED_START)] for row in rows] == [SEALED_START] * 2


def test_v2_store_with_key(tmp_path: Path) -> None:
    path = tmp_path / "v2.db"
    shutil.copyfile(V2_SQLITE_STORE, path)
    location = StoreLocation("sqlite", str(path))
    backend = DurableBackend(location)

    async def scenario() -> tuple[Journal, str, Journal, Journal, Journal]:
        async with open_keyed_store(location, None) as store:
            plain = await loaded(store, FIXTURE_TENANT, "tree-completed")
        async with open_keyed_store(location, sealing(K1)) as store:
            with pytest.raises(JournalTampered) as refused:
                await store.load(FIXTURE_TENANT, "tree-completed")
        allowing = sealing(K1, allow_plaintext_rows=True)
        async with open_keyed_store(location, allowing) as store:
            allowed = await loaded(store, FIXTURE_TENANT, "tree-completed")
            suspended = await loaded(store, FIXTURE_TENANT, "tree-suspended")
            await store.append(
                FIXTURE_TENANT,
                "tree-suspended",
                suspended.epoch,
                len(suspended.entries),
                (APPENDED_ENTRY,),
                closes=False,
            )
            appended = await loaded(store, FIXTURE_TENANT, "tree-suspended")
        return plain, str(refused.value), allowed, suspended, appended

    plain, refused, allowed, suspended, appended = asyncio.run(scenario())
    rows = asyncio.run(stored_rows(backend, "tree-suspended"))

    assert refused == (
        "run 'tree-completed' entry 0 is plaintext and the store requires "
        "encrypted entries (allow_plaintext_rows)"
    )
    assert allowed == plain
    assert len(suspended.entries) == 5
    assert appended.entries == (*suspended.entries, APPENDED_ENTRY)
    assert [row[:1] for row in rows[:5]] == ["{"] * 5
    assert rows[5].startswith(sealed_by(K1))


def test_window_rejects_plaintext_after_sealed_row(
    sqlite_path: Path, run_id: str
) -> None:
    location = StoreLocation("sqlite", str(sqlite_path))

    async def scenario() -> str:
        await create_sealed_run(location, run_id)
        await set_row(DurableBackend(location), run_id, 1, ENTRIES[1])
        allowing = sealing(K1, allow_plaintext_rows=True)
        async with open_keyed_store(location, allowing) as store:
            with pytest.raises(JournalTampered) as raised:
                await store.load(DEFAULT_TENANT, run_id)
        return str(raised.value)

    assert asyncio.run(scenario()) == (
        f"run {run_id!r} entry 1 is plaintext after an encrypted entry"
    )


def test_tampered_load_traceback_holds_no_key_material(
    sqlite_path: Path, run_id: str
) -> None:
    location = StoreLocation("sqlite", str(sqlite_path))
    backend = DurableBackend(location)

    async def scenario() -> JournalTampered:
        await create_sealed_run(location, run_id)
        await set_row(
            backend, run_id, 1, flipped((await stored_rows(backend, run_id))[1])
        )
        async with open_keyed_store(location, sealing(K1)) as store:
            with pytest.raises(JournalTampered) as raised:
                await store.load(DEFAULT_TENANT, run_id)
        return raised.value

    tampered = asyncio.run(scenario())
    shown = "".join(
        line
        for error in (tampered, tampered.__context__, tampered.__cause__)
        if error is not None
        for line in traceback.TracebackException.from_exception(
            error, capture_locals=True
        ).format()
    )
    secrets = (K1, run_key(K1, run_scope(DEFAULT_TENANT, run_id)))

    assert "in load" in shown
    assert "in open_entry" in shown
    assert [
        shape
        for secret in secrets
        for shape in (secret.hex(), repr(secret))
        if shape in shown
    ] == []


def test_key_adds_no_statement(
    durable: DurableBackend, run_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    location = durable.location
    sqlite_statements = trace_sqlite_statements(monkeypatch)

    async def create_load_append(store: SchemaStore, run: str) -> None:
        epoch = await store.create(
            DEFAULT_TENANT, run, ENTRIES[:1], JOURNAL_VERSION, closes=False, parent=None
        )
        await store.load(DEFAULT_TENANT, run)
        await store.append(DEFAULT_TENANT, run, epoch, 1, ENTRIES[1:], closes=True)

    async def traced(encryption: JournalEncryption | None, run: str) -> list[str]:
        if location.kind == "sqlite":
            sqlite_statements.clear()
            async with open_keyed_store(location, encryption) as store:
                await create_load_append(store, run)
            return normalized(sqlite_statements)
        async with open_postgres_pool(location.address) as pool:
            recording = RecordingPool(pool)
            await create_load_append(
                PostgresStore(recording, encryption=encryption), run
            )
            return recording.calls

    async def scenario() -> tuple[list[str], list[str]]:
        async with open_keyed_store(location, None) as store:
            await store.create_schema()
        return (
            await traced(None, f"{run_id}-plain"),
            await traced(sealing(K1), f"{run_id}-sealed"),
        )

    plain, sealed = asyncio.run(scenario())

    assert plain
    assert sealed == plain


def test_store_with_encryption_needs_cryptography(tmp_path: Path) -> None:
    plain_path, sealed_path = tmp_path / "plain.db", tmp_path / "sealed.db"

    ran = subprocess.run(
        [sys.executable, "-c", WITHOUT_CRYPTOGRAPHY, str(plain_path), str(sealed_path)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert (ran.returncode, ran.stdout.splitlines(), ran.stderr) == (
        0,
        ["('{\"a\":1}',)", NEEDS_CRYPTOGRAPHY, NEEDS_CRYPTOGRAPHY],
        "",
    )
    assert not sealed_path.exists()
