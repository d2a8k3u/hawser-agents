import asyncio
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

import pytest
from fake_provider import PROVIDER_FIXTURES, FakeProvider, Reply

from conformance.driver import (
    CONFORMANCE_DIR,
    CoreError,
    Scenario,
    drift_golden_path,
    drive_resumed,
    drive_tree,
    drive_tree_from,
    golden_path,
    governance_golden_path,
    providers_golden_path,
)
from hawser_agents import (
    Agent,
    InMemoryStore,
    JournalError,
    ProviderConfig,
    Providers,
    tool,
)
from hawser_agents.stores import Journal

TAMPER_TABLE = CONFORMANCE_DIR / "drift" / "tamper.json"
DRIFT_SUITE = "drift"
COMPOSITION_SUITE = "composition"
JOURNAL_VERSION_1 = 1
API_KEY = "sk-test-drift"
ACTOR = "ops-12"
APPROVAL_CALL_ID = "call_add"
ADD_RESULT = "added"
TEXT_REPLY_FILE = "anthropic-text.json"
TRIM_LAST_RECORDED_SEQ = 9
SUSPENDED = "suspended"


def reply_text(fixture: str) -> str:
    body = json.loads((PROVIDER_FIXTURES / fixture).read_text(encoding="utf-8"))
    texts: list[str] = [
        block["text"] for block in body["content"] if block["type"] == "text"
    ]
    return "".join(texts)


TEXT_REPLY = reply_text(TEXT_REPLY_FILE)


@tool
def echo(text: str) -> str:
    return text


@tool(requires_approval=True)
def add(a: int, b: int) -> str:
    return ADD_RESULT


@dataclass(frozen=True)
class StoredRun:
    store: InMemoryStore
    run_id: str
    tenant: str
    journal: Journal


def drift_golden(name: str) -> list[str]:
    return drift_golden_path(name).read_text(encoding="utf-8").splitlines()


async def stored(entries: Sequence[str], *, closed: bool) -> StoredRun:
    run_started = json.loads(entries[0])
    run_id: str = run_started["run_id"]
    tenant: str = run_started["tenant"]
    store = InMemoryStore()
    await store.create(
        tenant, run_id, tuple(entries), JOURNAL_VERSION_1, closes=closed, parent=None
    )
    journal = await store.load(tenant, run_id)
    assert journal is not None
    return StoredRun(store, run_id, tenant, journal)


async def journal_now(run: StoredRun) -> Journal | None:
    return await run.store.load(run.tenant, run.run_id)


def drifted_agent(store: InMemoryStore, provider_url: str | None = None) -> Agent:
    providers = (
        None
        if provider_url is None
        else Providers(anthropic=ProviderConfig(base_url=provider_url, api_key=API_KEY))
    )
    return Agent(
        "assistant",
        "claude-haiku-4-5",
        "Answer briefly.",
        tools=[echo, add],
        store=store,
        providers=providers,
    )


def text_reply_provider() -> FakeProvider:
    return FakeProvider([Reply(body_file=TEXT_REPLY_FILE)])


def test_finished_drift_run_reads_like_its_scenario() -> None:
    async def scenario() -> None:
        run = await stored(drift_golden("trim"), closed=True)
        agent = drifted_agent(run.store)

        read = await agent.get(run.run_id, tenant=run.tenant)
        tree = await agent.tree_run_ids(run.run_id, tenant=run.tenant)

        assert (read.status, read.output) == ("completed", "Done.")
        assert tree == (run.run_id,)
        assert await journal_now(run) == run.journal

    asyncio.run(scenario())


def test_unfinished_drift_run_resumes_from_the_recorded_trim() -> None:
    prefix = drift_golden("trim")[: TRIM_LAST_RECORDED_SEQ + 1]

    async def scenario(provider_url: str) -> None:
        run = await stored(prefix, closed=False)
        agent = drifted_agent(run.store, provider_url)

        resumed = await agent.resume(run.run_id, tenant=run.tenant)
        read = await agent.get(run.run_id, tenant=run.tenant)

        assert (resumed.status, resumed.output) == ("completed", TEXT_REPLY)
        assert (read.status, read.output) == ("completed", TEXT_REPLY)
        after = await journal_now(run)
        assert after is not None
        assert list(after.entries[: len(prefix)]) == prefix

    with text_reply_provider() as fake:
        asyncio.run(scenario(fake.url))


def through_first_approval_request(golden: list[str]) -> list[str]:
    for index, entry in enumerate(golden):
        if json.loads(entry)["type"] == "approval_requested":
            return golden[: index + 1]
    raise AssertionError("the approval golden requests no approval")


EntryPoint = Callable[[Agent, StoredRun], Awaitable[object]]


async def resume_suspended(agent: Agent, run: StoredRun) -> object:
    return (await agent.resume(run.run_id, tenant=run.tenant)).status


async def get_suspended(agent: Agent, run: StoredRun) -> object:
    return (await agent.get(run.run_id, tenant=run.tenant)).status


async def approve_call(agent: Agent, run: StoredRun) -> object:
    result = await agent.approve(
        run.run_id, APPROVAL_CALL_ID, tenant=run.tenant, actor=ACTOR
    )
    return (result.status, result.output)


async def deny_call(agent: Agent, run: StoredRun) -> object:
    result = await agent.deny(
        run.run_id, APPROVAL_CALL_ID, tenant=run.tenant, actor=ACTOR
    )
    return (result.status, result.output)


async def close(agent: Agent, run: StoredRun) -> object:
    result = await agent.close_run(run.run_id, tenant=run.tenant, actor=ACTOR)
    return (result.status, result.reason)


async def tree_of(agent: Agent, run: StoredRun) -> object:
    return await agent.tree_run_ids(run.run_id, tenant=run.tenant)


APPROVAL_RUN_ID = json.loads(drift_golden("approval")[0])["run_id"]


@pytest.mark.parametrize(
    ("entry_point", "expected"),
    [
        (resume_suspended, SUSPENDED),
        (get_suspended, SUSPENDED),
        (approve_call, ("completed", TEXT_REPLY)),
        (deny_call, ("completed", TEXT_REPLY)),
        (close, ("stopped", "closed")),
        (tree_of, (APPROVAL_RUN_ID,)),
    ],
)
def test_entry_points_on_a_drifted_suspended_run(
    entry_point: EntryPoint, expected: object
) -> None:
    prefix = through_first_approval_request(drift_golden("approval"))

    async def scenario(provider_url: str) -> None:
        run = await stored(prefix, closed=False)

        observed = await entry_point(drifted_agent(run.store, provider_url), run)

        assert observed == expected
        after = await journal_now(run)
        assert after is not None
        assert list(after.entries[: len(prefix)]) == prefix

    with text_reply_provider() as fake:
        asyncio.run(scenario(fake.url))


@dataclass(frozen=True)
class TamperRow:
    index: int
    golden: str
    replace: dict[int, str]
    kind: str
    seq: int

    @property
    def at(self) -> str:
        return f"{TAMPER_TABLE.name} row {self.index} {self.golden}"


def tamper_rows() -> list[TamperRow]:
    table = json.loads(TAMPER_TABLE.read_text(encoding="utf-8"))
    return [
        TamperRow(
            index=index,
            golden=row["golden"],
            replace={int(seq): entry for seq, entry in row["replace"].items()},
            kind=row["error"][0],
            seq=row["error"][1],
        )
        for index, row in enumerate(table)
    ]


TAMPER_ROWS = tamper_rows()
DRIFT_TAMPER_ROWS = [
    row for row in TAMPER_ROWS if row.golden.startswith(f"{DRIFT_SUITE}/")
]
SingleRunSuite = tuple[Callable[[str], Scenario], Callable[[str], Path]]
SINGLE_RUN_SUITES: dict[str, SingleRunSuite] = {
    "core": (Scenario.load, golden_path),
    "providers": (Scenario.load_providers, providers_golden_path),
    "governance": (Scenario.load_governance, governance_golden_path),
    DRIFT_SUITE: (Scenario.load_drift, drift_golden_path),
}


def row_id(row: TamperRow) -> str:
    return f"{row.index}-{row.golden}"


def tampered(entries: list[str], row: TamperRow) -> list[str]:
    journal = list(entries)
    for seq, entry in row.replace.items():
        assert seq < len(journal), f"{row.at}: the golden has no entry at seq {seq}"
        journal[seq] = entry
    return journal


async def resume_tampered(row: TamperRow) -> None:
    suite, _, scenario_ref = row.golden.partition("/")
    if suite == COMPOSITION_SUITE:
        name, _, run = scenario_ref.partition("/")
        scenario = Scenario.load_composition(name)
        recorded = await drive_tree(scenario)
        assert run in recorded.runs, f"{row.at}: the recorded tree has no run {run}"
        runs = {**recorded.runs, run: tampered(recorded.runs[run], row)}
        await drive_tree_from(
            scenario, replace(recorded, runs=runs), len(recorded.appended)
        )
        return
    load, path = SINGLE_RUN_SUITES[suite]
    golden = path(scenario_ref).read_text(encoding="utf-8").splitlines()
    await drive_resumed(load(scenario_ref), tampered(golden, row))


@pytest.mark.parametrize("row", TAMPER_ROWS, ids=row_id)
def test_every_tamper_row_fails_with_its_kind_and_seq(row: TamperRow) -> None:
    with pytest.raises(CoreError) as rejected:
        asyncio.run(resume_tampered(row))

    assert (rejected.value.kind, rejected.value.seq) == (row.kind, row.seq), row.at


@pytest.mark.parametrize("row", DRIFT_TAMPER_ROWS, ids=row_id)
def test_drift_tamper_rows_leave_the_store_unchanged(row: TamperRow) -> None:
    name = row.golden.removeprefix(f"{DRIFT_SUITE}/")

    async def scenario() -> None:
        run = await stored(tampered(drift_golden(name), row), closed=False)

        with pytest.raises(JournalError, match=rf"^journal\[{row.seq}\]"):
            await drifted_agent(run.store).resume(run.run_id, tenant=run.tenant)
        assert await journal_now(run) == run.journal, row.at

    asyncio.run(scenario())
