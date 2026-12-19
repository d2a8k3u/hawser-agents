import asyncio
import json
import uuid
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest
from crash_child import (
    Child,
    StoreLocation,
    await_parked,
    executed_keys,
    kill,
    open_store,
    spawned_children,
)
from e2e_composition_child import (
    CANARY,
    DESK_INPUT,
    FANOUT_INPUT,
    MEMORY_QUERY,
    REPORT_CALL_ID,
    SECRET_NAME,
    TENANT,
    ChildCommand,
    System,
    desk_script,
    load_system,
)
from fake_provider import FakeProvider
from memory_port import ExactMemoryPort
from opentelemetry.trace import Tracer
from test_e2e import stored_rows
from test_tree_tenancy import canary_hits, memory_texts
from tracing_harness import recording_tracer, span_text
from tree_crash_child import postgres_memory

from hawser_agents import InMemoryStore, MemoryHit, RunNotFound, RunResult
from hawser_agents.stores import Store

Spawn = Callable[[ChildCommand], Child]
Journals = dict[str, tuple[str, ...]]

CHILD_SCRIPT = Path(__file__).with_name("e2e_composition_child.py")
OTHER_TENANT = "b"
PLACEHOLDER = f"[REDACTED:{SECRET_NAME}]"
DESK_OUTPUT = f"Filed: Report sent: sunny report filed with key {PLACEHOLDER}"
FANOUT_OUTPUT = json.dumps(
    [f"18 celsius in {city}" for city in FANOUT_INPUT.values()], separators=(",", ":")
)


@dataclass(frozen=True)
class Finished:
    desk: RunResult
    fanout: RunResult
    journals: Journals


def in_any_completion_order(entries: Sequence[str]) -> tuple[str, ...]:
    unsequenced = (
        {key: value for key, value in json.loads(entry).items() if key != "seq"}
        for entry in entries
    )
    return tuple(sorted(json.dumps(entry, sort_keys=True) for entry in unsequenced))


async def tree_journals(
    system: System, store: Store, root_id: str, fanout_id: str
) -> Journals:
    run_ids = [
        *await system.desk.tree_run_ids(root_id, tenant=TENANT),
        *await system.fanout.tree_run_ids(fanout_id, tenant=TENANT),
    ]
    journals: Journals = {}
    for run_id in run_ids:
        journal = await store.load(TENANT, run_id)
        assert journal is not None
        parallel_steps_finish_in_any_order = run_id == fanout_id
        journals[run_id] = (
            in_any_completion_order(journal.entries)
            if parallel_steps_finish_in_any_order
            else journal.entries
        )
    return journals


async def approve_then_fan_out(
    system: System, store: Store, root_id: str, fanout_id: str
) -> Finished:
    desk = await system.desk.approve(root_id, REPORT_CALL_ID, tenant=TENANT)
    fanout = await system.fanout.run(FANOUT_INPUT, run_id=fanout_id, tenant=TENANT)
    return Finished(
        desk, fanout, await tree_journals(system, store, root_id, fanout_id)
    )


def uninterrupted(root_id: str, fanout_id: str, executions: Path) -> Finished:
    store = InMemoryStore()

    async def scenario(provider_url: str) -> Finished:
        system = load_system(store, provider_url, executions, ExactMemoryPort())
        await system.desk.run(DESK_INPUT, run_id=root_id, tenant=TENANT)
        return await approve_then_fan_out(system, store, root_id, fanout_id)

    with FakeProvider((), reply_to=desk_script) as fake:
        return asyncio.run(scenario(fake.url))


@dataclass(frozen=True)
class Recovered:
    finished: Finished
    foreign_lookups: list[RunNotFound]
    foreign_hits: list[MemoryHit]


async def recover_in_new_process(
    dsn: str,
    provider_url: str,
    executions: Path,
    run_ids: tuple[str, str, str],
    tracer: Tracer,
) -> Recovered:
    root_id, child_id, fanout_id = run_ids
    async with (
        open_store(StoreLocation("postgres", dsn)) as store,
        postgres_memory(dsn) as port,
    ):
        system = load_system(store, provider_url, executions, port, tracer)
        foreign_lookups: list[RunNotFound] = []
        for run_id in (root_id, child_id):
            with pytest.raises(RunNotFound) as foreign_get:
                await system.desk.get(run_id, tenant=OTHER_TENANT)
            with pytest.raises(RunNotFound) as foreign_approval:
                await system.desk.approve(run_id, REPORT_CALL_ID, tenant=OTHER_TENANT)
            foreign_lookups += [foreign_get.value, foreign_approval.value]
        finished = await approve_then_fan_out(system, store, root_id, fanout_id)
        foreign_hits = await system.memory.search(MEMORY_QUERY, tenant=OTHER_TENANT)
    return Recovered(finished, foreign_lookups, foreign_hits)


@pytest.fixture
def spawn() -> Iterator[Spawn]:
    with spawned_children(CHILD_SCRIPT) as spawn_child:
        yield spawn_child


def test_e2e_success_6(vector_database_dsn: str, tmp_path: Path, spawn: Spawn) -> None:
    root_id, fanout_id = uuid.uuid4().hex, uuid.uuid4().hex
    reference_executions = tmp_path / "reference-executions"
    reference = uninterrupted(root_id, fanout_id, reference_executions)
    [child] = reference.desk.children
    executions = tmp_path / "executions"
    spans_path = tmp_path / "spans.jsonl"
    tracer, exporter = recording_tracer()

    with FakeProvider((), reply_to=desk_script) as fake:
        killed = spawn(
            ChildCommand(
                dsn=vector_database_dsn,
                provider_url=fake.url,
                executions=str(executions),
                run_id=root_id,
                spans_path=str(spans_path),
            )
        )
        await_parked(killed)
        kill(killed)
        executed_before_approval = executed_keys(executions)
        recovered = asyncio.run(
            recover_in_new_process(
                vector_database_dsn,
                fake.url,
                executions,
                (root_id, child.run_id, fanout_id),
                tracer,
            )
        )

    finished = recovered.finished
    executed = executed_keys(executions)
    sinks = {
        "store": asyncio.run(stored_rows(vector_database_dsn)),
        "memory": asyncio.run(memory_texts(vector_database_dsn)),
        "spans": [
            *spans_path.read_text(encoding="utf-8").splitlines(),
            *(span_text(span) for span in exporter.get_finished_spans()),
        ],
    }
    assert executed_before_approval == []
    assert (finished.desk.status, finished.fanout.status) == ("completed", "completed")
    assert (finished.desk.output, finished.fanout.output) == (
        DESK_OUTPUT,
        FANOUT_OUTPUT,
    )
    assert finished.journals == reference.journals
    assert sorted(executed) == sorted(set(executed))
    assert sorted(executed) == sorted(executed_keys(reference_executions))
    assert [type(error) for error in recovered.foreign_lookups] == [RunNotFound] * 4
    assert recovered.foreign_hits == []
    assert all(sinks.values())
    assert canary_hits(CANARY, sinks) == dict.fromkeys(sinks, 0)
    assert [
        any(PLACEHOLDER in row for row in sinks[sink]) for sink in ("store", "memory")
    ] == [True, True]
