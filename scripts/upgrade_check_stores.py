import argparse
import asyncio
import os
import sys
from collections.abc import Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from pathlib import Path

import store_fixtures as v1
from crash_child import StoreLocation, open_schema_store
from fake_provider import FakeProvider, RecordedRequest, Reply, ReplyScript

from hawser_agents import Agent, ProviderConfig, Providers, RunResult, RunSummary, tool
from hawser_agents.stores import Store

COMPLETED = "completed"
COMPLETED_TREE_OUTPUT = "The child says it is 18 celsius in Oslo."
DRIFT_TENANT = "acme"
DRIFT_AGENT = "assistant"
DRIFT_MODEL = "claude-haiku-4-5"
DRIFT_INSTRUCTIONS = "Answer briefly."
DRIFT_API_KEY = "sk-test-upgrade-check-drift"
DRIFT_TEXT_REPLY_FILE = "anthropic-text.json"
FINISHED_DRIFT_RUN = "trim"
FINISHED_DRIFT_OUTPUT = "Done."
OPEN_DRIFT_RUN = "approval"
OPEN_DRIFT_CALL = "call_add"
DRIFT_JOURNAL_VERSION = 1


@dataclass(frozen=True)
class FixtureRun:
    run_id: str
    status: str
    journal_version: int
    output: str | None
    child_statuses: tuple[str, ...] = ()


@dataclass(frozen=True)
class Approval:
    run_id: str
    call_id: str
    child_statuses: tuple[str, ...]


@dataclass(frozen=True)
class Fixture:
    tenant: str
    agent: Callable[[Store, str], Agent]
    replies: ReplyScript
    runs: tuple[FixtureRun, ...]
    approval: Approval | None
    migration_times: bool


def stored_tree_fixture(migration_times: bool) -> Fixture:
    return Fixture(
        v1.TENANT,
        v1.fixture_tree,
        v1.APPROVAL_TASK,
        (
            FixtureRun(
                v1.COMPLETED_TREE,
                v1.COMPLETED,
                v1.TREE_JOURNAL_VERSION,
                COMPLETED_TREE_OUTPUT,
                (v1.COMPLETED,),
            ),
            FixtureRun(
                v1.SUSPENDED_TREE,
                v1.SUSPENDED,
                v1.TREE_JOURNAL_VERSION,
                None,
                (v1.SUSPENDED,),
            ),
        ),
        Approval(v1.SUSPENDED_TREE, v1.APPROVAL_CALL, (v1.COMPLETED,)),
        migration_times,
    )


@tool
async def echo(text: str) -> str:
    return text


@tool(requires_approval=True)
async def add(a: int, b: int) -> int:
    return a + b


def drift_agent(store: Store, provider_url: str) -> Agent:
    return Agent(
        DRIFT_AGENT,
        DRIFT_MODEL,
        DRIFT_INSTRUCTIONS,
        (echo, add),
        store=store,
        providers=Providers(
            anthropic=ProviderConfig(base_url=provider_url, api_key=DRIFT_API_KEY)
        ),
    )


def drift_text_reply(request: RecordedRequest) -> Reply:
    return Reply(body_file=DRIFT_TEXT_REPLY_FILE)


def drift_fixture() -> Fixture:
    return Fixture(
        DRIFT_TENANT,
        drift_agent,
        drift_text_reply,
        (
            FixtureRun(
                FINISHED_DRIFT_RUN,
                COMPLETED,
                DRIFT_JOURNAL_VERSION,
                FINISHED_DRIFT_OUTPUT,
            ),
            FixtureRun(OPEN_DRIFT_RUN, v1.SUSPENDED, DRIFT_JOURNAL_VERSION, None),
        ),
        Approval(OPEN_DRIFT_RUN, OPEN_DRIFT_CALL, ()),
        migration_times=False,
    )


FIXTURES: Mapping[str, Fixture] = {
    "v1": stored_tree_fixture(migration_times=True),
    "v2": stored_tree_fixture(migration_times=False),
    "drift": drift_fixture(),
}


class FixtureMismatch(Exception):
    pass


def child_statuses(result: RunResult) -> tuple[str, ...]:
    return tuple(child.status for child in result.children)


async def check_fixture_runs(store: Store, name: str) -> None:
    fixture = FIXTURES[name]
    with FakeProvider((), reply_to=fixture.replies) as fake:
        agent = fixture.agent(store, fake.url)
        for run in fixture.runs:
            result = await agent.get(run.run_id, tenant=fixture.tenant)
            found = (
                result.status,
                result.journal_version,
                result.output,
                child_statuses(result),
            )
            expected = (
                run.status,
                run.journal_version,
                run.output,
                run.child_statuses,
            )
            if found != expected:
                raise FixtureMismatch(
                    f"{name} run {run.run_id!r}: (status, journal_version, output,"
                    f" children) is {found}, expected {expected}"
                )
        await check_run_list(agent, name, fixture)
        if fixture.approval is not None:
            await check_approval_resumes(agent, name, fixture.tenant, fixture.approval)


async def check_run_list(agent: Agent, name: str, fixture: Fixture) -> None:
    page = await agent.list_runs(tenant=fixture.tenant, root_only=True)
    expected_ids = {run.run_id for run in fixture.runs}
    found_ids = {summary.run_id for summary in page.runs}
    if found_ids != expected_ids or len(page.runs) != len(expected_ids):
        raise FixtureMismatch(
            f"{name} list_runs run ids are {sorted(found_ids)}, expected"
            f" {sorted(expected_ids)}"
        )
    if page.next_after is not None:
        raise FixtureMismatch(
            f"{name} list_runs next_after is {page.next_after!r}, expected None"
        )
    summaries = {summary.run_id: summary for summary in page.runs}
    for run in fixture.runs:
        check_summary(name, summaries[run.run_id], run.status == COMPLETED)
    if fixture.migration_times:
        check_migration_times(name, summaries)


def check_summary(name: str, summary: RunSummary, expect_closed: bool) -> None:
    label = f"{name} run {summary.run_id!r}"
    if summary.closed != expect_closed:
        raise FixtureMismatch(
            f"{label}: closed is {summary.closed}, expected {expect_closed}"
        )
    if (summary.closed_at is not None) != expect_closed:
        raise FixtureMismatch(
            f"{label}: closed_at is {summary.closed_at!r}, expected"
            f" {'set' if expect_closed else 'None'}"
        )


def check_migration_times(name: str, summaries: Mapping[str, RunSummary]) -> None:
    completed = summaries[v1.COMPLETED_TREE]
    if completed.created_at != completed.closed_at:
        raise FixtureMismatch(
            f"{name} run {v1.COMPLETED_TREE!r}: created_at {completed.created_at!r}"
            f" differs from closed_at {completed.closed_at!r}, expected one"
            " migration time"
        )


async def check_approval_resumes(
    agent: Agent, name: str, tenant: str, approval: Approval
) -> None:
    resumed = await agent.approve(approval.run_id, approval.call_id, tenant=tenant)
    found = (resumed.status, child_statuses(resumed))
    expected = (COMPLETED, approval.child_statuses)
    if found != expected:
        raise FixtureMismatch(
            f"{name} run {approval.run_id!r} resumed to (status, children) {found},"
            f" expected {expected}"
        )


async def check_store(store: AbstractAsyncContextManager[Store], fixture: str) -> None:
    async with store as opened:
        await check_fixture_runs(opened, fixture)


def postgres_dsn(variable: str) -> str:
    dsn = os.environ.get(variable, "")
    if not dsn:
        raise FixtureMismatch(f"environment variable {variable} is unset or empty")
    return dsn


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        description="Read every run of a migrated store fixture and approve its"
        " suspended run when the fixture names one."
    )
    parser.add_argument("fixture", choices=sorted(FIXTURES))
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--sqlite", type=Path, metavar="PATH")
    target.add_argument("--postgres-env", metavar="VAR")
    arguments = parser.parse_args(argv)
    try:
        location = (
            StoreLocation("sqlite", str(arguments.sqlite))
            if arguments.sqlite is not None
            else StoreLocation("postgres", postgres_dsn(arguments.postgres_env))
        )
        asyncio.run(check_store(open_schema_store(location), arguments.fixture))
    except FixtureMismatch as mismatch:
        print(mismatch, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
