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
from fake_provider import FakeProvider, ReplyScript

from hawser_agents import Agent, RunResult
from hawser_agents.stores import Store

COMPLETED = "completed"


@dataclass(frozen=True)
class FixtureRun:
    tenant: str
    run_id: str
    status: str
    journal_version: int
    child_statuses: tuple[str, ...] = ()


@dataclass(frozen=True)
class Approval:
    tenant: str
    run_id: str
    call_id: str
    child_statuses: tuple[str, ...]


@dataclass(frozen=True)
class Fixture:
    agent: Callable[[Store, str], Agent]
    replies: ReplyScript
    runs: tuple[FixtureRun, ...]
    approval: Approval | None


FIXTURES: Mapping[str, Fixture] = {
    "v1": Fixture(
        v1.fixture_tree,
        v1.APPROVAL_TASK,
        (
            FixtureRun(
                v1.TENANT,
                v1.COMPLETED_TREE,
                v1.COMPLETED,
                v1.TREE_JOURNAL_VERSION,
                (v1.COMPLETED,),
            ),
            FixtureRun(
                v1.TENANT,
                v1.SUSPENDED_TREE,
                v1.SUSPENDED,
                v1.TREE_JOURNAL_VERSION,
                (v1.SUSPENDED,),
            ),
        ),
        Approval(v1.TENANT, v1.SUSPENDED_TREE, v1.APPROVAL_CALL, (v1.COMPLETED,)),
    ),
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
            result = await agent.get(run.run_id, tenant=run.tenant)
            found = (result.status, result.journal_version, child_statuses(result))
            expected = (run.status, run.journal_version, run.child_statuses)
            if found != expected:
                raise FixtureMismatch(
                    f"{name} run {run.run_id!r}: (status, journal_version, children)"
                    f" is {found}, expected {expected}"
                )
        if fixture.approval is not None:
            await check_approval_resumes(agent, name, fixture.approval)


async def check_approval_resumes(agent: Agent, name: str, approval: Approval) -> None:
    resumed = await agent.approve(
        approval.run_id, approval.call_id, tenant=approval.tenant
    )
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
