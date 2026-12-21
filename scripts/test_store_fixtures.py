import asyncio
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from crash_child import StoreLocation, open_schema_store
from store_fixtures import write_sqlite_drift_store, write_sqlite_store

from conformance.driver import drift_golden_path
from hawser_agents.stores import Journal
from hawser_agents.stores.contract import SCHEMA_VERSION

ROLLBACK_JOURNAL_MODE = "delete"
DRIFT_TENANT = "acme"
FINISHED_DRIFT_RUN = "trim"
OPEN_DRIFT_RUN = "approval"
ENTRIES_THROUGH_FIRST_APPROVAL_REQUEST = 14
DRIFT_JOURNAL_VERSION = 1


def require_single_rollback_journal_file(fixture: Path) -> None:
    assert [path.name for path in fixture.parent.iterdir()] == [fixture.name]
    with closing(sqlite3.connect(f"{fixture.as_uri()}?mode=ro", uri=True)) as reader:
        assert reader.execute("PRAGMA journal_mode").fetchone() == (
            ROLLBACK_JOURNAL_MODE,
        )


def drift_golden(name: str) -> tuple[str, ...]:
    return tuple(drift_golden_path(name).read_text(encoding="utf-8").splitlines())


async def stored_journal(fixture: Path, run_id: str) -> Journal | None:
    async with open_schema_store(StoreLocation("sqlite", str(fixture))) as store:
        return await store.load(DRIFT_TENANT, run_id)


def test_sqlite_fixture_is_a_single_file_in_rollback_journal_mode(
    tmp_path: Path,
) -> None:
    fixture = tmp_path / "sqlite.db"

    asyncio.run(write_sqlite_store(fixture, SCHEMA_VERSION))

    require_single_rollback_journal_file(fixture)


def test_drift_fixture_stores_the_drift_goldens(tmp_path: Path) -> None:
    fixture = tmp_path / "sqlite.db"

    asyncio.run(write_sqlite_drift_store(fixture))

    require_single_rollback_journal_file(fixture)
    finished = asyncio.run(stored_journal(fixture, FINISHED_DRIFT_RUN))
    unfinished = asyncio.run(stored_journal(fixture, OPEN_DRIFT_RUN))
    assert finished is not None
    assert unfinished is not None
    assert (finished.entries, finished.closed, finished.journal_version) == (
        drift_golden(FINISHED_DRIFT_RUN),
        True,
        DRIFT_JOURNAL_VERSION,
    )
    assert (unfinished.entries, unfinished.closed, unfinished.journal_version) == (
        drift_golden(OPEN_DRIFT_RUN)[:ENTRIES_THROUGH_FIRST_APPROVAL_REQUEST],
        False,
        DRIFT_JOURNAL_VERSION,
    )


def test_sqlite_fixture_of_another_schema_version_is_refused(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match=f"schema version {SCHEMA_VERSION}"):
        asyncio.run(write_sqlite_store(tmp_path / "sqlite.db", SCHEMA_VERSION + 1))
