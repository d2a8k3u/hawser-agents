import asyncio
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from store_fixtures import write_sqlite_store

from hawser_agents.stores.contract import SCHEMA_VERSION

ROLLBACK_JOURNAL_MODE = "delete"


def test_sqlite_fixture_is_a_single_file_in_rollback_journal_mode(
    tmp_path: Path,
) -> None:
    fixture = tmp_path / "sqlite.db"

    asyncio.run(write_sqlite_store(fixture, SCHEMA_VERSION))

    assert [path.name for path in tmp_path.iterdir()] == [fixture.name]
    with closing(sqlite3.connect(f"{fixture.as_uri()}?mode=ro", uri=True)) as reader:
        assert reader.execute("PRAGMA journal_mode").fetchone() == (
            ROLLBACK_JOURNAL_MODE,
        )


def test_sqlite_fixture_of_another_schema_version_is_refused(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match=f"schema version {SCHEMA_VERSION}"):
        asyncio.run(write_sqlite_store(tmp_path / "sqlite.db", SCHEMA_VERSION + 1))
