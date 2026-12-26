import os
import subprocess
from pathlib import Path

import pytest
from check_tag_on_main import (
    EXIT_NOT_ON_MAIN,
    EXIT_ON_MAIN,
    EXIT_UNRESOLVABLE,
    main,
)

FIXTURE_IDENTITY = (
    "-c",
    "user.name=fixture",
    "-c",
    "user.email=fixture@example.invalid",
)


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *FIXTURE_IDENTITY, *args],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def commit() -> str:
    git("commit", "--allow-empty", "--message", "fixture")
    return git("rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.chdir(tmp_path)
    git("init", "--initial-branch", "main")
    commit()
    return tmp_path


def test_commit_on_main_passes(repo: Path) -> None:
    assert main(["--main", "main"]) == EXIT_ON_MAIN


def test_commit_behind_main_passes(repo: Path) -> None:
    tagged = commit()
    commit()

    assert main(["--commit", tagged, "--main", "main"]) == EXIT_ON_MAIN


def test_commit_off_main_fails_naming_commit_and_ref(
    repo: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    git("switch", "--create", "side")
    commit()

    exit_code = main(["--commit", "side", "--main", "main"])

    stderr = capsys.readouterr().err
    assert exit_code == EXIT_NOT_ON_MAIN
    assert "side" in stderr
    assert "main" in stderr


def test_missing_main_ref_fails_closed(repo: Path) -> None:
    assert main([]) == EXIT_UNRESOLVABLE


def test_unknown_commit_fails_closed(repo: Path) -> None:
    assert main(["--commit", "0000000", "--main", "main"]) == EXIT_UNRESOLVABLE
