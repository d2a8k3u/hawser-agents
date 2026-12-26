import os
import stat
from pathlib import Path

import pytest
from github_release import main
from release_notes import CHANGELOG, section

ARGV_LOG = "gh-argv.log"
NOTES_LOG = "gh-notes.log"
VIEW_EXIT_VAR = "FAKE_GH_VIEW_EXIT"
CREATE_EXIT_VAR = "FAKE_GH_CREATE_EXIT"
CREATE_STDERR_VAR = "FAKE_GH_CREATE_STDERR"
RELEASE_NOT_FOUND = "1"
GH_FAILED = "1"


def fake_gh_body(fake_bin: Path) -> str:
    return f"""printf '%s\\n' "$*" >> "{fake_bin / ARGV_LOG}"
case "$1 $2" in
    "release view") exit "${{{VIEW_EXIT_VAR}}}" ;;
    "release create")
        cat > "{fake_bin / NOTES_LOG}"
        printf '%s' "${{{CREATE_STDERR_VAR}:-}}" >&2
        exit "${{{CREATE_EXIT_VAR}:-0}}"
        ;;
esac
exit 64"""


@pytest.fixture
def fake_bin(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    gh = tmp_path / "gh"
    gh.write_text(f"#!/bin/sh\n{fake_gh_body(tmp_path)}\n", encoding="utf-8")
    gh.chmod(gh.stat().st_mode | stat.S_IXUSR)
    (tmp_path / ARGV_LOG).touch()
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv(VIEW_EXIT_VAR, RELEASE_NOT_FOUND)
    return tmp_path


def gh_calls(fake_bin: Path) -> list[str]:
    return (fake_bin / ARGV_LOG).read_text(encoding="utf-8").splitlines()


def test_existing_release_is_left_alone(
    fake_bin: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(VIEW_EXIT_VAR, "0")

    assert main(["--tag", "v0.1.2"]) == 0
    assert gh_calls(fake_bin) == ["release view v0.1.2"]


def test_absent_release_is_created_from_changelog(fake_bin: Path) -> None:
    assert main(["--tag", "v0.1.2"]) == 0
    assert gh_calls(fake_bin) == [
        "release view v0.1.2",
        "release create v0.1.2 --verify-tag --title v0.1.2 --notes-file -",
    ]
    assert (fake_bin / NOTES_LOG).read_text(encoding="utf-8") == section(
        CHANGELOG.read_text(encoding="utf-8"), "0.1.2"
    )


def test_failed_create_exits_1_with_gh_stderr(
    fake_bin: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv(CREATE_EXIT_VAR, GH_FAILED)
    monkeypatch.setenv(CREATE_STDERR_VAR, "boom")

    exit_code = main(["--tag", "v0.1.2"])

    assert exit_code == 1
    assert "boom" in capsys.readouterr().err


def test_missing_notes_makes_no_gh_call(
    fake_bin: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    exit_code = main(["--tag", "v9.9.9"])

    assert exit_code == 1
    assert "CHANGELOG.md has no notes for 9.9.9" in capsys.readouterr().err
    assert gh_calls(fake_bin) == []


def test_tag_without_v_makes_no_gh_call(
    fake_bin: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    exit_code = main(["--tag", "0.1.2"])

    assert exit_code == 1
    assert "'0.1.2'" in capsys.readouterr().err
    assert gh_calls(fake_bin) == []
