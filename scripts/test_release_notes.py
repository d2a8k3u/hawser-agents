from pathlib import Path

import pytest
from release_notes import main, pinned_links, section

CHANGELOG = """# Changelog

## Unreleased

## 0.1.2 (2026-12-20)

Fixes the retry budget.

- Keeps the journal intact.

## 0.1.1 (2026-12-19)

First fix.
"""


def test_section_is_exact_text_of_its_version() -> None:
    assert (
        section(CHANGELOG, "0.1.2")
        == "Fixes the retry budget.\n\n- Keeps the journal intact."
    )


def test_section_missing_is_none() -> None:
    assert section(CHANGELOG, "9.9.9") is None


def test_section_blank_is_none() -> None:
    assert (
        section("## 0.1.3 (2026-12-21)\n\n  \n\n## 0.1.2\n\nNotes.\n", "0.1.3") is None
    )


def test_section_does_not_match_a_longer_version() -> None:
    assert section("## 0.1.20 (2026-12-21)\n\nLater notes.\n", "0.1.2") is None


def test_notes_main_names_the_version_without_notes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    changelog = tmp_path / "CHANGELOG.md"
    changelog.write_text(CHANGELOG, encoding="utf-8")

    exit_code = main(["--tag", "v9.9.9", "--changelog", str(changelog)])

    output = capsys.readouterr()
    assert exit_code == 1
    assert "CHANGELOG.md has no notes for 9.9.9" in output.err
    assert output.out == ""


def test_pinned_links_rewrites_only_relative_targets() -> None:
    notes = (
        "See [a](docs/a.md).\n"
        "Both [b](docs/a.md#part) and [c](SECURITY.md) changed.\n"
        "[d](https://x) [e](http://x) [f](mailto:a@b) [g](#part)"
    )

    assert pinned_links(notes, "v1.2.3") == (
        "See [a](https://github.com/d2a8k3u/hawser-agents/blob/v1.2.3/docs/a.md).\n"
        "Both [b](https://github.com/d2a8k3u/hawser-agents/blob/v1.2.3/docs/a.md#part)"
        " and [c](https://github.com/d2a8k3u/hawser-agents/blob/v1.2.3/SECURITY.md)"
        " changed.\n"
        "[d](https://x) [e](http://x) [f](mailto:a@b) [g](#part)"
    )


def test_pinned_links_leaves_text_without_links_unchanged() -> None:
    notes = "Fixes the retry budget (see docs/a.md).\n\n- Keeps `journal[0]` intact."

    assert pinned_links(notes, "v1.2.3") == notes


def test_notes_main_prints_links_of_the_tag(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    changelog = tmp_path / "CHANGELOG.md"
    text = "## 0.1.2 (2026-12-20)\n\nSee [stores](docs/stores.md#storage).\n"
    changelog.write_text(text, encoding="utf-8")

    exit_code = main(["--tag", "v0.1.2", "--changelog", str(changelog)])

    output = capsys.readouterr().out
    assert exit_code == 0
    assert "/blob/v0.1.2/docs/stores.md#storage)" in output
    assert "](docs/" not in output
    assert changelog.read_text(encoding="utf-8") == text


def test_notes_main_rejects_tag_without_v(capsys: pytest.CaptureFixture[str]) -> None:
    exit_code = main(["--tag", "0.1.2"])

    assert exit_code == 1
    assert "'0.1.2'" in capsys.readouterr().err
