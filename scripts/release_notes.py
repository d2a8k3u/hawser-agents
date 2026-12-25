import argparse
import re
import sys
from pathlib import Path

from check_versions import (
    REPO_ROOT,
    REPOSITORY_URL,
    VersionCheckError,
    version_of_tag,
)

CHANGELOG = REPO_ROOT / "CHANGELOG.md"
SECTION_HEADING_PREFIX = "## "
RELATIVE_LINK_START = re.compile(r"\]\((?!https?:|mailto:|#|\))")


class ReleaseNotesError(Exception):
    pass


def section(changelog: str, version: str) -> str | None:
    heading = re.compile(rf"{SECTION_HEADING_PREFIX}{re.escape(version)}( .*)?")
    lines = changelog.splitlines()
    start = next(
        (index for index, line in enumerate(lines) if heading.fullmatch(line)), None
    )
    if start is None:
        return None
    body: list[str] = []
    for line in lines[start + 1 :]:
        if line.startswith(SECTION_HEADING_PREFIX):
            break
        body.append(line)
    filled = [index for index, line in enumerate(body) if line.strip()]
    if not filled:
        return None
    return "\n".join(body[filled[0] : filled[-1] + 1])


def pinned_links(notes: str, tag: str) -> str:
    return RELATIVE_LINK_START.sub(f"]({REPOSITORY_URL}/blob/{tag}/", notes)


def notes_for_tag(tag: str, changelog: Path) -> str:
    version = version_of_tag(tag)
    notes = section(changelog.read_text(encoding="utf-8"), version)
    if notes is None:
        raise ReleaseNotesError(f"{changelog.name} has no notes for {version}")
    return pinned_links(notes, tag)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="release_notes.py",
        description="Print the CHANGELOG notes of the release tag.",
    )
    parser.add_argument("--tag", required=True, help="release tag such as v0.1.0")
    parser.add_argument(
        "--changelog", type=Path, default=CHANGELOG, help="changelog to read"
    )
    arguments = parser.parse_args(argv)
    try:
        notes = notes_for_tag(arguments.tag, arguments.changelog)
    except (VersionCheckError, ReleaseNotesError) as error:
        print(f"release_notes: {error}", file=sys.stderr)
        return 1
    print(notes)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
