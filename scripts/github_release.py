import argparse
import subprocess
import sys

from check_versions import VersionCheckError
from release_notes import CHANGELOG, ReleaseNotesError, notes_for_tag

GH_SUCCEEDED = 0


def gh(*args: str, stdin: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["gh", *args], input=stdin, capture_output=True, text=True, check=False
    )


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="github_release.py",
        description="Create the GitHub Release of the tag from its CHANGELOG notes, unless it exists.",
    )
    parser.add_argument("--tag", required=True, help="release tag such as v0.1.0")
    arguments = parser.parse_args(argv)
    tag = arguments.tag
    try:
        notes = notes_for_tag(tag, CHANGELOG)
    except (VersionCheckError, ReleaseNotesError) as error:
        print(f"github_release: {error}", file=sys.stderr)
        return 1
    if gh("release", "view", tag).returncode == GH_SUCCEEDED:
        print(f"github_release: release {tag} exists, left unchanged")
        return 0
    created = gh(
        "release",
        "create",
        tag,
        "--verify-tag",
        "--title",
        tag,
        "--notes-file",
        "-",
        stdin=notes,
    )
    if created.returncode != GH_SUCCEEDED:
        print(
            f"github_release: gh release create {tag} failed: {created.stderr.strip()}",
            file=sys.stderr,
        )
        return 1
    print(f"github_release: created release {tag}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
