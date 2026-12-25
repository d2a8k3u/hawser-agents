import argparse
import json
import sys
import tomllib
from collections.abc import Mapping
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
TAG_PREFIX = "v"
CARGO_MANIFEST = "Cargo.toml"
PYTHON_MANIFEST = "sdk/python/pyproject.toml"
NODE_MANIFEST = "sdk/typescript/package.json"
PLATFORM_PACKAGES = "sdk/typescript/npm"
REPOSITORY_URL = "https://github.com/d2a8k3u/hawser-agents"


class VersionCheckError(Exception):
    pass


def version_of_tag(tag: str) -> str:
    if not tag.startswith(TAG_PREFIX):
        raise VersionCheckError(f"release tag {tag!r} is not {TAG_PREFIX}<version>")
    return tag.removeprefix(TAG_PREFIX)


def version_problems(expected: str, versions: Mapping[str, str]) -> list[str]:
    return [
        f"{source} has version {version}, expected {expected}"
        for source, version in versions.items()
        if version != expected
    ]


def toml_table(path: Path) -> dict[str, object]:
    with path.open("rb") as file:
        return tomllib.load(file)


def table(value: object, source: str, key: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise VersionCheckError(f"{source} has no [{key}] table")
    return value


def version_field(value: object, source: str) -> str:
    if not isinstance(value, str):
        raise VersionCheckError(f"{source} has no string version")
    return value


def cargo_version(repo_root: Path) -> str:
    workspace = table(
        toml_table(repo_root / CARGO_MANIFEST).get("workspace"),
        CARGO_MANIFEST,
        "workspace",
    )
    package = table(workspace.get("package"), CARGO_MANIFEST, "workspace.package")
    return version_field(package.get("version"), CARGO_MANIFEST)


def python_version(repo_root: Path) -> str:
    project = table(
        toml_table(repo_root / PYTHON_MANIFEST).get("project"),
        PYTHON_MANIFEST,
        "project",
    )
    return version_field(project.get("version"), PYTHON_MANIFEST)


def node_version(repo_root: Path, manifest: str) -> str:
    package = json.loads((repo_root / manifest).read_text(encoding="utf-8"))
    return version_field(package.get("version"), manifest)


def platform_manifests(repo_root: Path) -> list[str]:
    manifests = sorted(
        path.relative_to(repo_root).as_posix()
        for path in (repo_root / PLATFORM_PACKAGES).glob("*/package.json")
    )
    if not manifests:
        raise VersionCheckError(f"no platform package under {PLATFORM_PACKAGES}")
    return manifests


def read_versions(repo_root: Path) -> dict[str, str]:
    return {
        CARGO_MANIFEST: cargo_version(repo_root),
        PYTHON_MANIFEST: python_version(repo_root),
        NODE_MANIFEST: node_version(repo_root, NODE_MANIFEST),
        **{
            manifest: node_version(repo_root, manifest)
            for manifest in platform_manifests(repo_root)
        },
    }


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="check_versions.py",
        description="Check that every package manifest carries one version, and the release tag's when given.",
    )
    parser.add_argument("--tag", help="release tag such as v0.1.0")
    arguments = parser.parse_args(argv)
    try:
        versions = read_versions(REPO_ROOT)
        expected = (
            versions[PYTHON_MANIFEST]
            if arguments.tag is None
            else version_of_tag(arguments.tag)
        )
    except VersionCheckError as error:
        print(f"check_versions: {error}", file=sys.stderr)
        return 1
    problems = version_problems(expected, versions)
    for problem in problems:
        print(f"check_versions: {problem}", file=sys.stderr)
    if problems:
        return 1
    print(f"check_versions: {len(versions)} manifests at {expected}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
