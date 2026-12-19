import json
from pathlib import Path

import pytest
from check_versions import (
    VersionCheckError,
    read_versions,
    version_of_tag,
    version_problems,
)


def write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def write_manifests(root: Path, platforms: dict[str, str]) -> None:
    write(root / "Cargo.toml", '[workspace.package]\nversion = "0.1.0"\n')
    write(
        root / "sdk/python/pyproject.toml",
        '[project]\nname = "hawser-agents"\nversion = "0.1.1"\n',
    )
    write(root / "sdk/typescript/package.json", json.dumps({"version": "0.1.2"}))
    for platform, version in platforms.items():
        write(
            root / f"sdk/typescript/npm/{platform}/package.json",
            json.dumps({"version": version}),
        )


def test_version_problems_name_each_source_off_the_expected_version() -> None:
    problems = version_problems(
        "0.1.0",
        {"Cargo.toml": "0.1.0", "package.json": "0.1.1", "pyproject.toml": "0.2.0"},
    )

    assert problems == [
        "package.json has version 0.1.1, expected 0.1.0",
        "pyproject.toml has version 0.2.0, expected 0.1.0",
    ]


def test_version_of_tag_strips_the_v_prefix() -> None:
    assert version_of_tag("v0.1.0") == "0.1.0"


def test_version_of_tag_refuses_a_tag_without_the_v_prefix() -> None:
    with pytest.raises(
        VersionCheckError, match="release tag '0.1.0' is not v<version>"
    ):
        version_of_tag("0.1.0")


def test_read_versions_covers_every_manifest(tmp_path: Path) -> None:
    write_manifests(tmp_path, {"linux-x64-gnu": "0.1.3", "darwin-arm64": "0.1.4"})

    assert read_versions(tmp_path) == {
        "Cargo.toml": "0.1.0",
        "sdk/python/pyproject.toml": "0.1.1",
        "sdk/typescript/package.json": "0.1.2",
        "sdk/typescript/npm/darwin-arm64/package.json": "0.1.4",
        "sdk/typescript/npm/linux-x64-gnu/package.json": "0.1.3",
    }


def test_read_versions_refuses_a_tree_without_platform_packages(tmp_path: Path) -> None:
    write_manifests(tmp_path, {})

    with pytest.raises(
        VersionCheckError, match="no platform package under sdk/typescript/npm"
    ):
        read_versions(tmp_path)
