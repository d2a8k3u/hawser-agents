import json
import re
import subprocess
import sys
from collections.abc import Set as AbstractSet
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
NOTICES = REPO_ROOT / "THIRD_PARTY_NOTICES"
NODE_MANIFEST = REPO_ROOT / "sdk/typescript/package.json"
NATIVE_CRATES = ("hawser-agents-py", "hawser-agents-node")
OWN_CRATE_PREFIX = "hawser-agents"
LISTED_CRATE = re.compile(r"^- `([^`]+)`", re.MULTILINE)


def compiled_crates(cargo_tree: str) -> set[str]:
    names = (line.split(" ", 1)[0] for line in cargo_tree.splitlines() if line)
    return {name for name in names if not name.startswith(OWN_CRATE_PREFIX)}


def listed_crates(notices: str) -> set[str]:
    return set(LISTED_CRATE.findall(notices))


def unlisted_crates(compiled: AbstractSet[str], listed: AbstractSet[str]) -> list[str]:
    return sorted(compiled - listed)


def release_targets() -> list[str]:
    manifest = json.loads(NODE_MANIFEST.read_text(encoding="utf-8"))
    return list(manifest["napi"]["targets"])


def cargo_tree(targets: list[str]) -> str:
    command = ["cargo", "tree", "--edges", "normal,no-proc-macro", "--prefix", "none"]
    for crate in NATIVE_CRATES:
        command += ["--package", crate]
    for target in targets:
        command += ["--target", target]
    return subprocess.run(
        command, cwd=REPO_ROOT, capture_output=True, text=True, check=True
    ).stdout


def main() -> int:
    compiled = compiled_crates(cargo_tree(release_targets()))
    unlisted = unlisted_crates(compiled, listed_crates(NOTICES.read_text("utf-8")))
    for crate in unlisted:
        print(
            f"check_third_party_notices: {crate} is compiled into the native modules"
            f" but missing from {NOTICES.name}",
            file=sys.stderr,
        )
    if unlisted:
        return 1
    print(f"check_third_party_notices: {len(compiled)} crates listed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
