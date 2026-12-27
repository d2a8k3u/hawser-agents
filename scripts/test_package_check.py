import os
import subprocess
from pathlib import Path

from fake_commands import fake_command

PACKAGE_CHECK = Path(__file__).resolve().parent / "package-check.sh"
CHECK_TIMEOUT_S = 60
TYPE_ERROR_EXIT = 2
RUN_WITHOUT_LIMIT = 'shift\nexec "$@"'
BUILD_EMPTY_WHEEL = """for out_dir in "$@"; do :; done
mkdir -p "$out_dir"
: > "$out_dir/hawser_agents-0.0.0-cp311-abi3-any.whl\""""


def npm_with_failing_build(npm_log: Path) -> str:
    return f"""printf '%s\\n' "$*" >> "{npm_log}"
case "$*" in
    "run build") exit {TYPE_ERROR_EXIT} ;;
    "pack --pack-destination "*) : > "$3/hawser-agents-0.0.0.tgz" ;;
esac"""


def test_failed_typescript_build_stops_the_check_before_packing(tmp_path: Path) -> None:
    commands = tmp_path / "bin"
    commands.mkdir()
    npm_log = tmp_path / "npm.log"
    fake_command(commands, "timeout", RUN_WITHOUT_LIMIT)
    fake_command(commands, "uv", BUILD_EMPTY_WHEEL)
    fake_command(commands, "node", "exit 0")
    fake_command(commands, "npm", npm_with_failing_build(npm_log))

    result = subprocess.run(
        [str(PACKAGE_CHECK)],
        env={**os.environ, "PATH": f"{commands}{os.pathsep}{os.environ['PATH']}"},
        capture_output=True,
        text=True,
        timeout=CHECK_TIMEOUT_S,
        check=False,
    )

    assert npm_log.read_text(encoding="utf-8").splitlines() == [
        "run build:native",
        "run build",
    ]
    assert result.returncode == TYPE_ERROR_EXIT, result.stderr
