import os
import stat
import subprocess
from pathlib import Path

import pytest

BENCH_GATE = Path(__file__).resolve().parent / "bench-gate.sh"
ONE_ROUND = "1"
GATE_TIMEOUT_S = 60
BENCH_OVER_BUDGET = 3
UNCAUGHT_EXCEPTION = 1
GATE_OVER_BUDGET = 1
GATE_BENCH_ERROR = 4
SUCCEEDING_COMMANDS = ("cargo", "uv", "npm", "docker")
UNREACHABLE_DSN = "postgresql://postgres@127.0.0.1:1/postgres"


def fake_command(directory: Path, name: str, body: str) -> None:
    command = directory / name
    command.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
    command.chmod(command.stat().st_mode | stat.S_IXUSR)


@pytest.fixture
def fake_bin(tmp_path: Path) -> Path:
    for name in SUCCEEDING_COMMANDS:
        fake_command(tmp_path, name, "exit 0")
    fake_command(tmp_path, "timeout", 'shift\nexec "$@"')
    fake_command(tmp_path, "node", 'exit "$FAKE_NODE_EXIT"')
    return tmp_path


def run_gate(fake_bin: Path, node_exit: int) -> subprocess.CompletedProcess[str]:
    environment = {
        **os.environ,
        "PATH": f"{fake_bin}{os.pathsep}{os.environ['PATH']}",
        "FAKE_NODE_EXIT": str(node_exit),
        "HAWSER_AGENTS_PG_DSN": UNREACHABLE_DSN,
    }
    return subprocess.run(
        ["bash", str(BENCH_GATE), ONE_ROUND],
        env=environment,
        capture_output=True,
        text=True,
        timeout=GATE_TIMEOUT_S,
        check=False,
    )


def test_bench_over_its_budget_fails_the_gate_as_over_budget(fake_bin: Path) -> None:
    gate = run_gate(fake_bin, BENCH_OVER_BUDGET)

    assert gate.returncode == GATE_OVER_BUDGET, gate.stderr
    assert "bench-gate: over budget" in gate.stderr


def test_crashed_bench_fails_the_gate_as_a_bench_error_naming_it(
    fake_bin: Path,
) -> None:
    gate = run_gate(fake_bin, UNCAUGHT_EXCEPTION)

    assert gate.returncode == GATE_BENCH_ERROR, gate.stderr
    assert "bench typescript failed with exit 1" in gate.stderr
    assert "over budget" not in gate.stderr
