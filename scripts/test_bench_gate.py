import contextlib
import os
import shutil
import signal
import stat
import subprocess
import time
from collections.abc import Mapping
from pathlib import Path

import pytest

BENCH_GATE = Path(__file__).resolve().parent / "bench-gate.sh"
ONE_ROUND = "1"
GATE_TIMEOUT_S = 60
BENCH_PASSED = 0
BENCH_OVER_BUDGET = 3
UNCAUGHT_EXCEPTION = 1
GATE_PASSED = 0
GATE_OVER_BUDGET = 1
GATE_BENCH_ERROR = 4
GATE_INVALID_CONFIGURATION = 2
GATE_NOT_IDLE = 3
LOADAVG_VAR = "FAKE_LOADAVG"
CPUS_VAR = "FAKE_CPUS"
QUIET_MACOS_LOADAVG = "{ 0.50 0.50 0.50 }"
DEFAULT_CPUS = "14"
SUCCEEDING_COMMANDS = ("npm",)
PG_DSN_VAR = "HAWSER_AGENTS_PG_DSN"
UNREACHABLE_DSN = "postgresql://postgres@127.0.0.1:1/postgres"
BENCH_POSTGRES = "hawser-agents-pg-bench"
BENCH_POSTGRES_DSN = "postgresql://postgres@127.0.0.1:55433/postgres"
REMOVE_BENCH_POSTGRES = f"rm -f {BENCH_POSTGRES}"
DOCKER_LOG = "docker.log"
DSN_LOG = "dsn.log"
REMOVE_FAILS_AFTER_RUN_VAR = "FAKE_DOCKER_RM_FAILS_AFTER_RUN"
RUN_EXIT_VAR = "FAKE_DOCKER_RUN_EXIT"
AWK_FAILS_ON_VAR = "FAKE_AWK_FAILS_ON"
HOST_LOAD_CHECK_PROGRAM = "host load before python load"
AWK_FATAL_EXIT = 2
STATS_EXIT_VAR = "FAKE_DOCKER_STATS_EXIT"
DOCKER_STATS_FAILURE_EXIT = 1
TIMEOUT_LOG = "timeout.log"
BENCH_PID_FILE_VAR = "FAKE_BENCH_PID_FILE"
BENCH_COMMANDS = ("cargo run", "uv run", "node")
BENCHES_PER_ROUND = 5
BENCH_TIMEOUT_WITH_GRACE = "-k 10 600 "
BENCH_START_TIMEOUT_S = 10
BENCH_START_POLL_S = 0.05
SIGNAL_EXIT_TIMEOUT_S = 30
GATE_TERMINATED = 143
GATE_INTERRUPTED = 130


def fake_command(directory: Path, name: str, body: str) -> None:
    command = directory / name
    command.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
    command.chmod(command.stat().st_mode | stat.S_IXUSR)


def fake_docker_body(docker_log: Path) -> str:
    return f"""printf '%s\\n' "$*" >> "{docker_log}"
case "$1" in
    inspect) echo true ;;
    run) exit "${{{RUN_EXIT_VAR}:-0}}" ;;
    stats) exit "${{{STATS_EXIT_VAR}:-0}}" ;;
    rm)
        if [ -n "${{{REMOVE_FAILS_AFTER_RUN_VAR}:-}}" ] && grep -q '^run ' "{docker_log}"; then
            exit 1
        fi
        ;;
esac"""


def failing_awk_body(real_awk: str) -> str:
    return f"""if [ -n "${{{AWK_FAILS_ON_VAR}:-}}" ]; then
    case "$*" in
        *"${{{AWK_FAILS_ON_VAR}}}"*)
            echo "awk: fatal: simulated failure" >&2
            exit {AWK_FATAL_EXIT}
            ;;
    esac
fi
exec "{real_awk}" "$@"
"""


def record_dsn_body(dsn_log: Path) -> str:
    return f'printf \'%s\\n\' "${PG_DSN_VAR}" >> "{dsn_log}"'


def fake_timeout_body(timeout_log: Path) -> str:
    return f"""printf '%s\\n' "$*" >> "{timeout_log}"
if [ "$1" = -k ]; then
    shift 2
fi
shift
exec "$@"
"""


FAKE_CARGO_BODY = f"""if [ "$1" = run ] && [ -n "${{{BENCH_PID_FILE_VAR}:-}}" ]; then
    printf '%s\\n' "$$" > "${{{BENCH_PID_FILE_VAR}}}.partial"
    mv "${{{BENCH_PID_FILE_VAR}}}.partial" "${{{BENCH_PID_FILE_VAR}}}"
    exec sleep 600
fi
exit 0
"""


@pytest.fixture
def fake_bin(tmp_path: Path) -> Path:
    for name in SUCCEEDING_COMMANDS:
        fake_command(tmp_path, name, "exit 0")
    fake_command(tmp_path, "cargo", FAKE_CARGO_BODY)
    fake_command(tmp_path, "timeout", fake_timeout_body(tmp_path / TIMEOUT_LOG))
    fake_command(tmp_path, "docker", fake_docker_body(tmp_path / DOCKER_LOG))
    record_dsn = record_dsn_body(tmp_path / DSN_LOG)
    fake_command(tmp_path, "uv", f'[ "$1" != run ] || {record_dsn}')
    fake_command(tmp_path, "node", f'{record_dsn}\nexit "$FAKE_NODE_EXIT"')
    fake_command(
        tmp_path,
        "sysctl",
        f"quiet='{QUIET_MACOS_LOADAVG}'\nprintf '%s\\n' \"${{{LOADAVG_VAR}:-$quiet}}\"",
    )
    fake_command(
        tmp_path, "getconf", f"printf '%s\\n' \"${{{CPUS_VAR}:-{DEFAULT_CPUS}}}\""
    )
    real_awk = shutil.which("awk")
    assert real_awk is not None
    fake_command(tmp_path, "awk", failing_awk_body(real_awk))
    return tmp_path


def gate_environment(
    fake_bin: Path, node_exit: int, extra_environment: Mapping[str, str] | None
) -> dict[str, str]:
    return {
        **{name: value for name, value in os.environ.items() if name != PG_DSN_VAR},
        "PATH": f"{fake_bin}{os.pathsep}{os.environ['PATH']}",
        "FAKE_NODE_EXIT": str(node_exit),
        **(extra_environment or {}),
    }


def run_gate(
    fake_bin: Path, node_exit: int, extra_environment: Mapping[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(BENCH_GATE), ONE_ROUND],
        env=gate_environment(fake_bin, node_exit, extra_environment),
        capture_output=True,
        text=True,
        timeout=GATE_TIMEOUT_S,
        check=False,
    )


def wait_for_bench_pid(pid_file: Path) -> int:
    deadline = time.monotonic() + BENCH_START_TIMEOUT_S
    while not pid_file.exists():
        if time.monotonic() > deadline:
            pytest.fail(f"bench did not start within {BENCH_START_TIMEOUT_S} s")
        time.sleep(BENCH_START_POLL_S)
    return int(pid_file.read_text(encoding="utf-8"))


def docker_calls(fake_bin: Path) -> list[str]:
    return (fake_bin / DOCKER_LOG).read_text(encoding="utf-8").splitlines()


def bench_dsns(fake_bin: Path) -> list[str]:
    return (fake_bin / DSN_LOG).read_text(encoding="utf-8").splitlines()


def is_bench(timeout_argv: str) -> bool:
    return any(f" {command} " in f" {timeout_argv} " for command in BENCH_COMMANDS)


def bench_postgres_run_index(calls: list[str]) -> int:
    return next(
        index
        for index, call in enumerate(calls)
        if call.startswith("run ") and f"--name {BENCH_POSTGRES}" in call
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


def test_gate_measures_against_its_own_postgres_on_tmpfs_without_fsync(
    fake_bin: Path,
) -> None:
    gate = run_gate(fake_bin, BENCH_PASSED, {PG_DSN_VAR: UNREACHABLE_DSN})

    assert gate.returncode == GATE_PASSED, gate.stderr
    calls = docker_calls(fake_bin)
    run_index = bench_postgres_run_index(calls)
    assert REMOVE_BENCH_POSTGRES in calls[:run_index]
    run_call = calls[run_index]
    assert "-p 127.0.0.1:55433:5432/tcp" in run_call
    assert "--tmpfs /var/lib/postgresql/data" in run_call
    assert run_call.endswith("postgres -c fsync=off")
    dsns = bench_dsns(fake_bin)
    assert dsns
    assert set(dsns) == {BENCH_POSTGRES_DSN}


def test_gate_runs_without_a_dsn_in_the_environment(fake_bin: Path) -> None:
    gate = run_gate(fake_bin, BENCH_PASSED)

    assert gate.returncode == GATE_PASSED, gate.stderr


@pytest.mark.parametrize(
    ("node_exit", "gate_exit"),
    [(BENCH_OVER_BUDGET, GATE_OVER_BUDGET), (UNCAUGHT_EXCEPTION, GATE_BENCH_ERROR)],
    ids=["over-budget", "crashed-bench"],
)
def test_gate_removes_its_postgres_when_it_ends(
    fake_bin: Path, node_exit: int, gate_exit: int
) -> None:
    gate = run_gate(fake_bin, node_exit)

    assert gate.returncode == gate_exit, gate.stderr
    calls = docker_calls(fake_bin)
    assert calls[-1] == REMOVE_BENCH_POSTGRES
    assert bench_postgres_run_index(calls) < len(calls) - 1


def test_gate_keeps_its_verdict_when_removing_its_postgres_fails(
    fake_bin: Path,
) -> None:
    gate = run_gate(fake_bin, BENCH_OVER_BUDGET, {REMOVE_FAILS_AFTER_RUN_VAR: "1"})

    assert gate.returncode == GATE_OVER_BUDGET, gate.stderr
    assert f"could not remove {BENCH_POSTGRES}" in gate.stderr


def test_gate_fails_as_a_bench_error_when_its_postgres_does_not_start(
    fake_bin: Path,
) -> None:
    gate = run_gate(fake_bin, BENCH_PASSED, {RUN_EXIT_VAR: "1"})

    assert gate.returncode == GATE_BENCH_ERROR, gate.stderr
    assert "bench-gate: bench postgres did not start" in gate.stderr
    assert not (fake_bin / DSN_LOG).exists()


def test_busy_host_voids_the_round_instead_of_failing_it(fake_bin: Path) -> None:
    gate = run_gate(
        fake_bin, BENCH_OVER_BUDGET, {LOADAVG_VAR: "2.81 2.81 2.81 3/512 4242"}
    )

    assert gate.returncode == GATE_NOT_IDLE, gate.stderr
    assert "host load above 0.2 per cpu" in gate.stdout
    assert "no idle attempt" in gate.stderr
    assert "over budget" not in gate.stderr


def test_host_load_at_the_limit_is_idle(fake_bin: Path) -> None:
    gate = run_gate(
        fake_bin, BENCH_PASSED, {LOADAVG_VAR: "{ 2.00 9.00 9.00 }", CPUS_VAR: "10"}
    )

    assert gate.returncode == GATE_PASSED, gate.stderr
    assert "host load before python load: 2.00 (max 2 for 10 cpus)" in gate.stdout


@pytest.mark.parametrize(
    "unreadable_probe",
    [
        {LOADAVG_VAR: "unknown"},
        {CPUS_VAR: "0"},
        {AWK_FAILS_ON_VAR: HOST_LOAD_CHECK_PROGRAM},
    ],
    ids=["load", "cpus", "failing-awk"],
)
def test_unreadable_host_load_is_an_invalid_configuration(
    fake_bin: Path, unreadable_probe: dict[str, str]
) -> None:
    gate = run_gate(fake_bin, BENCH_PASSED, unreadable_probe)

    assert gate.returncode == GATE_INVALID_CONFIGURATION, gate.stderr
    assert "bench-gate: cannot read the host load per cpu" in gate.stderr
    assert "== round 1 pass" not in gate.stdout


def test_failed_docker_stats_is_a_bench_error_naming_it(fake_bin: Path) -> None:
    gate = run_gate(
        fake_bin, BENCH_PASSED, {STATS_EXIT_VAR: str(DOCKER_STATS_FAILURE_EXIT)}
    )

    assert gate.returncode == GATE_BENCH_ERROR, gate.stderr
    assert "bench-gate: docker stats failed (before benches)" in gate.stderr
    calls = docker_calls(fake_bin)
    assert REMOVE_BENCH_POSTGRES in calls[bench_postgres_run_index(calls) + 1 :]


@pytest.mark.parametrize(
    ("gate_signal", "gate_exit"),
    [(signal.SIGTERM, GATE_TERMINATED), (signal.SIGINT, GATE_INTERRUPTED)],
    ids=["TERM-143", "INT-130"],
)
def test_signal_mid_bench_stops_bench_and_postgres(
    fake_bin: Path, gate_signal: signal.Signals, gate_exit: int
) -> None:
    pid_file = fake_bin / "bench.pid"
    environment = gate_environment(
        fake_bin, BENCH_PASSED, {BENCH_PID_FILE_VAR: str(pid_file)}
    )
    gate = subprocess.Popen(
        ["bash", str(BENCH_GATE), ONE_ROUND],
        env=environment,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    bench_pid: int | None = None
    try:
        bench_pid = wait_for_bench_pid(pid_file)
        os.kill(gate.pid, gate_signal)

        assert gate.wait(timeout=SIGNAL_EXIT_TIMEOUT_S) == gate_exit
        calls = docker_calls(fake_bin)
        assert REMOVE_BENCH_POSTGRES in calls[bench_postgres_run_index(calls) + 1 :]
        with pytest.raises(ProcessLookupError):
            os.kill(bench_pid, 0)
    finally:
        gate.kill()
        gate.wait()
        if bench_pid is not None:
            with contextlib.suppress(ProcessLookupError):
                os.kill(bench_pid, signal.SIGKILL)


def test_each_bench_runs_with_a_kill_after_grace(fake_bin: Path) -> None:
    gate = run_gate(fake_bin, BENCH_PASSED)

    assert gate.returncode == GATE_PASSED, gate.stderr
    timeouts = (fake_bin / TIMEOUT_LOG).read_text(encoding="utf-8").splitlines()
    bench_timeouts = [argv for argv in timeouts if is_bench(argv)]
    assert len(bench_timeouts) == BENCHES_PER_ROUND
    assert all(argv.startswith(BENCH_TIMEOUT_WITH_GRACE) for argv in bench_timeouts)
