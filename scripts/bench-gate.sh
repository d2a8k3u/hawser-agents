#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly REPO_ROOT
readonly PY_SDK="$REPO_ROOT/sdk/python"
readonly TS_SDK="$REPO_ROOT/sdk/typescript"
readonly PG_TEST="$REPO_ROOT/scripts/pg-test.sh"
readonly BENCH_POSTGRES="hawser-agents-pg-bench"

readonly DEFAULT_ROUNDS=3
readonly BUILD_TIMEOUT_S=1800
readonly BENCH_TIMEOUT_S=600
readonly BENCH_KILL_AFTER_S=10
readonly DOCKER_TIMEOUT_S=60
readonly PG_START_TIMEOUT_S=180
readonly IDLE_FOREIGN_CPU_PCT_MAX=50
readonly IDLE_LOAD_PER_CPU_MAX=0.2
readonly HOST_LOAD_ABOVE_LIMIT=1
readonly ATTEMPTS_PER_ROUND=3
readonly OWN_CONTAINER_PREFIX="hawser-agents"
readonly LOAD_MEASUREMENTS="append_latency,append_throughput"

readonly BENCH_OVER_BUDGET=3
readonly REQUIRED_COMMANDS=(timeout docker cargo uv npm node awk getconf)

readonly EXIT_OVER_BUDGET=1
readonly EXIT_INVALID_CONFIGURATION=2
readonly EXIT_NOT_IDLE=3
readonly EXIT_BENCH_ERROR=4

round_failed=0
round_idle=1
bench_pid=""

source "$REPO_ROOT/scripts/require-commands.sh"

usage_error() {
    printf 'bench-gate: %s\n' "$1" >&2
    exit "$EXIT_INVALID_CONFIGURATION"
}

load_average() {
    sysctl -n vm.loadavg 2>/dev/null || cat /proc/loadavg
}

foreign_container_cpu_pct() {
    timeout "$DOCKER_TIMEOUT_S" docker stats --no-stream --format '{{.Name}}	{{.CPUPerc}}' |
        awk -F'\t' -v own="$OWN_CONTAINER_PREFIX" \
            'index($1, own) != 1 { sub(/%$/, "", $2); total += $2 } END { printf "%.1f\n", total }'
}

docker_stats_failed() {
    printf 'bench-gate: docker stats failed (%s); no idle verdict\n' "$1" >&2
    exit "$EXIT_BENCH_ERROR"
}

check_idle() {
    local label="$1" cpu_pct
    cpu_pct="$(foreign_container_cpu_pct)" || docker_stats_failed "$label"
    printf 'foreign container cpu %s: %s%%\n' "$label" "$cpu_pct"
    if ! awk -v pct="$cpu_pct" -v max="$IDLE_FOREIGN_CPU_PCT_MAX" 'BEGIN { exit !(pct <= max) }'; then
        round_idle=0
    fi
}

one_minute_load_average() {
    load_average | awk '{ for (i = 1; i <= NF; i++) if ($i ~ /^[0-9]+(\.[0-9]+)?$/) { print $i; exit } }'
}

host_load_unreadable() {
    printf 'bench-gate: cannot read the host load per cpu\n' >&2
    exit "$EXIT_INVALID_CONFIGURATION"
}

check_host_load() {
    local load cpus verdict=0
    load="$(one_minute_load_average)" || load=""
    cpus="$(getconf _NPROCESSORS_ONLN)" || cpus=""
    [[ -n "$load" && "$cpus" =~ ^[1-9][0-9]*$ ]] || host_load_unreadable
    awk -v host_load="$load" -v cpus="$cpus" -v per_cpu_max="$IDLE_LOAD_PER_CPU_MAX" 'BEGIN {
        limit = per_cpu_max * cpus
        print "host load before python load: " host_load " (max " limit " for " cpus " cpus)"
        exit !(host_load <= limit)
    }' || verdict=$?
    case "$verdict" in
        0) ;;
        "$HOST_LOAD_ABOVE_LIMIT") round_idle=0 ;;
        *) host_load_unreadable ;;
    esac
}

run_bench() {
    local label="$1" dir="$2" status=0
    shift 2
    (cd "$dir" && exec timeout -k "$BENCH_KILL_AFTER_S" "$BENCH_TIMEOUT_S" "$@") &
    bench_pid=$!
    wait "$bench_pid" || status=$?
    bench_pid=""
    printf 'bench %s exit %s\n' "$label" "$status"
    case "$status" in
        0) ;;
        "$BENCH_OVER_BUDGET") round_failed=1 ;;
        *)
            printf 'bench-gate: bench %s failed with exit %s; no budget verdict\n' "$label" "$status" >&2
            exit "$EXIT_BENCH_ERROR"
            ;;
    esac
}

build_artefacts() {
    (cd "$REPO_ROOT" && timeout "$BUILD_TIMEOUT_S" cargo build --release -p hawser-agents-host-rust --bin bench)
    (cd "$PY_SDK" && timeout "$BUILD_TIMEOUT_S" uv sync --reinstall-package hawser-agents)
    (cd "$TS_SDK" && timeout "$BUILD_TIMEOUT_S" npm run build:native)
}

stop_bench_postgres() {
    if ! timeout "$DOCKER_TIMEOUT_S" "$PG_TEST" down "$BENCH_POSTGRES"; then
        printf 'bench-gate: could not remove %s; run scripts/pg-test.sh down %s\n' \
            "$BENCH_POSTGRES" "$BENCH_POSTGRES" >&2
    fi
}

stop_bench_and_exit() {
    local signal_exit="$1"
    if [[ "$bench_pid" =~ ^[1-9][0-9]*$ ]] && kill -TERM "$bench_pid"; then
        wait "$bench_pid" || true
    fi
    exit "$signal_exit"
}

start_bench_postgres() {
    local dsn
    trap stop_bench_postgres EXIT
    trap 'stop_bench_and_exit 130' INT
    trap 'stop_bench_and_exit 143' TERM
    if ! dsn="$(timeout "$PG_START_TIMEOUT_S" "$PG_TEST" bench-up)"; then
        printf 'bench-gate: bench postgres did not start\n' >&2
        exit "$EXIT_BENCH_ERROR"
    fi
    export HAWSER_AGENTS_PG_DSN="$dsn"
    printf 'bench postgres %s fsync=off tmpfs\n' "$dsn"
}

run_round() {
    local round="$1" attempt="$2"
    round_failed=0
    round_idle=1
    printf '== round %s attempt %s loadavg %s\n' "$round" "$attempt" "$(load_average)"
    check_idle "before benches"
    run_bench rust "$REPO_ROOT" cargo run --release -p hawser-agents-host-rust --bin bench
    run_bench python "$PY_SDK" uv run --no-sync python bench.py
    run_bench typescript "$TS_SDK" node bench.ts
    check_idle "before python load"
    check_host_load
    run_bench python-load "$PY_SDK" uv run --no-sync python bench_sdk.py --only "$LOAD_MEASUREMENTS"
    check_idle "between loads"
    run_bench typescript-load "$TS_SDK" node --expose-gc bench-sdk.ts --only "$LOAD_MEASUREMENTS"
    check_idle "after typescript load"
}

round_verdict() {
    if ((!round_idle)); then
        echo not-idle
    elif ((round_failed)); then
        echo over-budget
    else
        echo pass
    fi
}

main() {
    local rounds="${1:-$DEFAULT_ROUNDS}" gate_failed=0 gate_not_idle=0 round attempt verdict
    [[ "$rounds" =~ ^[1-9][0-9]*$ ]] || usage_error "rounds must be a positive integer, got '$rounds'"
    require_commands "${REQUIRED_COMMANDS[@]}"
    build_artefacts
    start_bench_postgres
    for ((round = 1; round <= rounds; round++)); do
        for ((attempt = 1; attempt <= ATTEMPTS_PER_ROUND; attempt++)); do
            run_round "$round" "$attempt"
            if ((round_idle)); then
                break
            fi
            printf 'round %s attempt %s void: foreign containers above %s%% cpu or host load above %s per cpu\n' \
                "$round" "$attempt" "$IDLE_FOREIGN_CPU_PCT_MAX" "$IDLE_LOAD_PER_CPU_MAX"
        done
        verdict="$(round_verdict)"
        printf '== round %s %s\n' "$round" "$verdict"
        case "$verdict" in
            not-idle) gate_not_idle=1 ;;
            over-budget) gate_failed=1 ;;
        esac
    done
    if ((gate_failed)); then
        printf 'bench-gate: over budget\n' >&2
        exit "$EXIT_OVER_BUDGET"
    fi
    if ((gate_not_idle)); then
        printf 'bench-gate: no idle attempt in some round\n' >&2
        exit "$EXIT_NOT_IDLE"
    fi
    printf 'bench-gate: pass\n'
}

main "$@"
