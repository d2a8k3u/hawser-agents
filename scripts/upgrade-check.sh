#!/usr/bin/env bash
set -euo pipefail

readonly ALL_STEPS="rust py ts sqlite pg"
readonly STORE_FIXTURES="v1 v2 drift"
readonly MIGRATORS="py ts"
readonly TS_CHECKED_FIXTURES="drift"
readonly MIGRATED_DSN_ENV="HAWSER_AGENTS_UPGRADE_CHECK_DSN"
readonly CALL_TIMEOUT_S=60
readonly SUITE_TIMEOUT_S=600
readonly FAILURE_TAIL_LINES=40
readonly REQUIRED_COMMANDS=(timeout cargo uv node npm)

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly repo_root
readonly python_sdk="$repo_root/sdk/python"
readonly typescript_sdk="$repo_root/sdk/typescript"

source "$repo_root/scripts/require-commands.sh"

usage() {
    printf 'usage: %s [--pg-dsn-env VAR] [--steps %s]\n' "$0" "${ALL_STEPS// /,}" >&2
    exit 2
}

is_known_step() {
    case " $ALL_STEPS " in
        *" $1 "*) return 0 ;;
        *) return 1 ;;
    esac
}

pg_dsn_env=""
steps="$ALL_STEPS"
while (($# > 0)); do
    case "$1" in
        --pg-dsn-env)
            (($# >= 2)) || usage
            [[ "$2" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || usage
            pg_dsn_env="$2"
            shift 2
            ;;
        --steps)
            (($# >= 2)) || usage
            steps="${2//,/ }"
            shift 2
            ;;
        *) usage ;;
    esac
done
[[ -n "${steps// /}" ]] || usage
for step in $steps; do
    is_known_step "$step" || usage
done
readonly pg_dsn_env steps
require_commands "${REQUIRED_COMMANDS[@]}"

scratch="$(mktemp -d "${TMPDIR:-/tmp}/hawser-agents-upgrade-check.XXXXXX")"
readonly scratch
readonly upgrade_databases_created="$scratch/upgrade-databases.created"

step_rust() {
    cd "$repo_root"
    timeout "$SUITE_TIMEOUT_S" cargo test --locked -p hawser-agents-host-rust \
        --test golden_lock --test replay_prefix --test conformance \
        --test replay_drift --test replay_adopt
}

build_python_sdk() {
    local built="$scratch/python-sdk.built"
    [[ -e "$built" ]] && return 0
    timeout "$SUITE_TIMEOUT_S" uv sync --locked --directory "$python_sdk" \
        --reinstall-package hawser-agents
    touch "$built"
}

build_typescript_sdk() {
    local built="$scratch/typescript-sdk.built"
    [[ -e "$built" ]] && return 0
    cd "$typescript_sdk"
    timeout "$SUITE_TIMEOUT_S" npm run build:native
    timeout "$SUITE_TIMEOUT_S" npm run build
    touch "$built"
}

step_py() {
    build_python_sdk
    cd "$python_sdk"
    timeout "$SUITE_TIMEOUT_S" uv run --locked pytest -q tests/test_conformance.py
}

step_ts() {
    build_typescript_sdk
    cd "$typescript_sdk"
    timeout "$SUITE_TIMEOUT_S" node --test test/conformance.test.ts
}

migrate_store() {
    local migrator="$1"
    shift
    case "$migrator" in
        py)
            timeout "$CALL_TIMEOUT_S" uv run --locked --directory "$python_sdk" \
                hawser-agents-migrate "$@"
            ;;
        ts) timeout "$CALL_TIMEOUT_S" node "$typescript_sdk/dist/migrate.js" "$@" ;;
    esac
}

checkers_of() {
    case " $TS_CHECKED_FIXTURES " in
        *" $1 "*) printf 'py ts' ;;
        *) printf 'py' ;;
    esac
}

check_fixture_runs() {
    local checker="$1" fixture="$2"
    shift 2
    case "$checker" in
        py)
            PYTHONPATH="$python_sdk:$python_sdk/tests" timeout "$CALL_TIMEOUT_S" \
                uv run --locked --directory "$python_sdk" \
                python "$repo_root/scripts/upgrade_check_stores.py" "$fixture" "$@"
            ;;
        ts)
            timeout "$CALL_TIMEOUT_S" \
                node "$typescript_sdk/test/upgrade-check-stores.ts" "$fixture" "$@"
            ;;
    esac
}

step_sqlite() {
    build_python_sdk
    build_typescript_sdk
    local fixture migrator checker copy
    for fixture in $STORE_FIXTURES; do
        for migrator in $MIGRATORS; do
            for checker in $(checkers_of "$fixture"); do
                copy="$scratch/$fixture-$migrator-$checker.db"
                cp "$repo_root/conformance/stores/$fixture/sqlite.db" "$copy"
                migrate_store "$migrator" --sqlite "$copy"
                check_fixture_runs "$checker" "$fixture" --sqlite "$copy"
            done
            printf '%s sqlite fixture migrated by %s: ok\n' "$fixture" "$migrator"
        done
    done
}

on_server() {
    timeout "$CALL_TIMEOUT_S" uv run --locked --directory "$python_sdk" \
        python "$repo_root/scripts/pg_database.py" --server-env "$pg_dsn_env" "$@"
}

upgrade_database() {
    printf 'hawser_agents_upgrade_check_%s_%s_%s_%s' "$1" "$2" "$3" "$$"
}

drop_upgrade_databases() {
    local fixture migrator checker failed=0
    for fixture in $STORE_FIXTURES; do
        for migrator in $MIGRATORS; do
            for checker in $(checkers_of "$fixture"); do
                on_server drop "$(upgrade_database "$fixture" "$migrator" "$checker")" ||
                    failed=1
            done
        done
    done
    return "$failed"
}

step_pg() {
    if [[ -z "$pg_dsn_env" ]]; then
        printf 'the pg step needs --pg-dsn-env VAR\n'
        return 1
    fi
    local server_dsn="${!pg_dsn_env:-}"
    if [[ ! "$server_dsn" =~ ^postgres(ql)?://[^?]*/[^/?]+$ ]]; then
        printf '%s must hold a postgres DSN that ends in /DATABASE, without parameters\n' \
            "$pg_dsn_env"
        return 1
    fi
    build_python_sdk
    build_typescript_sdk
    touch "$upgrade_databases_created"
    local fixture migrator checker database
    for fixture in $STORE_FIXTURES; do
        for migrator in $MIGRATORS; do
            for checker in $(checkers_of "$fixture"); do
                database="$(upgrade_database "$fixture" "$migrator" "$checker")"
                on_server create "$database" \
                    --load "$repo_root/conformance/stores/$fixture/postgres.sql"
                export "$MIGRATED_DSN_ENV=${server_dsn%/*}/$database"
                migrate_store "$migrator" --postgres-env "$MIGRATED_DSN_ENV"
                check_fixture_runs "$checker" "$fixture" --postgres-env "$MIGRATED_DSN_ENV"
                on_server drop "$database"
            done
            printf '%s postgres fixture migrated by %s: ok\n' "$fixture" "$migrator"
        done
    done
}

run_named_step() {
    case "$1" in
        rust) step_rust ;;
        py) step_py ;;
        ts) step_ts ;;
        sqlite) step_sqlite ;;
        pg) step_pg ;;
    esac
}

remove_scratch() {
    local databases_created=0
    if [[ -e "$upgrade_databases_created" ]]; then
        databases_created=1
    fi
    rm -rf "$scratch"
    if ((databases_created)) && ! drop_upgrade_databases; then
        printf 'upgrade-check cleanup: could not drop every upgrade database\n' >&2
    fi
}

trap remove_scratch EXIT
failed=0

run_step() {
    local step="$1"
    local log="$scratch/$step.log"
    local status
    set +e
    (
        set -e
        run_named_step "$step"
    ) >"$log" 2>&1
    status=$?
    set -e
    if ((status == 0)); then
        printf 'upgrade-check %s: ok\n' "$step"
        return 0
    fi
    tail -n "$FAILURE_TAIL_LINES" "$log" >&2
    printf 'upgrade-check %s: FAIL (exit %s)\n' "$step" "$status"
    failed=1
}

for step in $steps; do
    run_step "$step"
done
if ((failed != 0)); then
    exit 1
fi
