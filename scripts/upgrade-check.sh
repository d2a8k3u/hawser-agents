#!/usr/bin/env bash
set -euo pipefail

readonly ALL_STEPS="lock rust py ts sqlite pg"
readonly STORE_FIXTURES="v1"
readonly MIGRATORS="py ts"
readonly MIGRATED_DSN_ENV="HAWSER_AGENTS_UPGRADE_CHECK_DSN"
readonly CALL_TIMEOUT_S=60
readonly SUITE_TIMEOUT_S=600
readonly FAILURE_TAIL_LINES=40
readonly REQUIRED_COMMANDS=(timeout jq shasum cargo uv node npm)

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly repo_root
readonly python_sdk="$repo_root/sdk/python"
readonly typescript_sdk="$repo_root/sdk/typescript"
readonly golden_lock="$repo_root/conformance/golden-lock.txt"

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

golden_files() {
    cd "$repo_root"
    find conformance -path '*/golden/*.jsonl' -type f | LC_ALL=C sort
}

current_lock_lines() {
    local golden version digest
    while IFS= read -r golden; do
        if ! version="$(head -n 1 "$repo_root/$golden" |
            jq -e '.v | select(type == "number")' 2>/dev/null)"; then
            printf 'golden %s: first line is not JSON with a numeric "v"\n' "$golden" >&2
            return 1
        fi
        digest="$(shasum -a 256 "$repo_root/$golden")"
        printf '%s %s %s\n' "$version" "${digest%% *}" "$golden"
    done < <(golden_files)
}

step_lock() {
    if [[ ! -f "$golden_lock" ]]; then
        printf '%s is missing\n' "$golden_lock"
        return 1
    fi
    current_lock_lines >"$scratch/golden-lock.current"
    awk '
        FILENAME == ARGV[1] {
            if (NF != 3 || $1 !~ /^[0-9]+$/ || $2 !~ /^[0-9a-f]+$/ || length($2) != 64) {
                printf "golden-lock.txt line %d is not \"VERSION SHA256 PATH\": %s\n", FNR, $0
                failed = 1
            }
            locked[$3] = $1 " " $2
            next
        }
        {
            seen[$3] = 1
            if (!($3 in locked)) {
                printf "golden %s is not in golden-lock.txt; add the line: %s\n", $3, $0
                failed = 1
            } else if (locked[$3] != $1 " " $2) {
                printf "golden %s changed: locked %s, found %s\n", $3, locked[$3], $1 " " $2
                failed = 1
            }
        }
        END {
            for (path in locked) {
                if (!(path in seen)) {
                    printf "golden %s is locked but missing\n", path
                    failed = 1
                }
            }
            exit failed
        }
    ' "$golden_lock" "$scratch/golden-lock.current"
}

step_rust() {
    cd "$repo_root"
    timeout "$SUITE_TIMEOUT_S" cargo test --locked -p hawser-agents-host-rust \
        --test replay_prefix --test conformance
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

check_fixture_runs() {
    local fixture="$1"
    shift
    PYTHONPATH="$python_sdk/tests" timeout "$CALL_TIMEOUT_S" \
        uv run --locked --directory "$python_sdk" \
        python "$repo_root/scripts/upgrade_check_stores.py" "$fixture" "$@"
}

step_sqlite() {
    build_python_sdk
    build_typescript_sdk
    local fixture migrator copy
    for fixture in $STORE_FIXTURES; do
        for migrator in $MIGRATORS; do
            copy="$scratch/$fixture-$migrator.db"
            cp "$repo_root/conformance/stores/$fixture/sqlite.db" "$copy"
            migrate_store "$migrator" --sqlite "$copy"
            check_fixture_runs "$fixture" --sqlite "$copy"
            printf '%s sqlite fixture migrated by %s: ok\n' "$fixture" "$migrator"
        done
    done
}

on_server() {
    timeout "$CALL_TIMEOUT_S" uv run --locked --directory "$python_sdk" \
        python "$repo_root/scripts/pg_database.py" --server-env "$pg_dsn_env" "$@"
}

upgrade_database() {
    printf 'hawser_agents_upgrade_check_%s_%s_%s' "$1" "$2" "$$"
}

drop_upgrade_databases() {
    local fixture migrator failed=0
    for fixture in $STORE_FIXTURES; do
        for migrator in $MIGRATORS; do
            on_server drop "$(upgrade_database "$fixture" "$migrator")" || failed=1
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
    local fixture migrator database
    for fixture in $STORE_FIXTURES; do
        for migrator in $MIGRATORS; do
            database="$(upgrade_database "$fixture" "$migrator")"
            on_server create "$database" --load "$repo_root/conformance/stores/$fixture/postgres.sql"
            export "$MIGRATED_DSN_ENV=${server_dsn%/*}/$database"
            migrate_store "$migrator" --postgres-env "$MIGRATED_DSN_ENV"
            check_fixture_runs "$fixture" --postgres-env "$MIGRATED_DSN_ENV"
            on_server drop "$database"
            printf '%s postgres fixture migrated by %s: ok\n' "$fixture" "$migrator"
        done
    done
}

run_named_step() {
    case "$1" in
        lock) step_lock ;;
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
