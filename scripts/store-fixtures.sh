#!/usr/bin/env bash
set -euo pipefail

readonly DEFAULT_PG_CONTAINER="hawser-agents-pg"
readonly PG_CONTAINER_PORT="5432/tcp"
readonly SERVER_DSN_ENV="HAWSER_AGENTS_STORE_FIXTURES_SERVER_DSN"
readonly STORE_DSN_ENV="HAWSER_AGENTS_STORE_FIXTURES_DSN"
readonly CALL_TIMEOUT_S=60
readonly BUILD_TIMEOUT_S=600
readonly REQUIRED_COMMANDS=(docker timeout uv)

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly repo_root
readonly python_sdk="$repo_root/sdk/python"
readonly database="hawser_agents_store_fixtures_$$"

source "$repo_root/scripts/require-commands.sh"

usage() {
    printf 'usage: %s SCHEMA_VERSION [POSTGRES_CONTAINER]\n' "$0" >&2
    exit 2
}

(($# >= 1 && $# <= 2)) || usage
[[ "$1" =~ ^[1-9][0-9]*$ ]] || usage
readonly schema_version="$1"
readonly container="${2:-$DEFAULT_PG_CONTAINER}"
readonly fixtures="$repo_root/conformance/stores/v$schema_version"

if [[ -e "$fixtures" ]]; then
    printf 'store-fixtures: %s exists; fixtures of a released schema version are frozen\n' \
        "$fixtures" >&2
    exit 1
fi
require_commands "${REQUIRED_COMMANDS[@]}"

published="$(docker port "$container" "$PG_CONTAINER_PORT" | head -n 1)"
if [[ -z "$published" ]]; then
    printf 'store-fixtures: container %s publishes no %s\n' "$container" "$PG_CONTAINER_PORT" >&2
    exit 1
fi
export "$SERVER_DSN_ENV=postgresql://postgres@$published/postgres"
export "$STORE_DSN_ENV=postgresql://postgres@$published/$database"

on_server() {
    timeout "$CALL_TIMEOUT_S" uv run --locked --directory "$python_sdk" \
        python "$repo_root/scripts/pg_database.py" --server-env "$SERVER_DSN_ENV" "$@"
}

remove_scratch() {
    rm -rf "$scratch"
    on_server drop "$database" ||
        printf 'store-fixtures: could not drop database %s\n' "$database" >&2
}

write_stores() {
    timeout "$BUILD_TIMEOUT_S" uv sync --locked --directory "$python_sdk" \
        --reinstall-package hawser-agents
    PYTHONPATH="$python_sdk/tests" timeout "$BUILD_TIMEOUT_S" \
        uv run --locked --directory "$python_sdk" \
        python "$repo_root/scripts/store_fixtures.py" \
        --schema-version "$schema_version" \
        --sqlite "$scratch/sqlite.db" \
        --postgres-env "$STORE_DSN_ENV"
}

dump_postgres_store() {
    timeout "$CALL_TIMEOUT_S" docker exec "$container" \
        pg_dump --no-owner --no-privileges --inserts -U postgres -d "$database" |
        grep -v -E '^\\(un)?restrict ' >"$scratch/postgres.sql"
}

scratch="$(mktemp -d "${TMPDIR:-/tmp}/hawser-agents-store-fixtures.XXXXXX")"
readonly scratch
trap remove_scratch EXIT

on_server create "$database"
write_stores
dump_postgres_store

mkdir -p "$fixtures"
cp "$scratch/sqlite.db" "$scratch/postgres.sql" "$fixtures/"
printf 'wrote store fixtures to %s\n' "$fixtures"
