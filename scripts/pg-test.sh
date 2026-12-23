#!/usr/bin/env bash
set -euo pipefail

readonly DEFAULT_NAME="hawser-agents-pg"
readonly DEFAULT_PORT="55432"
readonly IMAGE_PREFIX="pgvector/pgvector:1.0.0-pg"
readonly DEFAULT_PG_MAJOR="17"
readonly BENCH_IMAGE="${IMAGE_PREFIX}17"
readonly READY_TIMEOUT_S=60
readonly HOST_ADDRESS="127.0.0.1"
readonly CONTAINER_PORT="5432/tcp"
readonly BENCH_NAME="hawser-agents-pg-bench"
readonly BENCH_PORT="55433"
readonly DATA_DIR="/var/lib/postgresql/data"

usage() {
    printf 'usage: %s up [name] [port] | bench-up | down [name]\n' "$0" >&2
    exit 2
}

container_state() {
    docker inspect --format '{{.State.Running}}' "$1" 2>/dev/null || true
}

container_image() {
    docker inspect --format '{{.Config.Image}}' "$1" 2>/dev/null || true
}

container_port_bindings() {
    docker inspect \
        --format "{{range (index .HostConfig.PortBindings \"$CONTAINER_PORT\")}}{{.HostIp}}:{{.HostPort}} {{end}}" \
        "$1" 2>/dev/null || true
}

selected_image() {
    local major="${HAWSER_AGENTS_PG_MAJOR:-$DEFAULT_PG_MAJOR}"
    case "$major" in
        15 | 16 | 17 | 18 | 19) printf '%s%s\n' "$IMAGE_PREFIX" "$major" ;;
        *)
            printf "HAWSER_AGENTS_PG_MAJOR must be one of 15 16 17 18 19, got '%s'\n" "$major" >&2
            exit 2
            ;;
    esac
}

remove_if_stale() {
    local name="$1" port="$2" wanted_image="$3"
    local image
    image="$(container_image "$name")"
    [[ -n "$image" ]] || return 0
    if [[ "$image" != "$wanted_image" || "$(container_port_bindings "$name")" != "$HOST_ADDRESS:$port " ]]; then
        docker rm -f "$name" >/dev/null
    fi
}

wait_until_ready() {
    local name="$1"
    local deadline=$((SECONDS + READY_TIMEOUT_S))
    until docker exec "$name" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do
        if ((SECONDS >= deadline)); then
            printf 'postgres in %s not ready after %ss\n' "$name" "$READY_TIMEOUT_S" >&2
            exit 1
        fi
        sleep 1
    done
}

print_dsn() {
    printf 'postgresql://postgres@%s:%s/postgres\n' "$HOST_ADDRESS" "$1"
}

up() {
    local name="${1:-$DEFAULT_NAME}"
    local port="${2:-$DEFAULT_PORT}"
    local image
    image="$(selected_image)"
    remove_if_stale "$name" "$port" "$image"
    case "$(container_state "$name")" in
        true) ;;
        false) docker start "$name" >/dev/null ;;
        *)
            docker run -d --name "$name" -p "$HOST_ADDRESS:$port:$CONTAINER_PORT" \
                -e POSTGRES_HOST_AUTH_METHOD=trust "$image" >/dev/null
            ;;
    esac
    wait_until_ready "$name"
    print_dsn "$port"
}

bench_up() {
    down "$BENCH_NAME"
    docker run -d --name "$BENCH_NAME" -p "$HOST_ADDRESS:$BENCH_PORT:$CONTAINER_PORT" \
        --tmpfs "$DATA_DIR" -e POSTGRES_HOST_AUTH_METHOD=trust "$BENCH_IMAGE" \
        postgres -c fsync=off >/dev/null
    wait_until_ready "$BENCH_NAME"
    print_dsn "$BENCH_PORT"
}

down() {
    local name="${1:-$DEFAULT_NAME}"
    if [[ -n "$(container_state "$name")" ]]; then
        docker rm -f "$name" >/dev/null
    fi
}

case "${1:-}" in
    up) up "${2:-}" "${3:-}" ;;
    bench-up) bench_up ;;
    down) down "${2:-}" ;;
    *) usage ;;
esac
