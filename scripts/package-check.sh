#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly REPO_ROOT
readonly PY_SDK="$REPO_ROOT/sdk/python"
readonly TS_SDK="$REPO_ROOT/sdk/typescript"
readonly EXAMPLES="$REPO_ROOT/examples"
readonly FAKE_PROVIDER="$TS_SDK/test/fake-provider.ts"
readonly LICENSE_FILE="LICENSE"
readonly NOTICES_FILE="THIRD_PARTY_NOTICES"

readonly BUILD_TIMEOUT_S=900
readonly INSTALL_TIMEOUT_S=300
readonly EXAMPLE_TIMEOUT_S=60
readonly PROVIDER_LIFETIME_S=600
readonly PROVIDER_START_TIMEOUT_S=10
readonly PROVIDER_POLL_S=0.1

readonly EXPECTED_LICENSE="License-Expression: Apache-2.0"
readonly EXPECTED_REQUIRES_PYTHON="Requires-Python: >=3.11"
readonly EXPECTED_NODE_ENGINE=">=24.20"
readonly FINAL_TEXT="Our customers are Ada Lovelace and Grace Hopper."
readonly DUMMY_API_KEY="sk-package-check"
readonly REQUIRED_COMMANDS=(timeout uv npm node unzip tar cmp)

source "$REPO_ROOT/scripts/require-commands.sh"
require_commands "${REQUIRED_COMMANDS[@]}"

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/hawser-agents-package-check.XXXXXX")"
provider_pid=""
provider_port=""

cleanup() {
    if [[ -n "$provider_pid" ]]; then
        kill "$provider_pid" 2>/dev/null || true
        wait "$provider_pid" 2>/dev/null || true
    fi
    rm -rf "$work_dir"
}
trap cleanup EXIT

fail() {
    printf 'package-check: %s\n' "$1" >&2
    exit 1
}

single_file() {
    local dir="$1" name="$2" file
    local matches=()
    while IFS= read -r file; do
        matches+=("$file")
    done < <(find "$dir" -maxdepth 1 -type f -name "$name")
    ((${#matches[@]} == 1)) || fail "expected one $name in $dir, found ${#matches[@]}"
    printf '%s\n' "${matches[0]}"
}

assert_line() {
    local text="$1" expected="$2" source="$3"
    grep -Fxq -- "$expected" <<<"$text" || fail "$source lacks '$expected'"
    printf 'ok %s: %s\n' "$source" "$expected"
}

check_copies() {
    local name="$1" dir copy
    shift
    for dir in "$@"; do
        copy="${dir%/}/$name"
        cmp -s "$REPO_ROOT/$name" "$copy" || fail "$copy differs from $REPO_ROOT/$name"
        printf 'ok copy: %s\n' "${copy#"$REPO_ROOT"/}"
    done
}

check_packed() {
    local label="$1" name="$2"
    shift 2
    "$@" | cmp -s "$REPO_ROOT/$name" - || fail "$label does not carry $name"
    printf 'ok %s carries %s\n' "$label" "$name"
}

build_wheel() {
    (cd "$PY_SDK" && timeout "$BUILD_TIMEOUT_S" uv build --wheel --out-dir "$work_dir/wheel") >&2
    single_file "$work_dir/wheel" "hawser_agents-*-abi3-*.whl"
}

build_tarball() {
    mkdir "$work_dir/npm-main"
    (
        cd "$TS_SDK"
        timeout "$BUILD_TIMEOUT_S" npm run build:native
        timeout "$BUILD_TIMEOUT_S" npm run build
        timeout "$BUILD_TIMEOUT_S" npm pack --pack-destination "$work_dir/npm-main"
    ) >&2
    single_file "$work_dir/npm-main" "hawser-agents-*.tgz"
}

build_platform_tarball() {
    local binary platform package="$work_dir/npm-platform"
    binary="$(single_file "$TS_SDK/native" "hawser_agents_native.*.node")"
    platform="${binary##*/hawser_agents_native.}"
    platform="${platform%.node}"
    cp -R "$TS_SDK/npm/$platform" "$package"
    cp "$binary" "$package/"
    (cd "$package" && timeout "$BUILD_TIMEOUT_S" npm pack --pack-destination "$package") >&2
    single_file "$package" "hawser-agents-$platform-*.tgz"
}

check_main_tarball_has_no_binary() {
    local tarball="$1"
    if tar -tzf "$tarball" | grep -q '\.node$'; then
        fail "the main npm tarball ships a native binary; it belongs in the platform package"
    fi
    printf 'ok main npm tarball has no native binary\n'
}

check_wheel_metadata() {
    local wheel="$1" metadata
    metadata="$(timeout "$INSTALL_TIMEOUT_S" unzip -p "$wheel" 'hawser_agents-*.dist-info/METADATA')"
    printf 'ok wheel tag abi3: %s\n' "$(basename "$wheel")"
    assert_line "$metadata" "$EXPECTED_LICENSE" "wheel METADATA"
    assert_line "$metadata" "$EXPECTED_REQUIRES_PYTHON" "wheel METADATA"
}

install_wheel() {
    local wheel="$1"
    timeout "$INSTALL_TIMEOUT_S" uv venv --quiet --python 3.11 "$work_dir/venv"
    timeout "$INSTALL_TIMEOUT_S" uv pip install --quiet --python "$work_dir/venv/bin/python" "$wheel"
}

install_tarballs() {
    local app="$work_dir/ts-app" engine
    mkdir "$app"
    (
        cd "$app"
        timeout "$INSTALL_TIMEOUT_S" npm init -y >/dev/null
        timeout "$INSTALL_TIMEOUT_S" npm pkg set type=module
        timeout "$INSTALL_TIMEOUT_S" npm install --no-audit --no-fund --silent "$@"
    )
    cp "$EXAMPLES/typescript/quickstart.ts" "$app/"
    engine="$(timeout "$EXAMPLE_TIMEOUT_S" node -p 'require(process.argv[1]).engines.node' \
        "$app/node_modules/hawser-agents/package.json")"
    [[ "$engine" == "$EXPECTED_NODE_ENGINE" ]] ||
        fail "packed package.json engines.node is '$engine', expected '$EXPECTED_NODE_ENGINE'"
    printf 'ok packed package.json engines.node: %s\n' "$engine"
}

start_fake_provider() {
    local script="$work_dir/script.json" log="$work_dir/provider.log" deadline line
    printf '{"steps":[[{"name":"search_database","arguments":{"query":"customers"}}]],"final":"%s","usage":{"input_tokens":10,"output_tokens":5}}\n' \
        "$FINAL_TEXT" >"$script"
    timeout "$PROVIDER_LIFETIME_S" node "$FAKE_PROVIDER" serve --port 0 --script "$script" >"$log" 2>&1 &
    provider_pid=$!
    deadline=$((SECONDS + PROVIDER_START_TIMEOUT_S))
    until line="$(grep -m1 '^listening ' "$log")"; do
        kill -0 "$provider_pid" 2>/dev/null || fail "fake provider exited: $(cat "$log")"
        ((SECONDS < deadline)) || fail "fake provider not listening after ${PROVIDER_START_TIMEOUT_S}s"
        sleep "$PROVIDER_POLL_S"
    done
    provider_port="${line#listening }"
}

run_example() {
    local label="$1" dir="$2" output
    shift 2
    output="$(
        cd "$dir" &&
            OPENAI_BASE_URL="http://127.0.0.1:$provider_port" OPENAI_API_KEY="$DUMMY_API_KEY" \
                timeout "$EXAMPLE_TIMEOUT_S" "$@"
    )" || fail "$label example failed"
    printf '%s example output: %s\n' "$label" "$output"
    [[ "$output" == "$FINAL_TEXT" ]] || fail "$label example printed '$output', expected '$FINAL_TEXT'"
}

main() {
    local wheel tarball platform_tarball name
    check_copies "$LICENSE_FILE" "$PY_SDK" "$TS_SDK" "$TS_SDK"/npm/*/
    check_copies "$NOTICES_FILE" "$PY_SDK" "$TS_SDK"/npm/*/
    wheel="$(set -e; build_wheel)"
    tarball="$(set -e; build_tarball)"
    platform_tarball="$(set -e; build_platform_tarball)"
    check_wheel_metadata "$wheel"
    for name in "$LICENSE_FILE" "$NOTICES_FILE"; do
        check_packed wheel "$name" unzip -p "$wheel" "hawser_agents-*.dist-info/licenses/$name"
        check_packed "npm platform tarball" "$name" tar -xOzf "$platform_tarball" "package/$name"
    done
    check_packed "npm tarball" "$LICENSE_FILE" tar -xOzf "$tarball" "package/$LICENSE_FILE"
    check_main_tarball_has_no_binary "$tarball"
    install_wheel "$wheel"
    install_tarballs "$tarball" "$platform_tarball"
    start_fake_provider
    run_example python "$work_dir" "$work_dir/venv/bin/python" -I "$EXAMPLES/python/quickstart.py"
    run_example typescript "$work_dir/ts-app" node quickstart.ts
    printf 'package-check: ok\n'
}

main "$@"
