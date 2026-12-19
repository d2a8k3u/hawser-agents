#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
allowlist="$root/crates/hawser-agents-core/deps-allowlist.txt"

tree="$(cargo tree --manifest-path "$root/Cargo.toml" -p hawser-agents-core -e normal --prefix none --format '{p}')"
dependencies="$(printf '%s\n' "$tree" | awk '$1 != "hawser-agents-core" { print $1 }' | LC_ALL=C sort -u)"
allowed="$(LC_ALL=C sort -u "$allowlist")"
unexpected="$(LC_ALL=C comm -23 <(printf '%s\n' "$dependencies") <(printf '%s\n' "$allowed"))"

if [[ -n "$unexpected" ]]; then
    printf 'hawser-agents-core depends on crates missing from %s:\n%s\n' "$allowlist" "$unexpected" >&2
    exit 1
fi
