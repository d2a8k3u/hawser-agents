#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
schemas="${1:-$root/schemas}"
sums="SHA256SUMS"

cd "$schemas"

if ! shasum -a 256 --check --quiet --strict "$sums"; then
    printf 'schema files in %s do not match %s; bump schema_version for a schema change\n' "$schemas" "$sums" >&2
    exit 1
fi

shopt -s nullglob
present="$(printf '%s\n' *.json | LC_ALL=C sort)"
listed="$(awk '{ print $2 }' "$sums" | LC_ALL=C sort)"

if [[ "$present" != "$listed" ]]; then
    printf 'schema files in %s and the files listed in %s differ:\n' "$schemas" "$sums" >&2
    diff <(printf '%s\n' "$listed") <(printf '%s\n' "$present") >&2 || true
    exit 1
fi
