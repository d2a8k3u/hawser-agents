#!/usr/bin/env bash

require_commands() {
    local missing=() command
    for command in "$@"; do
        command -v "$command" >/dev/null 2>&1 || missing+=("$command")
    done
    if ((${#missing[@]} > 0)); then
        printf '%s: missing required commands: %s\n' "$(basename "$0")" "${missing[*]}" >&2
        exit 2
    fi
}
