#!/usr/bin/env bash
set -euo pipefail

limit=500
required_directories=(src-tauri/src crates/engine/src)

for directory in "${required_directories[@]}"; do
    if [[ ! -d "$directory" || ! -r "$directory" ]]; then
        printf 'Required Rust source directory is missing or unreadable: %s\n' "$directory" >&2
        exit 1
    fi
done

file_list=$(mktemp "${TMPDIR:-/tmp}/trivium-rust-size.XXXXXX")
trap 'rm -f -- "$file_list"' EXIT

if ! find "${required_directories[@]}" -type f -name '*.rs' -print0 | sort -z > "$file_list"; then
    printf 'Failed to enumerate Rust source files\n' >&2
    exit 1
fi

status=0
while IFS= read -r -d '' file; do
    lines=$(wc -l < "$file")
    if [ "$lines" -gt "$limit" ]; then
        printf '%s: %s (limit %s)\n' "$file" "$lines" "$limit" >&2
        status=1
    fi
done < "$file_list"

exit "$status"
