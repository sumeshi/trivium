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

if ! oversized=$(find "${required_directories[@]}" -type f -name '*.rs' -exec awk -v limit="$limit" '
    FNR > limit { lines[FILENAME] = FNR }
    END {
        for (file in lines)
            printf "%s: %d (limit %d)\n", file, lines[file], limit
    }
' {} + | sort); then
    printf 'Failed to enumerate Rust source files or count lines\n' >&2
    exit 1
fi

if [[ -n "$oversized" ]]; then
    printf '%s\n' "$oversized" >&2
    exit 1
fi
