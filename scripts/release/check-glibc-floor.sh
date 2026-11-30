#!/usr/bin/env bash
# Refuse a Linux executable that needs a newer glibc than the release floor.
# The floor is glibc 2.34 (Debian bookworm, Ubuntu 22.04, RHEL 9), the same as
# the other CortexKit modules, so `ck setup` installs on those systems too.
set -euo pipefail
floor=GLIBC_2.34
for executable in "$@"; do
    # grep finds nothing in a static or non-ELF file; report that below rather than exit silently.
    needed=$(objdump -T "$executable" | { grep -o 'GLIBC_[0-9.]*' || true; } | sort -V | tail -1)
    [[ -n $needed ]] || { echo "::error::$executable lists no glibc symbol versions" >&2; exit 1; }
    if [[ $(printf '%s\n' "$needed" "$floor" | sort -V | tail -1) != "$floor" ]]; then
        echo "::error::$executable needs $needed; the release floor is $floor" >&2
        exit 1
    fi
    echo "$executable: needs $needed (floor $floor)"
done
