#!/usr/bin/env bash
# Refuse a Linux executable that needs a newer glibc than the release floor.
# Match the CortexKit core floor so `ck setup` can install on the same systems.
set -euo pipefail
floor=GLIBC_2.28
for executable in "$@"; do
    if ! versions=$(readelf -V "$executable"); then
        echo "::error::readelf failed to list symbol versions for $executable" >&2
        exit 1
    fi
    # A static executable can have no dynamic symbol versions even if readelf succeeds.
    needed=$(printf '%s\n' "$versions" | { grep -oE 'GLIBC_[0-9]+(\.[0-9]+)+' || true; } | sort -V | tail -1)
    [[ -n $needed ]] || { echo "::error::$executable lists no glibc symbol versions" >&2; exit 1; }
    if [[ $(printf '%s\n' "$needed" "$floor" | sort -V | tail -1) != "$floor" ]]; then
        echo "::error::$executable needs $needed; the release floor is $floor" >&2
        exit 1
    fi
    echo "$executable: needs $needed (floor $floor)"
done
