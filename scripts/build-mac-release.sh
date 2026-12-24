#!/usr/bin/env bash
# Builds the release programs for a Mac: ck-broca and broca-session, and ck-broca's line tables in
# a detached dSYM. Signs nothing.
#
# Usage: scripts/build-mac-release.sh <commit> <sha256 of Cargo.lock> [--features LIST] [--pack FILE]
#
# stage-release.sh runs it, by default on a macOS build server, so that the computer people work on
# isn't slowed down. The caller names the commit and the lock file, and the checkout here must be
# exactly those: the programs carry both names, and a deploy trusts them.
# With --pack, FILE gets the three outputs in one archive, small enough for the server to send back.
set -euo pipefail

usage() { echo "usage: $0 <commit> <sha256 of Cargo.lock> [--features LIST] [--pack FILE]" >&2; exit 2; }
[[ $# -ge 2 ]] || usage
rev=$1 lock=$2
shift 2
features="" pack=""
while [[ $# -gt 0 ]]; do
    case $1 in
        --features) features=${2:?--features needs a list}; shift 2 ;;
        --pack) pack=${2:?--pack needs a file}; shift 2 ;;
        *) usage ;;
    esac
done

cd "$(dirname "${BASH_SOURCE[0]}")/.."
have_rev=$(git rev-parse HEAD)
have_lock=$(shasum -a 256 Cargo.lock | cut -d' ' -f1)
if [[ $have_rev != "$rev" || $have_lock != "$lock" ]]; then
    echo "build-mac-release: this checkout is $have_rev with lock $have_lock, not $rev with $lock" >&2
    exit 2
fi

export CK_BUILD_STAMPED=1 CK_BUILD_REV=$rev CK_BUILD_LOCK_DIGEST=$lock
# Keep only the line tables needed to map sampled addresses to source locations. Cargo normally
# strips release debug info, so retain it until dsymutil has copied it into a detached bundle.
export CARGO_PROFILE_RELEASE_DEBUG=line-tables-only CARGO_PROFILE_RELEASE_STRIP=none

# Per-crate progress stays on, so long builds can refresh the watchdog.
python3 scripts/lib/cargo-watchdog.py --step "build signed release artifact" -- \
    cargo build --release --locked -p broca-module-serve --bin ck-broca --bin broca-session \
    ${features:+--features "$features"}

# Save line tables before stripping the Mach-O. dsymutil reads the object files that the build left
# here, so it has to run where the build ran. The symbol table stays in the executable for function
# names; the detached bundle supplies the file and line information for sample/Instruments.
release=${CARGO_TARGET_DIR:-target}/release
rm -rf "$release/ck-broca.dSYM"
if ! dsymutil "$release/ck-broca" -o "$release/ck-broca.dSYM"; then
    echo "build-mac-release: dsymutil could not produce $release/ck-broca.dSYM" >&2
    exit 2
fi
for program in ck-broca broca-session; do
    if ! strip -S "$release/$program"; then
        echo "build-mac-release: strip -S could not remove debug entries from $release/$program" >&2
        exit 2
    fi
done

if [[ -n $pack ]]; then
    tar -C "$release" -cJf "$pack" --options 'xz:compression-level=6,xz:threads=4' \
        ck-broca ck-broca.dSYM broca-session
    ls -l "$pack"
fi
