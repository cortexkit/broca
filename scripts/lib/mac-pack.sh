#!/usr/bin/env bash
# Finishes a macOS release build: saves ck-broca's line tables in a detached dSYM and strips both
# programs. With a file, it also puts the two programs and the dSYM into that archive.
# Usage: mac-pack.sh <folder with the built programs> [<archive to write>]
#
# The build must have kept its line tables (CARGO_PROFILE_RELEASE_DEBUG=line-tables-only) and must
# not have stripped the programs (CARGO_PROFILE_RELEASE_STRIP=none). dsymutil reads the object files
# that the build left, so this has to run where the build ran. The symbol table stays in the program
# for function names; the dSYM gives sample and Instruments the files and lines.
set -euo pipefail
release=$1 pack=${2:-}
rm -rf "$release/ck-broca.dSYM"
if ! dsymutil "$release/ck-broca" -o "$release/ck-broca.dSYM"; then
    echo "mac-pack: dsymutil could not produce $release/ck-broca.dSYM" >&2
    exit 2
fi
for program in ck-broca broca-session; do
    if ! strip -S "$release/$program"; then
        echo "mac-pack: strip -S could not remove debug entries from $release/$program" >&2
        exit 2
    fi
done
if [[ -n $pack ]]; then
    tar -C "$release" -cJf "$pack" --options 'xz:compression-level=6,xz:threads=4' \
        ck-broca ck-broca.dSYM broca-session
    ls -l "$pack"
fi
