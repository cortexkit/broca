#!/usr/bin/env bash
# Build the two shipping executables for $TARGET from a clean release profile.
# Each binary is checked on its own first: a combined build may unify features
# that only tests turn on, and a shipped binary must build without them.
set -euo pipefail
: "${TARGET:?missing TARGET}"

# Compilers write the names of source files into the programs, for panic messages and
# asserts. Rename the build machine's folders there, or the release shows them to everyone.
checkout=$(pwd -P)
cargo_home=${CARGO_HOME:-$HOME/.cargo}
toolchain=$(rustc --print sysroot)
case "$TARGET" in
    *-pc-windows-msvc)
        # Git Bash spells folders differently from the compilers.
        checkout=$(cygpath -w "$checkout")
        cargo_home=$(cygpath -w "$cargo_home")
        ;;
esac
# rustc uses the last prefix that matches, so a Cargo home inside the checkout works too.
rust_flags=(
    "--remap-path-prefix=$checkout=/broca"
    "--remap-path-prefix=$cargo_home=/cargo"
    "--remap-path-prefix=$toolchain=/rust"
)
case "$TARGET" in
    x86_64-pc-windows-msvc|aarch64-pc-windows-msvc)
        # Ship without requiring the MSVC runtime to be installed separately.
        rust_flags+=(-Ctarget-feature=+crt-static)
        # aws-lc keeps its folder out of its C code itself, except on Windows. Git Bash
        # would rewrite a flag with a leading slash as a path.
        c_flags="-d1trimfile:$cargo_home"
        if [[ $TARGET == aarch64-* ]]; then
            # Arm compiles C with both clang-cl and clang. They share only this spelling.
            c_flags="-Xclang -fmacro-prefix-map=$cargo_home="
        fi
        export CFLAGS="${CFLAGS:+$CFLAGS }$c_flags"
        ;;
esac
# Cargo reads only the first of these variables that is set, even when it is empty. With
# --target, it passes these flags to the target, not to host build scripts or proc macros.
separator=' '
if [[ ${CARGO_ENCODED_RUSTFLAGS+x} ]]; then
    variable=CARGO_ENCODED_RUSTFLAGS
    separator=$'\x1f'
elif [[ ${RUSTFLAGS+x} ]]; then
    variable=RUSTFLAGS
else
    target_key=$(printf '%s' "${TARGET//-/_}" | LC_ALL=C tr '[:lower:]' '[:upper:]')
    variable="CARGO_TARGET_${target_key}_RUSTFLAGS"
fi
flags=${!variable-}
for flag in "${rust_flags[@]}"; do
    flags+="${flags:+$separator}$flag"
done
export "$variable=$flags"

# The programs say which commit they were built from; `ck provenance` shows it to a person who
# reports a problem. The lock file is read from Git, because a Windows checkout may change its
# line ends.
CK_BUILD_REV=$(git rev-parse HEAD)
if command -v sha256sum > /dev/null; then sha256=(sha256sum); else sha256=(shasum -a 256); fi
CK_BUILD_LOCK_DIGEST=$(git show HEAD:Cargo.lock | "${sha256[@]}" | cut -d' ' -f1)
export CK_BUILD_STAMPED=1 CK_BUILD_REV CK_BUILD_LOCK_DIGEST

cargo check --locked -p broca-module-serve --bin ck-broca --target "$TARGET"
cargo check --locked -p broca-module-serve --bin broca-session --target "$TARGET"
build=(build --target "$TARGET")
case "$TARGET" in
    x86_64-unknown-linux-gnu|aarch64-unknown-linux-gnu)
        # aws-lc-sys builds C code; Zig keeps it and the final link off the runner's newer glibc.
        build=(zigbuild --target "$TARGET.2.28")
        ;;
esac
if [[ $TARGET == *-apple-darwin ]]; then
    # scripts/lib/mac-pack.sh moves the line tables into a dSYM. Cargo would strip them.
    export CARGO_PROFILE_RELEASE_DEBUG=line-tables-only CARGO_PROFILE_RELEASE_STRIP=none
fi
cargo "${build[@]}" --locked --release -p broca-module-serve --bin ck-broca --bin broca-session
