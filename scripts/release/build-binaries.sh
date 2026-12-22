#!/usr/bin/env bash
# Build the two shipping executables for $TARGET from a clean release profile.
# Each binary is checked on its own first: a combined build may unify features
# that only tests turn on, and a shipped binary must build without them.
set -euo pipefail
: "${TARGET:?missing TARGET}"
case "$TARGET" in
    x86_64-pc-windows-msvc|aarch64-pc-windows-msvc)
        # Ship without requiring the MSVC runtime to be installed separately.
        # Cargo gives the global overrides priority even when empty. With --target,
        # Cargo passes these flags to the target, not to host build scripts or proc macros.
        static_crt=-Ctarget-feature=+crt-static
        if [[ ${CARGO_ENCODED_RUSTFLAGS+x} ]]; then
            separator=$'\x1f'
            export CARGO_ENCODED_RUSTFLAGS="${CARGO_ENCODED_RUSTFLAGS:+$CARGO_ENCODED_RUSTFLAGS$separator}$static_crt"
        elif [[ ${RUSTFLAGS+x} ]]; then
            export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }$static_crt"
        else
            target_key=$(printf '%s' "${TARGET//-/_}" | LC_ALL=C tr '[:lower:]' '[:upper:]')
            target_flags="CARGO_TARGET_${target_key}_RUSTFLAGS"
            flags=${!target_flags-}
            export "$target_flags=${flags:+$flags }$static_crt"
        fi
        ;;
esac
cargo check --locked -p broca-module-serve --bin ck-broca --target "$TARGET"
cargo check --locked -p broca-module-serve --bin broca-session --target "$TARGET"
build=(build --target "$TARGET")
case "$TARGET" in
    x86_64-unknown-linux-gnu|aarch64-unknown-linux-gnu)
        # aws-lc-sys builds C code; Zig keeps it and the final link off the runner's newer glibc.
        build=(zigbuild --target "$TARGET.2.28")
        ;;
esac
cargo "${build[@]}" --locked --release -p broca-module-serve --bin ck-broca --bin broca-session
