#!/usr/bin/env bash
# Build the two shipping executables for $TARGET from a clean release profile.
# Each binary is checked on its own first: a combined build may unify features
# that only tests turn on, and a shipped binary must build without them.
set -euo pipefail
: "${TARGET:?missing TARGET}"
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
