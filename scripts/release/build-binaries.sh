#!/usr/bin/env bash
# Build the two shipping executables for $TARGET from a clean release profile.
# Each binary is checked on its own first: a combined build may unify features
# that only tests turn on, and a shipped binary must build without them.
# On Linux the release workflow runs this inside a Debian bookworm image, so
# the executables need glibc 2.34 at most (see check-glibc-floor.sh).
set -euo pipefail
: "${TARGET:?missing TARGET}"
cargo check --locked -p broca-module-serve --bin ck-broca --target "$TARGET"
cargo check --locked -p broca-module-serve --bin broca-session --target "$TARGET"
cargo build --locked --release -p broca-module-serve --bin ck-broca --bin broca-session --target "$TARGET"
