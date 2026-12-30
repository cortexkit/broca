#!/usr/bin/env bash
# Builds the service, the vault and the stand-in tools that Broca's tests on a Mac start.
#
# Usage: build-mac-fixtures.sh BIN_DIR [TARGET]
#
# Runs in the folder that holds the checkouts `subconscious`, `claustrum` and `broca`. TARGET is a
# Rust target such as x86_64-apple-darwin; without it the programs are for this computer.
set -euo pipefail
[[ $# -eq 1 || $# -eq 2 ]] || { echo 'usage: build-mac-fixtures.sh BIN_DIR [TARGET]' >&2; exit 2; }
bin=$1
target=${2:-}
target_args=()
[[ -z "$target" ]] || target_args=(--target "$target")

# Reuse common dependencies across the three locked builds. Keep their products out of the
# runner's build cache and free the space before the tests.
fixtures=$(mktemp -d "$RUNNER_TEMP/fixtures.XXXXXX")
export CARGO_TARGET_DIR="$fixtures"
built="$fixtures${target:+/$target}/debug"
mkdir -p "$bin"
# With its test support, which the tests of protected settings need.
cargo build --locked --manifest-path subconscious/Cargo.toml -p subc-core --features test-support --bins ${target_args[@]+"${target_args[@]}"}
cp "$built"/{ck-subc,fake-aft-stub,ck} "$bin/"
cargo build --locked --manifest-path claustrum/Cargo.toml -p credentials-module --bins ${target_args[@]+"${target_args[@]}"}
cp "$built"/{ck-claustrum,ck-auth} "$bin/"
cargo build --locked --manifest-path broca/crates/broca-module-serve/tests/support/fake-surface/Cargo.toml ${target_args[@]+"${target_args[@]}"}
cp "$built"/fake-surface "$bin/"
rm -rf "$fixtures"
