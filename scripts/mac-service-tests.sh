#!/usr/bin/env bash
# The tests on a Mac that need the real service, in three phases.
#
# Usage: mac-service-tests.sh run                   compile them here and run them
#        mac-service-tests.sh archive DIR TARGET    only compile them, for another kind of Mac
#        mac-service-tests.sh replay DIR            run what `archive` compiled
#
# `archive` and `replay` exist for GitHub's Intel machines. Compiling the largest test programs
# there came to a standstill in most runs, with a compiler that got a few seconds of processor time
# in a quarter of an hour. So an Apple silicon machine compiles for Intel, and the Intel machine
# only runs the result. Both checkouts have to lie at the same path: the tests contain the paths of
# the programs they start.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/rust-test-gate.sh"

usage() { echo 'usage: mac-service-tests.sh run | archive DIR TARGET | replay DIR' >&2; exit 2; }
mode=${1:-}
dir=${2:-}
case "$mode:$#" in
  run:1) ;;
  archive:3) mkdir -p "$dir" ;;
  replay:2) [[ -d "$dir" ]] || { echo "mac-service-tests: $dir is missing" >&2; exit 2; } ;;
  *) usage ;;
esac
target=${3:-}

# phase FILE LABEL FILTER BUILD_ARGUMENT...
phase() {
  local file=$1 label=$2 filter=$3
  shift 3
  case "$mode" in
    run) run_phase "$label" cargo nextest run --locked "$@" -P ci --no-fail-fast -E "$filter" ;;
    archive) run_phase "$label" cargo nextest archive --locked "$@" --target "$target" --archive-file "$dir/$file.tar.zst" ;;
    replay)
      # The phases' programs have the same names and other features, so each phase unpacks its own.
      run_phase "$label" cargo nextest run --archive-file "$dir/$file.tar.zst" --workspace-remap "$repo_root" \
        --extract-to "$repo_root" --extract-overwrite -P ci --no-fail-fast -E "$filter" ;;
  esac
}

# `--test '*'` instead of `--tests`, which would also compile every crate's own unit tests.
phase integration 'integration tests' "$nextest_filter" \
  --workspace --test '*' "${cargo_feature_args[@]}"
# The one unit test that needs the real service.
phase program 'the service test inside ck-broca' 'test(/::session_close_releases_hook_and_compaction_routes$/)' \
  -p broca-module-serve --bin ck-broca "${cargo_feature_args[@]}"
# The media tests and the shared conformance suite for model runners once more with picture
# attachments switched on, as the Mac release lanes run them.
phase pictures 'tests with pictures' '(binary(it) and test(media_)) or test(=ck_broca_passes_the_llm_runner_conformance_suite)' \
  -p broca-module-serve "${cargo_feature_args[@]}" -F broca-module-serve/test-attachments --test it --test llm_runner_conformance
BROCA_EXIT_GUARD_FINISHED=1
