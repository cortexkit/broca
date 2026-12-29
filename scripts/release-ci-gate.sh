#!/usr/bin/env bash
# Require the landed commit's push checks, including native tests on both Mac and Windows processors.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib/exit-guard.sh
trap 'broca_exit_guard :' EXIT

sha=$(git rev-parse --verify "${1:?usage: release-ci-gate.sh COMMIT}^{commit}")
git fetch --quiet --no-tags origin '+refs/heads/master:refs/remotes/origin/master'
if ! git merge-base --is-ancestor "$sha" refs/remotes/origin/master; then
    echo "release: $sha is not on origin/master" >&2
    exit 2
fi
windows='Windows native release suites'
mac='Oldest macOS'
GH_REPO=cortexkit/broca bash scripts/ci-status.sh "$sha" --event push \
    --require-job "$windows" 'Native release suites (x64)' \
    --require-job "$windows" 'Native release suites (arm64)' \
    --require-job "$mac" 'macOS 15 (libraries)' \
    --require-job "$mac" 'macOS 15 (real service)' \
    --require-job "$mac" 'macOS 15 Intel (libraries)' \
    --require-job "$mac" 'macOS 15 Intel (real service)' \
    --only CI "$windows" "$mac" || {
    status=$?
    echo "release: $sha requires passing push runs of CI, $windows and $mac" >&2
    exit "$status"
}
BROCA_EXIT_GUARD_FINISHED=1
