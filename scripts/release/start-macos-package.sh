#!/usr/bin/env bash
# Starts both programs of the finished macOS packages on this Mac.
# Usage: start-macos-package.sh <folder with the ZIPs> <version>
set -euo pipefail
packages=$1 version=$2
source "$(dirname "$0")/../lib/exit-guard.sh"
scratch=$(mktemp -d)
trap 'broca_exit_guard rm -rf "$scratch"' EXIT
sw_vers
for program in ck-broca broca-session; do
  ditto -x -k "$packages/$program-darwin-arm64.zip" "$scratch"
done
app="$scratch/Model Runner.app"
# A plain program can't carry Apple's notarization ticket itself, so its check asks Apple.
for signed in "$app" "$scratch/broca-session"; do
  codesign --verify --strict --deep --check-notarization --test-requirement='=notarized' "$signed"
done
for program in "$app/Contents/MacOS/ck-broca" "$scratch/broca-session"; do
  said=$("$program" --version)
  if [ "$said" != "$(basename "$program") $version" ]; then
    echo "::error::$(basename "$program") answered: $said"
    exit 1
  fi
  echo "$said starts"
done
"$app/Contents/MacOS/ck-broca" --manifest | python3 -c 'import json, sys; json.load(sys.stdin)'
echo "ck-broca describes itself"
BROCA_EXIT_GUARD_FINISHED=1
