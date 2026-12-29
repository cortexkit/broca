#!/usr/bin/env bash
# Starts both programs of the finished macOS packages on this Mac.
# Usage: start-macos-package.sh <folder with the ZIPs> <version> <platform>
set -euo pipefail
packages=$1 version=$2 platform=$3
source "$(dirname "$0")/../lib/exit-guard.sh"
case "$platform" in
  darwin-arm64) arch=arm64 ;;
  darwin-x64) arch=x86_64 ;;
  *) echo "::error::Unknown Mac platform: $platform" >&2; exit 1 ;;
esac
if [[ $(uname -m) != "$arch" || $(sysctl -in sysctl.proc_translated) == 1 ]]; then
  echo "::error::The $platform startup test needs a native $arch Mac" >&2
  exit 1
fi
scratch=$(mktemp -d)
trap 'broca_exit_guard rm -rf "$scratch"' EXIT
sw_vers
for program in ck-broca broca-session; do
  ditto -x -k "$packages/$program-$platform.zip" "$scratch"
done
app="$scratch/Model Runner.app"
# A plain program can't carry Apple's notarization ticket itself, so its check asks Apple.
for signed in "$app" "$scratch/broca-session"; do
  codesign --verify --strict --deep --check-notarization --test-requirement='=notarized' "$signed"
done
for program in "$app/Contents/MacOS/ck-broca" "$scratch/broca-session"; do
  if [[ $(lipo -archs "$program") != "$arch" ]]; then
    echo "::error::$(basename "$program") in $platform is not a $arch executable" >&2
    exit 1
  fi
  # The build machine can have libraries that a clean Mac does not.
  otool -L "$program" | awk '
    NR == 1 { next }
    $1 ~ /^\/(usr\/lib|System\/Library)\// { ++libraries; next }
    { print "::error::Unexpected library:" $0 > "/dev/stderr"; failed = 1 }
    END { if (failed || !libraries) exit 1 }
  '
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
