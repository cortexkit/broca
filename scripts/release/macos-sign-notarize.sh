#!/usr/bin/env bash
# Prepare and remove the credentials shared by the app action and the plain
# broca-session package. Only broca-session is signed and packaged here.
set +x
set -euo pipefail
source "$(dirname "$0")/../lib/exit-guard.sh"
umask 077
fail() { printf 'release: %s\n' "$*" >&2; exit 2; }

set_search_list() {
    local snapshot=$1 entry
    shift
    while IFS= read -r entry; do
        entry=${entry#*\"}
        entry=${entry%\"}
        [[ -z $entry ]] || set -- "$@" "$entry"
    done < "$snapshot"
    security list-keychains -d user -s "$@"
}

cleanup() {
    local directory=$1 status=0
    if [[ -f $directory/search-list ]]; then
        set_search_list "$directory/search-list" || status=$?
    fi
    if [[ -f $directory/developer-id.keychain-db ]]; then
        security delete-keychain "$directory/developer-id.keychain-db" || status=$?
    fi
    rm -rf "$directory" || status=$?
    return "$status"
}

credentials_dir=""
rollback_prepare() {
    if [[ $BROCA_EXIT_GUARD_FINISHED != 1 && -n $credentials_dir ]]; then
        cleanup "$credentials_dir"
    fi
}

prepare() {
    local name keychain keychain_password certificate identity_list identity
    for name in DEVELOPER_ID_APPLICATION_CERTIFICATE_BASE64 DEVELOPER_ID_APPLICATION_CERTIFICATE_PASSWORD \
        APP_STORE_CONNECT_API_KEY APP_STORE_CONNECT_API_KEY_ID APP_STORE_CONNECT_API_ISSUER_ID; do
        [[ -n ${!name:-} ]] || fail "missing Actions secret: $name"
    done
    : "${GITHUB_OUTPUT:?missing Actions step output file}"
    credentials_dir=$(mktemp -d "${RUNNER_TEMP:?missing Actions runner temp}/broca-sign.XXXXXX")
    keychain="$credentials_dir/developer-id.keychain-db"
    certificate="$credentials_dir/developer-id.p12"
    keychain_password=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
    python3 - "$certificate" <<'PY'
import base64
import os
from pathlib import Path
import sys

Path(sys.argv[1]).write_bytes(base64.b64decode(os.environ["DEVELOPER_ID_APPLICATION_CERTIFICATE_BASE64"]))
PY
    printf '%s' "$APP_STORE_CONNECT_API_KEY" > "$credentials_dir/notary.p8"
    unset DEVELOPER_ID_APPLICATION_CERTIFICATE_BASE64 APP_STORE_CONNECT_API_KEY

    # Creating a keychain can add it to the search list. Save the original list
    # before creation so either cleanup path can restore it exactly.
    security list-keychains -d user > "$credentials_dir/original-list"
    mv "$credentials_dir/original-list" "$credentials_dir/search-list"
    security create-keychain -p "$keychain_password" "$keychain" >/dev/null 2>&1 || fail 'could not create the signing keychain'
    security set-keychain-settings -lut 7200 "$keychain"
    security unlock-keychain -p "$keychain_password" "$keychain" >/dev/null 2>&1 || fail 'could not unlock the signing keychain'
    security import "$certificate" -k "$keychain" -P "$DEVELOPER_ID_APPLICATION_CERTIFICATE_PASSWORD" \
        -T /usr/bin/codesign >/dev/null 2>&1 || fail 'could not import the Developer ID Application certificate'
    rm -f "$certificate"
    unset DEVELOPER_ID_APPLICATION_CERTIFICATE_PASSWORD
    security set-key-partition-list -S apple-tool:,apple:,codesign: -s -k "$keychain_password" \
        "$keychain" >/dev/null 2>&1 || fail 'could not grant codesign access to the signing keychain'

    # Even with --keychain, codesign only finds identities on the user's search list.
    set_search_list "$credentials_dir/search-list" "$keychain"
    identity_list=$(security find-identity -v -p codesigning "$keychain")
    identity=$(awk '/"Developer ID Application:/ {print $2}' <<< "$identity_list")
    [[ $identity =~ ^[[:xdigit:]]{40}$ ]] || fail 'the temporary keychain must contain exactly one Developer ID Application identity'
    printf 'directory=%s\nidentity=%s\n' "$credentials_dir" "$identity" >> "$GITHUB_OUTPUT"
}

package_session() {
    local source_dir=${1:?missing source directory} dist_dir=${2:?missing output directory}
    local platform=${3:?missing platform} version=${4:?missing version} notices=${5:?missing third-party notices}
    local binary=broca-session executable archive details
    case "$platform" in
        darwin-arm64) local arch=arm64 ;;
        darwin-x64) local arch=x86_64 ;;
        *) fail "invalid macOS release platform: $platform" ;;
    esac
    [[ -s $notices ]] || fail "missing or empty third-party notices: $notices"
    : "${CREDENTIALS_DIR:?missing signing credentials directory}" "${SIGNING_IDENTITY:?missing signing identity}"
    : "${APP_STORE_CONNECT_API_KEY_ID:?missing key id}" "${APP_STORE_CONNECT_API_ISSUER_ID:?missing issuer id}"
    mkdir -p "$dist_dir"
    dist_dir=$(cd "$dist_dir" && pwd)
    executable="$source_dir/$binary"
    archive="$binary-$platform.zip"
    [[ ! -e $dist_dir/$archive ]] || fail "archive already exists: $archive"
    [[ $(lipo -archs "$executable") == "$arch" ]] || fail "$binary does not match $platform"
    codesign --force --options runtime --timestamp --keychain "$CREDENTIALS_DIR/developer-id.keychain-db" \
        --sign "$SIGNING_IDENTITY" "$executable"
    # -R takes a file path unless the requirement text starts with "=".
    codesign --verify --strict -R='anchor apple generic and certificate leaf[field.1.2.840.113635.100.6.1.13] exists' "$executable"
    details=$(codesign --display --verbose=4 "$executable" 2>&1)
    [[ $details =~ flags=[^[:space:]]*\(.*runtime ]] || fail "$binary is not signed with hardened runtime"
    [[ $("$executable" --version) == "$binary $version" ]] || fail "signed $binary does not report version $version"
    zip -q -j "$dist_dir/$archive" "$executable" "$notices"
    # A standalone executable cannot be stapled; Gatekeeper looks up its ticket online.
    xcrun notarytool submit "$dist_dir/$archive" --key "$CREDENTIALS_DIR/notary.p8" --key-id "$APP_STORE_CONNECT_API_KEY_ID" \
        --issuer "$APP_STORE_CONNECT_API_ISSUER_ID" --wait --output-format json > "$CREDENTIALS_DIR/result.json"
    python3 - "$CREDENTIALS_DIR/result.json" "$archive" <<'PY'
import json
import sys

with open(sys.argv[1]) as result:
    payload = json.load(result)
if payload.get("status") != "Accepted":
    raise SystemExit(f"notarization for {sys.argv[2]} was not accepted: {payload.get('status')!r} ({payload.get('id')})")
PY
    ( cd "$dist_dir" && shasum -a 256 "$archive" > "$archive.sha256" )
}

case ${1:-} in
    prepare) trap 'broca_exit_guard rollback_prepare' EXIT; prepare ;;
    session) shift; trap 'broca_exit_guard :' EXIT; package_session "$@" ;;
    cleanup) trap 'broca_exit_guard :' EXIT; cleanup "${CREDENTIALS_DIR:?missing signing credentials directory}" ;;
    *) fail 'usage: macos-sign-notarize.sh prepare | session SOURCE_DIR DIST_DIR PLATFORM VERSION NOTICES | cleanup' ;;
esac
BROCA_EXIT_GUARD_FINISHED=1
