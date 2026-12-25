#!/usr/bin/env python3
"""Download and verify one named artifact from the current Actions run, or from another one."""

import argparse
import hashlib
import http.client
import json
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
import zlib

from lib.ci_artifacts import current_run, live_artifacts


ATTEMPTS = 3

# A rate-limited request says nothing about the artifact. Every shard of every concurrent run
# shares the repository's one Actions token, so a busy hour can use it up: four runs at once did
# on 1 Dec 2026, and shards failed after three quick retries. Waiting for the limit doesn't use
# up one of the ATTEMPTS, up to RATE_LIMIT_BUDGET_SECONDS of waiting in all.
RATE_LIMIT_BUDGET_SECONDS = 1800
RATE_LIMIT_WAIT_CAP_SECONDS = 300


class InvalidArtifact(RuntimeError):
    """The API or its download did not supply a verifiable artifact."""


def request(path, token):
    base = os.environ.get("GITHUB_API_URL", "https://api.github.com").rstrip("/")
    req = urllib.request.Request(f"{base}/{path}", headers={"Accept": "application/vnd.github+json"})
    # The API redirects to a signed storage URL. Only the API needs the token.
    req.add_unredirected_header("Authorization", f"Bearer {token}")
    return urllib.request.urlopen(req, timeout=60)


def download_once(name, destination, token, run_id=None):
    def api(path):
        with request(path, token) as response:
            return json.load(response)

    run = current_run(run_id)
    artifact = next((entry for entry in live_artifacts(api, run) if entry["name"] == name), None)
    if artifact is None:
        raise InvalidArtifact("not listed among the run's active artifacts")
    digest = artifact.get("digest")
    if digest not in (None, "") and (
        not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-fA-F]{64}", digest)
    ):
        raise InvalidArtifact("API returned an invalid SHA-256 digest")
    expected_size = artifact.get("size_in_bytes")
    if not digest and (type(expected_size) is not int or expected_size <= 0):
        raise InvalidArtifact("API returned neither a digest nor a valid size")

    # Keep every attempt outside the destination until the bytes are verified.
    with tempfile.TemporaryFile() as archive:
        hasher = hashlib.sha256()
        path = f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/artifacts/{int(artifact['id'])}/zip"
        with request(path, token) as response:
            length = response.headers.get("Content-Length")
            while chunk := response.read(1024 * 1024):
                if digest:
                    hasher.update(chunk)
                archive.write(chunk)
        size = archive.tell()
        if length is not None and size != int(length):
            raise InvalidArtifact(f"short download: received {size} of {length} bytes")
        if digest:
            actual = f"sha256:{hasher.hexdigest()}"
            if actual != digest.lower():
                raise InvalidArtifact(f"SHA-256 digest mismatch (expected {digest}, got {actual})")
        elif size != expected_size:
            raise InvalidArtifact(f"size mismatch (expected {expected_size} bytes, got {size})")

        with zipfile.ZipFile(archive) as zipped:
            if not digest and (bad_member := zipped.testzip()) is not None:
                raise InvalidArtifact(f"ZIP integrity check failed at {bad_member!r}")
            zipped.extractall(destination)


def rate_limit_wait(error, now):
    """Seconds to wait before retrying a rate-limited request, or None when `error` is not one.

    A 403 or 429 counts as rate-limited only when GitHub says so in its headers; a plain 403
    (a missing permission) stays an ordinary failed attempt."""
    if not isinstance(error, urllib.error.HTTPError) or error.code not in (403, 429):
        return None
    retry_after = error.headers.get("Retry-After", "")
    reset = error.headers.get("X-RateLimit-Reset", "")
    if retry_after.isdigit():
        wait = int(retry_after)
    elif error.headers.get("X-RateLimit-Remaining") == "0" and reset.isdigit():
        wait = int(reset) - int(now)
    else:
        return None
    return min(max(wait, 1), RATE_LIMIT_WAIT_CAP_SECONDS)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name")
    parser.add_argument("destination")
    parser.add_argument("--run", type=int, help="another run of the same repository")
    args = parser.parse_args()
    token = os.environ["GH_TOKEN"]
    attempt = 0
    rate_limit_waited = 0
    while True:
        try:
            download_once(args.name, args.destination, token, args.run)
        except (OSError, http.client.HTTPException, ValueError, InvalidArtifact, zipfile.BadZipFile, zlib.error) as error:
            wait = rate_limit_wait(error, time.time())
            if wait is not None and rate_limit_waited + wait <= RATE_LIMIT_BUDGET_SECONDS:
                rate_limit_waited += wait
                print(f"CI artifact {args.name}: rate limited ({error}); retrying in {wait}s",
                      file=sys.stderr, flush=True)
                time.sleep(wait)
                continue
            attempt += 1
            if attempt == ATTEMPTS:
                sys.exit(f"CI artifact {args.name}: failed after {attempt} attempts: {error}")
            delay = 2 ** (attempt - 1)
            print(f"CI artifact {args.name}: attempt {attempt} failed: {error}; retrying in {delay}s",
                  file=sys.stderr, flush=True)
            time.sleep(delay)
        else:
            print(f"Verified and extracted {args.name} to {args.destination}", flush=True)
            return


if __name__ == "__main__":
    try:
        main()
    except (KeyError, TypeError, RuntimeError) as error:
        sys.exit(f"CI artifact: {error}")
