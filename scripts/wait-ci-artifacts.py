#!/usr/bin/env python3
"""Wait for this run's artifacts without waiting for unrelated matrix producers."""

import argparse
import json
import re
import subprocess
import sys
import time

from lib.ci_artifacts import current_run, live_artifacts


class TransientQueryError(RuntimeError):
    """A GitHub API failure that says nothing about the artifacts: a 5xx, a timeout, a reply
    cut short, or a connection that never got a reply."""


# gh's messages for GitHub not answering this query: a server error, a reply body cut short ("unexpected end
# of JSON input"), a request that never got a response (Go's network errors, such as
# `dial tcp ...: connectex: A connection attempt failed`, `i/o timeout`, a reset or refused
# connection, a TLS handshake timeout, a connection closed before the reply (`: EOF`), or an
# unresolved host), or a rate limit (see RATE_LIMITED).
TRANSIENT = re.compile(
    r"HTTP 5\d\d|unexpected end of JSON input|dial tcp|i/o timeout|connection reset|"
    r"connection refused|TLS handshake timeout|: EOF$|no such host|rate limit|HTTP 429"
)

# Every shard of every concurrent run polls with the repository's one Actions token, which
# allows about 1,000 requests an hour. On 1 Dec 2026 four runs at once used it up and shards
# failed on "API rate limit exceeded for installation". A rate-limited query says nothing
# about the artifacts, so it is retried, but only after RATE_LIMIT_BACKOFF_SECONDS, so the
# waiting shards stop spending the budget they are short of.
RATE_LIMITED = re.compile(r"rate limit|HTTP 429")
RATE_LIMIT_BACKOFF_SECONDS = 60


def api(path):
    try:
        result = subprocess.run(["gh", "api", path], text=True, capture_output=True, timeout=60)
    except subprocess.TimeoutExpired as error:
        raise TransientQueryError(f"GitHub artifact query timed out: {error}") from error
    if result.returncode:
        message = result.stderr.strip()
        # GitHub failing to answer is not an answer about this run, so the poll retries it
        # until the deadline. Every other failure (auth, 404) is final.
        if TRANSIENT.search(message):
            raise TransientQueryError(f"GitHub artifact query failed: {message}")
        raise RuntimeError(f"GitHub artifact query failed: {message}")
    return json.loads(result.stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("names", nargs="+")
    # No default: the caller states a budget that covers its producers' own job budgets. A
    # built-in 20 minutes once gave up on producers that CI allowed 45.
    parser.add_argument("--timeout", type=float, required=True)
    # Each poll costs two or more API requests per waiting shard, and shards wait about 20
    # minutes, so a 5-second poll alone cost a run thousands of requests; see RATE_LIMITED.
    parser.add_argument("--poll-seconds", type=float, default=60)
    args = parser.parse_args()
    if args.timeout <= 0 or args.poll_seconds < 0:
        parser.error("timeout must be positive and poll-seconds nonnegative")
    base = current_run()
    deadline = time.monotonic() + args.timeout
    wanted = set(args.names)
    # How many polls in a row must find every producer finished and an artifact still missing
    # before the wait gives up. The artifacts are listed before the jobs, so a producer that
    # finishes between the two reads looks finished without its artifact once; on 25 Nov 2026 a
    # shard gave up that way while its archive was being listed. Each later poll lists the
    # artifacts after the finish was seen, and allows for the artifacts list lagging the job.
    finished_polls = 0
    producers = {
        "fixtures-Linux": "Fixtures (Linux)",
        "fixtures-Windows": "Fixtures (Windows)",
        "integration-ubuntu": "Archive (ubuntu)",
        "integration-windows": "Archive (windows)",
    }
    if wanted - producers.keys():
        parser.error("unsupported CI artifacts: " + ", ".join(sorted(wanted - producers.keys())))
    while True:
        try:
            available = list_artifacts(base)
        except TransientQueryError as error:
            if time.monotonic() >= deadline:
                raise
            print(f"Retrying after: {error}", flush=True)
            time.sleep(min(retry_delay(error, args.poll_seconds), max(0, deadline - time.monotonic())))
            continue
        missing = wanted - available
        if not missing:
            print("Ready: " + ", ".join(sorted(wanted)), flush=True)
            return
        # Completed failed producers cannot supply missing artifacts. Inspect jobs
        # rather than the run: the waiting shards themselves keep the run active.
        active_producers = False
        seen_producers = set()
        needed_producers = {producers[name] for name in missing}
        page = 1
        while True:
            try:
                jobs = api(f"{base}/jobs?per_page=100&page={page}")["jobs"]
            except TransientQueryError as error:
                if time.monotonic() >= deadline:
                    raise
                print(f"Retrying after: {error}", flush=True)
                if RATE_LIMITED.search(str(error)):
                    time.sleep(min(RATE_LIMIT_BACKOFF_SECONDS, max(0, deadline - time.monotonic())))
                active_producers = True
                break
            for job in jobs:
                name = job["name"].split(" / ")[-1]
                if name in needed_producers:
                    seen_producers.add(name)
                    if job["status"] != "completed":
                        active_producers = True
                    elif job["conclusion"] != "success":
                        raise RuntimeError(f"Producer failed: {job['name']} ({job['conclusion']})")
            if len(jobs) < 100:
                break
            page += 1
        if seen_producers == needed_producers and not active_producers:
            finished_polls += 1
            if finished_polls >= FINISHED_POLLS:
                raise RuntimeError("Producers finished without artifacts: " + ", ".join(sorted(missing)))
        else:
            finished_polls = 0
        if time.monotonic() >= deadline:
            raise RuntimeError("Timed out waiting for artifacts: " + ", ".join(sorted(missing)))
        print("Waiting for: " + ", ".join(sorted(missing)), flush=True)
        time.sleep(min(args.poll_seconds, max(0, deadline - time.monotonic())))


FINISHED_POLLS = 3


def retry_delay(error, poll_seconds):
    """How long to wait before querying again after a transient failure."""
    if RATE_LIMITED.search(str(error)):
        return max(poll_seconds, RATE_LIMIT_BACKOFF_SECONDS)
    return max(poll_seconds, 1)


def list_artifacts(base):
    return {artifact["name"] for artifact in live_artifacts(api, base)}


if __name__ == "__main__":
    try:
        main()
    except (KeyError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
        sys.exit(f"CI artifacts: {error}")
