#!/usr/bin/env python3
"""Recheck the exact runs seen resuming before the deploy reports their outcomes."""

import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys
import time

from lib.seal_readback import run_bind
from lib.state_root import StateRootError, default_state_root

RESUME_SETTLE_SECONDS = 60
RUN_STATUS_TIMEOUT_SECONDS = 10
FINISHED_STATES = {"completed", "max_steps", "budget_exhausted", "context_ceiling", "cancelled"}

# Provider messages can echo session content or credentials. Only the exact,
# fixed render-identity refusals in broca-core's provider_errors.rs are safe here.
RENDER_REFUSALS = (
    "resume refused: the current provider or the recorded log has a null frozen render "
    "config, so render identity cannot be verified; old WALs with a null frozen config "
    "were never resume-safe and must be discarded",
    "resume refused: the provider renderer version differs from the version recorded at "
    "run start, and the provider does not reproduce the recorded version's bytes",
    "resume refused: the provider frozen render config differs from the config recorded at run start",
)


def diagnostic_identifier(value):
    return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", value) else "unavailable"


def error_diagnostic(error):
    if not isinstance(error, dict):
        error = {}
    message = error.get("message")
    if message not in RENDER_REFUSALS:
        message = "message withheld (may contain provider or session content)" if message else "message unavailable"
    return {"class": diagnostic_identifier(error.get("class")),
            "code": diagnostic_identifier(error.get("provider_code")),
            "message": message}


class StatusUnreadable(Exception):
    """The reason is safe to show without including the bind or the raw CLI output."""


def read_status(client, subc, run_index, run):
    bind = run_bind(run_index, run["session"])
    if bind is None:
        raise StatusUnreadable("no unique readable session bind in run-index.db")
    project, harness, session = bind
    command = [client, "--subc", subc, "--project-root", project, "--harness", harness,
               "--session", session, "raw", "--op", "run.status", "--params",
               json.dumps({"run_id": run["run_id"]})]
    try:
        answer = subprocess.run(command, capture_output=True, timeout=RUN_STATUS_TIMEOUT_SECONDS)
    except (OSError, ValueError):
        raise StatusUnreadable("could not start broca-session") from None
    except subprocess.TimeoutExpired:
        raise StatusUnreadable("run.status timed out") from None
    if answer.returncode:
        raise StatusUnreadable(f"run.status exited {answer.returncode}")
    try:
        status = json.loads(answer.stdout)["result"]
        state = status["state"]
    except (ValueError, KeyError, TypeError):
        raise StatusUnreadable("malformed run.status reply") from None
    if status.get("delivered") is not None:
        raise StatusUnreadable("run.status described a different run")
    if not isinstance(state, str):
        raise StatusUnreadable("malformed run.status state")
    return state, status.get("error")


def settle_outcomes(report, client):
    candidates = report["runs_resumed"]
    outcomes = {status: [] for status in ("resumed", "finished_after_resume", "failed_after_resume",
                                           "unreadable_after_resume")}
    if candidates:
        elapsed_ms = report["restart_observed_at_ms"] - report["restart_ready_at_ms"]
        remaining = RESUME_SETTLE_SECONDS - max(0, elapsed_ms) / 1000
        if remaining > 0:
            print(f"deploy: waiting {remaining:.0f}s for resumed runs to settle", flush=True)
            time.sleep(remaining)
        try:
            run_index = default_state_root() / "run-index.db"
            # Use the same connection file as the placement live-run gate.
            live_runs = runpy.run_path(str(Path(__file__).with_name("live-runs.py")))
            subc = os.environ.get("SUBC_CONNECTION") or live_runs["connection_file"](live_runs["cortexkit_home"]())
        except StateRootError:
            for run in candidates:
                outcomes["unreadable_after_resume"].append(dict(run, reason="cannot locate broca state or connection"))
        else:
            for run in candidates:
                try:
                    state, error = read_status(client, subc, run_index, run)
                    if state in ("active", "paused"):
                        outcomes["resumed"].append(run)
                    elif state in ("interrupted", "error"):
                        outcomes["failed_after_resume"].append(dict(run, **error_diagnostic(error)))
                    elif state in FINISHED_STATES:
                        outcomes["finished_after_resume"].append(run)
                    else:
                        raise StatusUnreadable("unrecognized run.status state")
                except StatusUnreadable as error:
                    outcomes["unreadable_after_resume"].append(dict(run, reason=str(error)))
    for status, runs in outcomes.items():
        report[f"runs_{status}"] = runs
        report[f"sessions_{status}"] = [run["session"] for run in runs]


def main(path, client):
    report = json.loads(path.read_text())
    # Acceptance must not count runs admitted while placement was still in progress.
    report["restart_observed_at_ms"] = time.time_ns() // 1_000_000
    settle_outcomes(report, client)
    path.write_text(json.dumps(report))


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2])
