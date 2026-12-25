#!/usr/bin/env bash
# Report CI's conclusion for ONE commit, and refuse rather than report a clean zero.
#
# WHY THIS IS A SCRIPT AND NOT `gh run list --limit 1`. Two ways the obvious invocations lie,
# both measured here on 2026-09-06 while verifying v0.3.74:
#
#   gh run list --commit efc44b17            -> 0 runs
#   gh run list --commit <full sha>          -> 1 run, success
#
# `--commit` MATCHES ONLY A FULL SHA. A short one returns an empty list with exit 0, which is
# byte-identical to "CI has not run for this commit" — the answer you get when you are about to
# tag and want reassurance. I read that zero as an oddity and moved past it.
#
# The fallback is worse. `gh run list --limit 1` and reading the top entry is correct ONLY while
# your sha is the newest; a push landing between your commit and your check hands you a
# different commit's conclusion, reported as yours. That is the failure that puts a red sha in
# a release tag while every command exited 0.
#
# So: resolve the sha with `git rev-parse` (never accept the caller's spelling), query by the
# full sha, and REFUSE with exit 2 when the result set is empty — because "no runs" and "the
# query did not match" are the same output and only one of them is safe to act on.
#
# Usage: ci-status.sh [<commit-ish> [--event <event>] [--require-job <workflow> <job>]... [--only] [required-workflow-name ...]]
# The commit defaults to HEAD. Without --only, every run on the commit must have concluded
# success. With --only, only runs of the named workflows are judged (each must be present);
# other workflows' runs are ignored. --event judges only runs GitHub started for that event
# (push, schedule, pull_request ...), and each required workflow must have such a run. The
# nightly scheduled CI run builds against the newest sibling revisions rather than the pinned
# ones, so its result describes those siblings, not this commit's pinned build.
# --require-job also checks that the named job finished successfully in each run of the workflow.
# Exit 0 all judged runs concluded success · 1 one failed or is still going · 2 cannot compare.

set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/exit-guard.sh"

REF="${1:-HEAD}"
if [[ "$#" -gt 0 ]]; then shift; fi

command -v gh >/dev/null 2>&1 || {
  echo "ci-status: gh not on PATH -- cannot compare" >&2
  exit 2
}

FULL="$(git rev-parse --verify "${REF}^{commit}" 2>/dev/null || true)"
if [ -z "$FULL" ]; then
  echo "ci-status: '$REF' does not resolve to a commit -- cannot compare" >&2
  exit 2
fi
# ^{commit} matters for a tag: `git rev-parse v0.3.74` yields the TAG object, and no CI run is
# ever attached to one. That form returns an empty set for a release that CI passed.

RUN_LIMIT=100
RUNS="$(gh run list --commit "$FULL" --limit "$RUN_LIMIT" --json conclusion,status,name,databaseId,headSha,event 2>/dev/null || true)"
if [ -z "$RUNS" ]; then
  echo "ci-status: gh returned nothing for ${FULL:0:12} -- cannot compare" >&2
  exit 2
fi

# A TRUNCATED PAGE IS NOT A COMPLETE SET, and this script's whole claim is about the
# COMPLETE set: "all runs concluded success". `gh run list` defaults to 20 and silently
# returns the newest page, so 20 green runs printed OK while an older failure sat
# unseen. Raising the limit alone only MOVES the boundary -- the guard is refusing when
# the count reaches it, so the number can be generous without being load-bearing.
RETURNED="$(printf '%s' "$RUNS" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))' 2>/dev/null || echo x)"
case "$RETURNED" in
  ''|*[!0-9]*)
    echo "ci-status: could not count the runs gh returned -- cannot compare" >&2
    exit 2 ;;
esac
if [ "$RETURNED" -ge "$RUN_LIMIT" ]; then
  echo "ci-status: gh returned $RETURNED runs, the query limit -- the set may be truncated, cannot compare" >&2
  exit 2
fi


# TWO stdin redirections on one command is a silent disaster: `python3 - <<'PY' <<<"$RUNS"`
# makes the LAST one win, so python reads the JSON as its SCRIPT. A JSON array of objects is a
# valid Python list literal, so it evaluates, does nothing, and EXITS 0 — the checker built to
# stop false passes was a false pass in every arm. Caught only because a known-red commit and a
# commit with no runs both reported 0. Pass the payload by PATH; stdin has one slot.
RUNS_FILE="$(mktemp)"
trap 'broca_exit_guard rm -f "$RUNS_FILE"' EXIT
printf '%s' "$RUNS" > "$RUNS_FILE"

python3 - "$FULL" "$RUNS_FILE" "$@" <<'PY'
import json, subprocess, sys
full = sys.argv[1]
with open(sys.argv[2]) as fh:
    runs = json.load(fh)

# THE REFUSAL THIS SCRIPT EXISTS FOR. An empty set means "no run matched", and the two causes --
# CI genuinely has not started, and the query failed to match -- produce the same empty list.
# Neither is a pass, and reporting either as one is how a red sha reaches a tag.
if not runs:
    print(f"ci-status: NO RUNS for {full[:12]} -- cannot compare", file=sys.stderr)
    print("  either CI has not started, or nothing matched. Both are refusals, not passes.",
          file=sys.stderr)
    raise SystemExit(2)

print(f"    commit {full[:12]}   runs {len(runs)}")
required = sys.argv[3:]
event = None
if required[:1] == ["--event"]:
    if len(required) < 2 or not required[1]:
        print("ci-status: --event needs an event name", file=sys.stderr)
        raise SystemExit(2)
    event = required[1]
    required = required[2:]
required_jobs = {}
while required[:1] == ["--require-job"]:
    if len(required) < 3 or any(not name or name.startswith("--") for name in required[1:3]):
        print("ci-status: --require-job needs a workflow name and a job name", file=sys.stderr)
        raise SystemExit(2)
    workflow, job = required[1:3]
    required_jobs.setdefault(workflow, set()).add(job)
    required = required[3:]
only = bool(required) and required[0] == "--only"
if only:
    required = required[1:]
required = set(required) | required_jobs.keys()
if only and not required:
    print("ci-status: --only needs at least one workflow name", file=sys.stderr)
    raise SystemExit(2)
if any(r.get("headSha") != full for r in runs):
    print("ci-status: a returned run names a different commit -- cannot compare", file=sys.stderr)
    raise SystemExit(2)
if event is not None:
    for r in runs:
        if r.get("event") != event:
            print(f"      ignored {r.get('event') or '-'} run: {r.get('name', '')[:38]} "
                  f"({r.get('conclusion') or r.get('status') or '-'})")
    runs = [r for r in runs if r.get("event") == event]
# A green unrelated workflow cannot stand in for a missing required workflow, and a run for
# another event cannot stand in for a missing run of the required event.
missing = required - {r.get("name") for r in runs}
if missing:
    suffix = f" (no {event} run)" if event is not None else ""
    print("ci-status: missing required workflows: " + ", ".join(sorted(missing)) + suffix,
          file=sys.stderr)
    raise SystemExit(2)
if not runs:
    print(f"ci-status: no {event} runs for {full[:12]} -- cannot compare", file=sys.stderr)
    raise SystemExit(2)
if only:
    runs = [r for r in runs if r.get("name") in required]
bad = []
for r in runs:
    concl = r.get("conclusion") or "-"
    print(f"      {r.get('status',''):12s} {concl:10s} {r.get('name','')[:38]}")
    if r.get("status") != "completed" or concl != "success":
        bad.append(r)

if bad:
    # A SHA THAT JUST LANDED VIA THE TRAIN CARRIES TWO RUNS OF THE SAME WORKFLOW, both
    # from `push`: one on the train ref, one on master after the fast-forward. So after
    # a train lands this refuses with "1 of 2 not concluded" until the master push run
    # finishes. When the master push reuses the train's green result it finishes in
    # seconds; when it runs the tests it must pass them like any other run.
    print(f"ci-status: {len(bad)} of {len(runs)} run(s) not concluded success", file=sys.stderr)
    raise SystemExit(1)

# A successful workflow can contain skipped jobs. Check the named jobs before reporting OK.
# The one skip accepted here is a master push that skipped its jobs because an earlier run
# had already passed them on this commit: its precheck job ("already_tested / check")
# succeeded, every job in it completed with success or skipped, and every required job is
# skipped. Even then, another run of the same workflow must have passed every required job.
PRECHECK_JOB = "already_tested / check"

for workflow in sorted(required_jobs):
    wanted = sorted(required_jobs[workflow])
    wf_runs = [run for run in runs if run.get("name") == workflow]
    direct = []
    skipped_only = []
    for run in wf_runs:
        run_id = run.get("databaseId")
        try:
            if type(run_id) is not int or run_id < 1:
                raise ValueError("invalid run ID")
            data = json.loads(subprocess.check_output(["gh", "run", "view", str(run_id), "--json", "jobs"], text=True))
            jobs = data.get("jobs") if isinstance(data, dict) else None
            if not isinstance(jobs, list) or not all(isinstance(job, dict) for job in jobs):
                raise ValueError("invalid jobs list")
        except (OSError, ValueError, subprocess.CalledProcessError) as error:
            print(f"ci-status: {workflow}: cannot read jobs for run {run_id}: {error}", file=sys.stderr)
            raise SystemExit(2)
        matched = {}
        for name in wanted:
            matches = [job for job in jobs if job.get("name") == name]
            if len(matches) != 1:
                print(f"ci-status: {workflow} run {run_id}: expected one {name} job, found {len(matches)}", file=sys.stderr)
                raise SystemExit(2)
            matched[name] = matches[0]
        if all(job.get("status") == "completed" and job.get("conclusion") == "success"
               for job in matched.values()):
            direct.append(run)
            continue
        prechecks = [job for job in jobs if job.get("name") == PRECHECK_JOB]
        precheck_ok = (len(prechecks) == 1 and prechecks[0].get("status") == "completed"
                       and prechecks[0].get("conclusion") == "success")
        all_clean = all(job.get("status") == "completed" and job.get("conclusion") in ("success", "skipped")
                        for job in jobs)
        all_wanted_skipped = all(job.get("status") == "completed" and job.get("conclusion") == "skipped"
                                 for job in matched.values())
        if precheck_ok and all_clean and all_wanted_skipped:
            skipped_only.append(run)
            continue
        for name in wanted:
            job = matched[name]
            if job.get("status") != "completed" or job.get("conclusion") != "success":
                print(f"ci-status: {workflow} run {run_id}: {name} not concluded success "
                      f"({job.get('status')}, {job.get('conclusion')})", file=sys.stderr)
        raise SystemExit(1)
    if not direct:
        print(f"ci-status: {workflow}: required jobs were skipped in {len(skipped_only)} run(s) "
              "and passed in none", file=sys.stderr)
        raise SystemExit(1)
print(f"ci-status: OK ({len(runs)} run(s) success)")
PY
BROCA_EXIT_GUARD_FINISHED=1
