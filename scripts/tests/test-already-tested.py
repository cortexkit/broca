#!/usr/bin/env python3
"""Offline tests for master-push test reuse and the check watchers that read it.

Every GitHub API answer is a recorded JSON document served by a stub `gh` on PATH.
No real `gh` or network is used: the precheck step runs with a minimal PATH holding
only `python3` and the stub `gh`, and `release-ci-gate.sh` runs inside a scratch git
repository whose `origin` is another directory on local disk.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[2]
PRECHECK_YML = ROOT / ".github/workflows/already-tested.yml"
SHA = "0123456789abcdef0123456789abcdef01234567"
OTHER_SHA = "fedcba9876543210fedcba9876543210fedcba98"
REPO = "cortexkit/broca"
PRECHECK_JOB_NAME = "already_tested / check"
PRECHECK_ENV = {
    "GH_TOKEN": "fixture-token",
    "EVENT_NAME": "push",
    "REF": "refs/heads/master",
    "COMMIT_SHA": SHA,
    "RUN_ID": "999",
    "REPOSITORY": REPO,
    "WORKFLOW_FILE": "ci.yml",
}


def load_precheck():
    doc = yaml.load(PRECHECK_YML.read_text(), Loader=yaml.BaseLoader)
    run = doc["jobs"]["check"]["steps"][0]["run"]
    lines = run.splitlines()
    assert lines[0].strip() == "python3 - <<'PY'" and lines[-1].strip() == "PY", lines[:2]
    source = "\n".join(lines[1:-1]) + "\n"
    namespace = {"__name__": "precheck_under_test"}
    exec(compile(source, str(PRECHECK_YML), "exec"), namespace)
    return doc, run, namespace


def run_record(run_id, sha=SHA, status="completed", conclusion="success",
               path=".github/workflows/ci.yml@refs/heads/train/release", repo=REPO,
               event="push"):
    branch = path.split("@", 1)[1] if "@" in path else "train/release"
    return {
        "id": run_id,
        "head_sha": sha,
        "status": status,
        "conclusion": conclusion,
        "path": path,
        "head_branch": branch,
        "event": event,
        "html_url": f"https://github.com/{repo}/actions/runs/{run_id}",
        "repository": {"full_name": repo},
    }


def job_record(name, status="completed", conclusion="success", run_id=1):
    return {"name": name, "status": status, "conclusion": conclusion, "run_id": run_id}


def ci_jobs(lane_conclusion="success", summary_conclusion="success", precheck_conclusion="success"):
    names = [
        "Lint (ubuntu)", "Lint (windows)",
        "fixtures / Fixtures (Linux)", "fixtures / Fixtures (Windows)",
        "Store contention (macos)", "Operator scripts",
        "Archive (ubuntu)", "Archive (windows)",
        *[f"Integration ({os_name} {shard}/4)" for os_name in ("ubuntu", "windows")
          for shard in (1, 2, 3, 4)],
        "Real Linux ELF deployment", "Production features and MSRV",
        "Lib/bin/doc (ubuntu)", "Lib/bin/doc (windows)",
    ]
    return [
        job_record(PRECHECK_JOB_NAME, conclusion=precheck_conclusion),
        *[job_record(name, conclusion=lane_conclusion) for name in names],
        job_record("Test (ubuntu)", conclusion=summary_conclusion),
        job_record("Test (windows)", conclusion=summary_conclusion),
    ]


def windows_jobs(lane_conclusion="success", precheck_conclusion="success"):
    return [
        job_record(PRECHECK_JOB_NAME, conclusion=precheck_conclusion),
        job_record("Native release suites (x64)", conclusion=lane_conclusion),
        job_record("Native release suites (arm64)", conclusion=lane_conclusion),
    ]


def macos_jobs(lane_conclusion="success", precheck_conclusion="success"):
    return [
        job_record(PRECHECK_JOB_NAME, conclusion=precheck_conclusion),
        job_record("macOS 15 (libraries)", conclusion=lane_conclusion),
        job_record("macOS 15 (real service)", conclusion=lane_conclusion),
        job_record("macOS 15 Intel (libraries)", conclusion=lane_conclusion),
        job_record("macOS 15 Intel (real service)", conclusion=lane_conclusion),
    ]


def runs_reply(runs):
    return {"rc": 0, "body": {"total_count": len(runs), "workflow_runs": runs}}


def jobs_reply(jobs, total=None):
    return {"rc": 0, "body": {"total_count": len(jobs) if total is None else total, "jobs": jobs}}


def runs_path(workflow_file, sha=SHA):
    return (f"repos/{REPO}/actions/workflows/{workflow_file}/runs"
            f"?head_sha={sha}&event=push&per_page=100")


def jobs_path(run_id):
    return f"repos/{REPO}/actions/runs/{run_id}/jobs?per_page=100"


GH_STUB = r'''#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
with open(os.environ["GH_CALLS"], "a", encoding="utf-8") as log:
    log.write(json.dumps(args) + "\n")
if len(args) != 2 or args[0] != "api":
    sys.stderr.write("stub gh: unexpected arguments (no POST fields or subcommands allowed): %r\n" % (args,))
    sys.exit(97)
table = json.loads(open(os.environ["GH_FIXTURES"], encoding="utf-8").read())
entry = table.get(args[1])
if entry is None:
    sys.stderr.write("stub gh: no recorded answer for %s\n" % args[1])
    sys.exit(98)
sys.stderr.write(entry.get("stderr", ""))
body = entry.get("body", "")
sys.stdout.write(body if isinstance(body, str) else json.dumps(body))
sys.exit(entry.get("rc", 0))
'''


class PrecheckStepEndToEnd(unittest.TestCase):
    """Run the real bash step from already-tested.yml against recorded API answers."""

    def setUp(self):
        _, self.run_block, _ = load_precheck()

    def run_step(self, api_table, **env_overrides):
        with tempfile.TemporaryDirectory(prefix="precheck-step-") as tmp:
            root = Path(tmp)
            bin_dir = root / "bin"
            bin_dir.mkdir()
            (bin_dir / "python3").symlink_to(sys.executable)
            gh = bin_dir / "gh"
            gh.write_text(GH_STUB)
            gh.chmod(0o755)
            fixtures = root / "api.json"
            fixtures.write_text(json.dumps(api_table))
            calls = root / "calls.jsonl"
            output = root / "github_output"
            output.write_text("")
            env = {
                "PATH": str(bin_dir),
                "HOME": str(root),
                "PYTHONDONTWRITEBYTECODE": "1",
                "GH_TOKEN": "fixture-token",
                "GH_CALLS": str(calls),
                "GH_FIXTURES": str(fixtures),
                "GITHUB_OUTPUT": str(output),
                **PRECHECK_ENV,
            }
            env.update(env_overrides)
            # Drop overrides that remove a key when passed as None.
            for key in [k for k, value in env.items() if value is None]:
                del env[key]
            proc = subprocess.run(
                ["/bin/bash", "-c", self.run_block],
                env=env, text=True, capture_output=True, timeout=20,
            )
            written = output.read_text()
            gh_calls = [json.loads(line) for line in calls.read_text().splitlines()] \
                if calls.exists() else []
            return proc, written, gh_calls

    def assert_skips(self, result):
        proc, written, calls = result
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(written, "already_tested=true\n", proc.stdout + proc.stderr)
        return calls

    def assert_tests_run(self, result):
        proc, written, calls = result
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(written, "already_tested=false\n", proc.stdout + proc.stderr)
        return calls

    def test_master_push_reuses_an_earlier_real_success(self):
        prior = run_record(501)
        table = {
            runs_path("ci.yml"): runs_reply([prior]),
            jobs_path(501): jobs_reply(ci_jobs()),
        }
        calls = self.assert_skips(self.run_step(table))
        # Two GET calls (runs + jobs), each fast: the other jobs never wait on retries.
        self.assertEqual(calls, [["api", runs_path("ci.yml")], ["api", jobs_path(501)]])

    def test_a_run_that_passed_in_its_second_attempt_counts_beside_this_one(self):
        # GitHub leaves such a run out of a list filtered by status for a while, so the check
        # asks for all runs of the commit and finds itself, still going, among them.
        this_one = run_record(999, status="in_progress", conclusion=None)
        repeated = dict(run_record(504), run_attempt=2)
        table = {
            runs_path("ci.yml"): runs_reply([this_one, repeated]),
            jobs_path(504): jobs_reply(ci_jobs()),
        }
        calls = self.assert_skips(self.run_step(table))
        self.assertEqual(calls, [["api", runs_path("ci.yml")], ["api", jobs_path(504)]])

    def test_each_workflow_checks_its_own_workflow_file_and_jobs(self):
        for workflow_file, jobs in (
            ("ci.yml", ci_jobs()),
            ("native-release-windows.yml", windows_jobs()),
            ("oldest-macos.yml", macos_jobs()),
        ):
            with self.subTest(workflow_file=workflow_file):
                prior = run_record(
                    502, path=f".github/workflows/{workflow_file}@refs/heads/train/v0.4.0",
                )
                table = {
                    runs_path(workflow_file): runs_reply([prior]),
                    jobs_path(502): jobs_reply(jobs),
                }
                self.assert_skips(self.run_step(table, WORKFLOW_FILE=workflow_file))

                # The API returning a run from another workflow file is not proof.
                other = "native-release-windows.yml" if workflow_file != "native-release-windows.yml" else "ci.yml"
                wrong = dict(prior, path=f".github/workflows/{other}@refs/heads/train/v0.4.0")
                table[runs_path(workflow_file)] = runs_reply([wrong])
                self.assert_tests_run(self.run_step(table, WORKFLOW_FILE=workflow_file))

    def test_oldest_macos_requires_every_named_lane_to_have_run_and_passed(self):
        workflow_file = "oldest-macos.yml"
        prior = run_record(503, path=f".github/workflows/{workflow_file}")
        table = {runs_path(workflow_file): runs_reply([prior])}
        jobs = macos_jobs()
        for index, job in enumerate(jobs[1:], start=1):
            for conclusion in ("missing", "skipped", "failure"):
                with self.subTest(lane=job["name"], conclusion=conclusion):
                    replacement = (job_record("Unrelated job") if conclusion == "missing"
                                   else dict(job, conclusion=conclusion))
                    table[jobs_path(503)] = jobs_reply([*jobs[:index], replacement, *jobs[index + 1:]])
                    calls = self.assert_tests_run(self.run_step(table, WORKFLOW_FILE=workflow_file))
                    self.assertEqual(calls, [["api", runs_path(workflow_file)], ["api", jobs_path(503)]])

        # All named lanes passed, but the other job still needs to pass too.
        table[jobs_path(503)] = jobs_reply(jobs + [job_record("Unrelated job", conclusion="failure")])
        self.assert_tests_run(self.run_step(table, WORKFLOW_FILE=workflow_file))

    def test_outside_master_pushes_the_api_is_never_queried(self):
        outside = [
            {"EVENT_NAME": "push", "REF": "refs/heads/train/release"},
            {"EVENT_NAME": "push", "REF": "refs/heads/main"},
            {"EVENT_NAME": "push", "REF": "refs/heads/master-next"},
            {"EVENT_NAME": "push", "REF": "refs/tags/v0.4.0"},
            {"EVENT_NAME": "pull_request", "REF": "refs/pull/12/merge"},
            {"EVENT_NAME": "schedule", "REF": "refs/heads/master"},
            {"EVENT_NAME": "workflow_dispatch", "REF": "refs/heads/master"},
            {"EVENT_NAME": "workflow_call", "REF": "refs/heads/master"},
            {"EVENT_NAME": "push", "REF": "refs/heads/master", "COMMIT_SHA": "abc123"},
            {"EVENT_NAME": "push", "REF": "refs/heads/master", "WORKFLOW_FILE": "../other.yml"},
        ]
        # Serve a valid green prior run anyway: it must still not be used.
        table = {
            runs_path("ci.yml"): runs_reply([run_record(501)]),
            jobs_path(501): jobs_reply(ci_jobs()),
        }
        for override in outside:
            with self.subTest(override=override):
                calls = self.assert_tests_run(self.run_step(table, **override))
                self.assertEqual(calls, [], f"gh was called outside a master push: {calls}")

    def test_api_failures_and_malformed_answers_run_tests_and_exit_zero(self):
        cases = {
            "rate limit": {runs_path("ci.yml"): {"rc": 1, "body": "", "stderr": "HTTP 403 rate limit"}},
            "forbidden": {runs_path("ci.yml"): {"rc": 1, "body": "", "stderr": "HTTP 403 Forbidden"}},
            "server error": {runs_path("ci.yml"): {"rc": 1, "body": "", "stderr": "HTTP 502 Bad Gateway"}},
            "invalid json": {runs_path("ci.yml"): {"rc": 0, "body": "{not json"}},
            "list instead of object": {runs_path("ci.yml"): {"rc": 0, "body": [1, 2]}},
            "missing workflow_runs": {runs_path("ci.yml"): {"rc": 0, "body": {"total_count": 0}}},
            "workflow_runs null": {
                runs_path("ci.yml"): {"rc": 0, "body": {"total_count": 0, "workflow_runs": None}},
            },
            "truncated runs page": {
                runs_path("ci.yml"): {
                    "rc": 0, "body": {"total_count": 4, "workflow_runs": [run_record(501)]},
                },
                jobs_path(501): jobs_reply(ci_jobs()),
            },
            "jobs endpoint fails": {
                runs_path("ci.yml"): runs_reply([run_record(501)]),
                jobs_path(501): {"rc": 1, "body": "", "stderr": "HTTP 500"},
            },
            "jobs page truncated": {
                runs_path("ci.yml"): runs_reply([run_record(501)]),
                jobs_path(501): jobs_reply(ci_jobs(), total=99),
            },
            "run id missing": {
                runs_path("ci.yml"): runs_reply([{k: v for k, v in run_record(501).items() if k != "id"}]),
            },
        }
        for label, table in cases.items():
            with self.subTest(case=label):
                # Even if partial replies contain a run that looks green, doubt tests everything.
                self.assert_tests_run(self.run_step(table))

    def test_cancelled_failed_running_and_wrong_sha_runs_all_run_tests(self):
        variants = [
            ("cancelled", run_record(601, conclusion="cancelled")),
            ("failure", run_record(602, conclusion="failure")),
            ("still running", run_record(603, status="in_progress", conclusion=None)),
            ("queued", run_record(604, status="queued", conclusion=None)),
            ("skipped run conclusion", run_record(605, conclusion="skipped")),
            ("another commit", run_record(606, sha=OTHER_SHA)),
            ("this run itself", run_record(999)),
            ("pull request, tested merged with master", run_record(607, event="pull_request")),
        ]
        table = {runs_path("ci.yml"): runs_reply([record for _, record in variants])}
        for run_id in (601, 602, 603, 604, 605, 606, 607):
            # Even an implausibly green job list on a failed/in-progress/wrong-sha run must not pass.
            table[jobs_path(run_id)] = jobs_reply(ci_jobs())
        calls = self.assert_tests_run(self.run_step(table))
        self.assertEqual(calls, [["api", runs_path("ci.yml")]],
                         "no jobs endpoint should be queried for disqualified runs")


class PrecheckDecisionTests(unittest.TestCase):
    """Decision matrix against recorded API replies, called in-process."""

    @classmethod
    def setUpClass(cls):
        _, _, cls.module = load_precheck()

    def decide(self, runs_with_jobs, **env_overrides):
        table = {runs_path("ci.yml"): runs_reply([r for r, _ in runs_with_jobs])}
        for run, jobs in runs_with_jobs:
            table[jobs_path(run["id"])] = {"rc": 0, "body": jobs}
        env = dict(PRECHECK_ENV, **env_overrides)

        def api(path):
            entry = table[path]
            if entry["rc"] != 0:
                raise RuntimeError(entry.get("stderr") or "recorded failure")
            body = entry["body"]
            return body if isinstance(body, (dict, list)) else json.loads(body)

        return self.module["decide"](env, api=api)

    def test_a_master_skip_run_is_never_proof_for_another_run(self):
        # A master run that skipped its jobs looks like this: precheck success,
        # summary jobs Test (ubuntu)/(windows) success, every test lane skipped.
        skip_jobs = ci_jobs(lane_conclusion="skipped", summary_conclusion="success")
        skip_run = run_record(700, path=".github/workflows/ci.yml@refs/heads/master")
        skip, _ = self.decide([(skip_run, {"total_count": len(skip_jobs), "jobs": skip_jobs})])
        self.assertFalse(skip, "a run that skipped its jobs vouched for another run")

        # Two skip runs pointing at each other still have no real run behind them.
        skip2 = run_record(701, path=".github/workflows/ci.yml@refs/heads/master")
        skip, _ = self.decide([
            (skip2, {"total_count": len(skip_jobs), "jobs": skip_jobs}),
            (skip_run, {"total_count": len(skip_jobs), "jobs": skip_jobs}),
        ])
        self.assertFalse(skip, "a chain of skip runs vouched for a commit nobody tested")

    def test_chain_of_skip_runs_over_the_recorded_api_never_skips(self):
        # Three consecutive master runs of the same commit where no run ever executed
        # tests: every recorded run concluded success with only skipped test lanes.
        payload = ci_jobs(lane_conclusion="skipped", summary_conclusion="success")
        runs = [run_record(rid, path=".github/workflows/ci.yml@refs/heads/master")
                for rid in (703, 702, 701)]
        table = {runs_path("ci.yml"): {"total_count": 3, "workflow_runs": runs}}
        for rid in (701, 702, 703):
            table[jobs_path(rid)] = {"total_count": len(payload), "jobs": payload}

        def api(path):
            return table[path]

        skip, _ = self.module["decide"](dict(PRECHECK_ENV), api=api)
        self.assertFalse(skip)

    def test_partial_skips_missing_jobs_and_only_precheck_runs_are_not_proof(self):
        # One lane skipped among real successes.
        partial = ci_jobs()
        partial[3] = job_record(partial[3]["name"], conclusion="skipped")
        # Only the precheck job ran and succeeded.
        only_precheck = [job_record(PRECHECK_JOB_NAME)]
        # Jobs still finishing even though run claims completed.
        unfinished = ci_jobs()
        unfinished[2] = job_record(unfinished[2]["name"], status="in_progress", conclusion=None)
        # A failed job inside a run claiming overall success.
        failed_job = ci_jobs()
        failed_job[5] = job_record(failed_job[5]["name"], conclusion="failure")

        for label, jobs in (
            ("partial skip", partial),
            ("only precheck", only_precheck),
            ("unfinished job", unfinished),
            ("failed job", failed_job),
        ):
            with self.subTest(case=label):
                payload = {"total_count": len(jobs), "jobs": jobs}
                skip, _ = self.decide([(run_record(710), payload)])
                self.assertFalse(skip, f"{label} counted as proof")

    def test_picks_the_real_run_even_when_a_newer_skip_run_is_listed_first(self):
        skip_jobs = ci_jobs(lane_conclusion="skipped", summary_conclusion="success")
        real_jobs = ci_jobs()
        skip_run = run_record(720, path=".github/workflows/ci.yml@refs/heads/master")
        real_run = run_record(719)
        skip, reason = self.decide([
            (skip_run, {"total_count": len(skip_jobs), "jobs": skip_jobs}),
            (real_run, {"total_count": len(real_jobs), "jobs": real_jobs}),
        ])
        self.assertTrue(skip, reason)
        self.assertIn("719", reason)
        self.assertNotIn("run 720 completed", reason)

    def test_tests_that_ran_and_passed_count_even_if_prior_precheck_job_failed(self):
        # In an earlier run the question itself failed, so tests ran and passed.
        jobs = ci_jobs(precheck_conclusion="failure")
        skip, reason = self.decide([
            (run_record(730), {"total_count": len(jobs), "jobs": jobs}),
        ])
        self.assertTrue(skip, reason)

    def test_candidate_cap_and_time_budget_bound_the_question(self):
        skipped_jobs = ci_jobs(lane_conclusion="skipped")
        candidates = [
            (run_record(800 + i), {"total_count": len(skipped_jobs), "jobs": skipped_jobs})
            for i in range(25)
        ]
        seen = []
        table = {runs_path("ci.yml"): runs_reply([r for r, _ in candidates])}
        for run, jobs in candidates:
            table[jobs_path(run["id"])] = {"rc": 0, "body": jobs}

        def api(path):
            seen.append(path)
            body = table[path]["body"]
            return body

        skip, _ = self.module["decide"](dict(PRECHECK_ENV), api=api)
        self.assertFalse(skip)
        self.assertEqual(len(seen), 1 + self.module["MAX_CANDIDATES"])

        # Clock already past the budget on the first candidate check: stop before jobs.
        ticks = iter([0.0, self.module["BUDGET_SECONDS"] + 1])
        seen.clear()
        skip, _ = self.module["decide"](
            dict(PRECHECK_ENV), api=api, clock=lambda: next(ticks),
        )
        self.assertFalse(skip)
        self.assertEqual(seen, [runs_path("ci.yml")])


CI_STATUS_GH_STUB = r'''#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
if args[:2] == ["run", "list"]:
    sys.stdout.write(open(os.environ["CI_STATUS_RUNS"], encoding="utf-8").read())
elif args[:2] == ["run", "view"] and "--json" in args and args[args.index("--json") + 1] == "jobs":
    table = json.loads(open(os.environ["CI_STATUS_JOBS"], encoding="utf-8").read())
    key = args[2]
    if key not in table:
        sys.exit(1)
    print(json.dumps({"jobs": table[key]}))
else:
    sys.stderr.write("unexpected gh invocation: %r\n" % (args,))
    sys.exit(97)
'''


class ReleaseGateAndCiStatusTests(unittest.TestCase):
    """scripts/ci-status.sh and scripts/release-ci-gate.sh on recorded push runs."""

    WINDOWS = "Windows native release suites"
    WINDOWS_JOBS = (
        "--require-job", "Windows native release suites", "Native release suites (x64)",
        "--require-job", "Windows native release suites", "Native release suites (arm64)",
    )

    def run_gate(self, runs, jobs_by_id, args=None):
        with tempfile.TemporaryDirectory(prefix="ci-status-reuse-") as tmp:
            root = Path(tmp)
            origin = root / "origin.git"
            work = root / "work"
            work.mkdir()
            subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
            subprocess.run(["git", "init", "-q", "-b", "master", str(work)], check=True)
            for rel in ("scripts/release-ci-gate.sh", "scripts/ci-status.sh", "scripts/lib/exit-guard.sh"):
                dest = work / rel
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(ROOT / rel, dest)
            (work / ".gitignore").write_text("/target/\n")
            subprocess.run(["git", "add", "."], cwd=work, check=True)
            subprocess.run(
                ["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                 "-c", "core.hooksPath=/dev/null", "commit", "-qm", "fixture"],
                cwd=work, check=True,
            )
            sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=work, text=True).strip()
            subprocess.run(["git", "remote", "add", "origin", str(origin)], cwd=work, check=True)
            subprocess.run(["git", "push", "-q", "origin", "master"], cwd=work, check=True)

            runs_filled = [dict(r, headSha=sha) for r in runs]
            runs_file = root / "runs.json"
            runs_file.write_text(json.dumps(runs_filled))
            jobs_file = root / "jobs.json"
            jobs_file.write_text(json.dumps({str(k): v for k, v in jobs_by_id.items()}))

            bin_dir = root / "bin"
            bin_dir.mkdir()
            gh = bin_dir / "gh"
            gh.write_text(CI_STATUS_GH_STUB)
            gh.chmod(0o755)
            env = {
                **os.environ,
                "PATH": f"{bin_dir}:{os.environ['PATH']}",
                "PYTHONDONTWRITEBYTECODE": "1",
                "CI_STATUS_RUNS": str(runs_file),
                "CI_STATUS_JOBS": str(jobs_file),
            }
            argv = ["bash", "scripts/release-ci-gate.sh", sha] if args is None else (
                ["bash", "scripts/ci-status.sh", sha, *args]
            )
            return subprocess.run(argv, cwd=work, env=env, text=True, capture_output=True, timeout=20)

    @staticmethod
    def run_row(run_id, name, status="completed", conclusion="success", event="push"):
        return {"name": name, "databaseId": run_id, "status": status,
                "conclusion": conclusion, "event": event}

    def base_runs(self):
        return [
            self.run_row(101, "CI"),
            self.run_row(102, "CI"),
            self.run_row(201, self.WINDOWS),
            self.run_row(202, self.WINDOWS),
            self.run_row(401, 'Oldest macOS'),
            self.run_row(402, 'Oldest macOS'),
        ]

    def base_jobs(self):
        return {
            401: macos_jobs(),
            402: [job_record(PRECHECK_JOB_NAME),
                  job_record('${{ matrix.os_name }} (${{ matrix.part }})', conclusion='skipped')],
            201: [
                {"name": "Native release suites (x64)", "status": "completed", "conclusion": "success"},
                {"name": "Native release suites (arm64)", "status": "completed", "conclusion": "success"},
            ],
            # GitHub lists a skipped matrix job once, under its unfilled name.
            202: [
                {"name": PRECHECK_JOB_NAME, "status": "completed", "conclusion": "success"},
                {"name": "Native release suites (${{ matrix.arch }})", "status": "completed",
                 "conclusion": "skipped"},
            ],
        }

    def test_release_gate_passes_train_pass_plus_master_precheck_skip(self):
        result = self.run_gate(self.base_runs(), self.base_jobs())
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("ci-status: OK (6 run(s) success)", result.stdout)

    def test_release_needs_real_mac_tests_for_both_processors(self):
        for index, job in enumerate(macos_jobs()[1:], start=1):
            for conclusion in ('skipped', 'missing', 'failure'):
                with self.subTest(lane=job['name'], conclusion=conclusion):
                    jobs = self.base_jobs()
                    if conclusion == 'missing':
                        del jobs[401][index]
                    else:
                        jobs[401][index]['conclusion'] = conclusion
                    result = self.run_gate(self.base_runs(), jobs)
                    self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertIn(job['name'], result.stderr)
        jobs = self.base_jobs()
        jobs[401] = jobs[402]
        result = self.run_gate(self.base_runs(), jobs)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn('passed in none', result.stderr)

    def test_release_gate_still_refuses_unproven_partial_or_only_skipped_jobs(self):
        # Only skipped jobs anywhere: no run actually passed the native jobs.
        jobs = self.base_jobs()
        jobs[201] = [
            {"name": PRECHECK_JOB_NAME, "status": "completed", "conclusion": "success"},
            *[dict(job, conclusion="skipped") for job in jobs[201]],
        ]
        result = self.run_gate(self.base_runs(), jobs)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("passed in none", result.stderr)

        # Partial skip in master run (x64 ran, arm64 skipped): not an all-lanes precheck skip.
        jobs = self.base_jobs()
        jobs[202][1:] = [
            {"name": "Native release suites (x64)", "status": "completed", "conclusion": "success"},
            {"name": "Native release suites (arm64)", "status": "completed", "conclusion": "skipped"},
        ]
        result = self.run_gate(self.base_runs(), jobs)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("Native release suites (arm64) not concluded success", result.stderr)

        # Skipped master jobs whose precheck job did not succeed.
        for pre_conclusion in ("failure", "skipped", "cancelled"):
            jobs = self.base_jobs()
            jobs[202][0]["conclusion"] = pre_conclusion
            result = self.run_gate(self.base_runs(), jobs)
            self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

        # Precheck job missing from master run: no evidence the skip came from precheck.
        jobs = self.base_jobs()
        del jobs[202][0]
        result = self.run_gate(self.base_runs(), jobs)
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

        # Only the precheck ran and the run shows no other job: nothing says what was skipped.
        jobs = self.base_jobs()
        del jobs[202][1]
        result = self.run_gate(self.base_runs(), jobs)
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

        # A run that tested only one of the required jobs is refused (exit 2, cannot compare).
        jobs = self.base_jobs()
        jobs[202][1:] = [
            {"name": "Native release suites (x64)", "status": "completed", "conclusion": "success"},
        ]
        result = self.run_gate(self.base_runs(), jobs)
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

    def test_unconcluded_or_failed_push_runs_still_refuse(self):
        for status, conclusion in (
            ("in_progress", None),
            ("queued", None),
            ("completed", "cancelled"),
            ("completed", "failure"),
        ):
            with self.subTest(status=status, conclusion=conclusion):
                runs = self.base_runs()
                runs[3] = self.run_row(202, self.WINDOWS, status=status, conclusion=conclusion)
                result = self.run_gate(runs, self.base_jobs())
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_both_real_runs_passing_still_give_ok_and_schedule_ignored(self):
        jobs = self.base_jobs()
        jobs[202] = list(jobs[201])
        runs = self.base_runs() + [
            self.run_row(300, "CI", conclusion="failure", event="schedule"),
            self.run_row(301, self.WINDOWS, conclusion="failure", event="schedule"),
        ]
        result = self.run_gate(runs, jobs)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
