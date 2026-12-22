#!/usr/bin/env python3
"""Deployment acceptance distinguishes folderless refusals from scoped execution."""

from contextlib import redirect_stderr, redirect_stdout
import importlib.util
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from lib import acceptance_scoped as scoped
from lib import acceptance_contract as contract
from lib import recent_sessions as recent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def usage_records(root, *records):
    """Adds usage records to the fixture's run index, one for each (session, sent_at_ms)."""
    with sqlite3.connect(root / "run-index.db") as db:
        db.execute("CREATE TABLE IF NOT EXISTS export_facts "
                   "(export_seq INTEGER PRIMARY KEY AUTOINCREMENT, segment_json TEXT NOT NULL)")
        for session, sent_at_ms in records:
            db.execute("INSERT INTO export_facts (segment_json) VALUES (?)", (json.dumps({
                "kind": "model_attempt", "sent_at_ms": sent_at_ms,
                "session": {"harness": "core", "session": session}}),))


class RecentSessionsTests(unittest.TestCase):
    def setUp(self):
        scratch = ROOT / "target/scratch"
        scratch.mkdir(parents=True, exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def names(self, after_ms=100):
        found = recent.recent_sessions(self.root, after_ms)
        return {names[2]: number for names, number in found.values()}

    def test_addresses_match_the_session_store(self):
        # Pinned from the formula in ARCHITECTURE.md, which names the folders of real sessions.
        self.assertEqual(recent.session_address("/w/project", "broca", "s1"), "bdc2cc75a92a46fc")

    def test_a_session_is_named_once_with_its_newest_request(self):
        usage_records(self.root, ("a", 101), ("b", 102), ("a", 103))
        self.assertEqual(self.names(), {"a": 3, "b": 2})
        (names, _), = [v for v in recent.recent_sessions(self.root, 102).values() if v[0][2] == "b"]
        self.assertEqual(names, ("broca-unscoped-v1", "core", "b"))

    def test_requests_from_before_the_moment_and_other_records_dont_count(self):
        usage_records(self.root, ("old", 99), ("now", 100))
        with sqlite3.connect(self.root / "run-index.db") as db:
            db.execute("INSERT INTO export_facts (segment_json) VALUES ('{\"terminal_reason\":\"completed\"}')")
        self.assertEqual(self.names(), {"now": 2})

    def test_the_search_goes_on_past_older_records_and_ends_at_a_chunk_without_a_recent_one(self):
        with patch.object(recent, "CHUNK", 2):
            usage_records(self.root, ("missed", 101), ("x", 1), ("x", 1), ("x", 1), ("first", 101),
                          ("cut", 50), ("cut", 51), ("last", 102))
            self.assertEqual(self.names(), {"first": 5, "last": 8})

    def test_a_missing_database_is_an_error_and_is_not_created(self):
        with self.assertRaises(sqlite3.Error):
            self.names()
        self.assertFalse((self.root / "run-index.db").exists())


class ScopedTrafficTests(unittest.TestCase):
    def setUp(self):
        scratch = ROOT / "target/scratch"
        scratch.mkdir(parents=True, exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        usage_records(self.root)
        self.principal = {"kind": "reserved", "module_id": "core"}
        self.result = {"result": {"tool_call_id": "fixture-call", "is_error": False,
                                  "output": {"kind": "text", "text": "DO-NOT-PRINT-FIXTURE-CONTENT"}}}

    def store(self):
        usage_records(self.root, ("DO-NOT-PRINT-SESSION", 101))
        self.commands = []
        self.admission = {"run_id": "fixture-run", "storage": "store", "started_at_ms": 101,
                          "scope": {"principal": self.principal, "owner": self.principal,
                                    "ref": "fixture-worker", "epoch": 1}}
        self.messages = [
            {"ordinal": 1, "run": {"run_id": "fixture-run"},
             "message": {"role": "assistant", "content": []},
             "tool_calls": [{"tool_call_id": "fixture-call", "call_key": "fixture-key",
                             "dispatched_to": "aft", "indeterminate": False}]},
            {"ordinal": 2, "written_at": 102, "run": {"run_id": "fixture-run"},
             "message": {"role": "tool", "content": [dict(self.result["result"], type="tool_result")]}}
        ]
        self.calls = [{"tool_call_id": "fixture-call", "call_key": "fixture-key",
                       "dispatched_to": "aft", "outcome": "succeeded", "ordinal": 1}]

    def reply(self, command, timeout):
        self.commands.append(command)
        op = command[command.index("--op") + 1]
        if op == "session.read":
            result = {"messages": self.messages, "history_version": 1}
        elif op == "run.admission":
            result = self.admission
        else:
            self.assertEqual(op, "run.tool_calls")
            result = {"run_id": "fixture-run", "calls": self.calls}
        return subprocess.CompletedProcess(command, 0, json.dumps({"result": result}), "")

    def wait(self, timeout=0):
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            status = scoped.wait_for_traffic(self.root, 100, timeout, poll=1)
        self.assertNotIn("DO-NOT-PRINT", out.getvalue())
        return status, out.getvalue()

    def test_zero_examined_sessions_has_its_own_verdict(self):
        status, output = self.wait()
        self.assertEqual(status, 1)
        self.assertIn("could not examine any session", output)
        self.assertIn("examined_sessions=0 qualifying_results=0", output)
        self.assertNotIn("no scoped traffic", output)

    def test_wait_observes_new_traffic_and_stops_at_ten_minute_deadline(self):
        with patch.object(scoped, "invoke", side_effect=self.reply), \
                patch.object(scoped.time, "monotonic", return_value=0), \
                patch.object(scoped.time, "sleep", side_effect=lambda _: self.store()) as sleep:
            status, output = self.wait(timeout=600)
        self.assertEqual(status, 0, output)
        sleep.assert_called_once_with(1)
        (self.root / "run-index.db").unlink()
        usage_records(self.root)
        with patch.object(scoped.time, "monotonic", side_effect=[0, 0, 600]), \
                patch.object(scoped.time, "sleep") as sleep:
            status, output = self.wait(timeout=600)
        self.assertEqual(status, 1)
        self.assertIn("could not examine any session", output)
        sleep.assert_called_once_with(1)

    def test_all_scoped_errors_fail_with_codes_and_no_message_bodies(self):
        self.store()
        for output in ({"kind": "error", "code": "permission_denied", "message": "DO-NOT-PRINT"},
                       {"kind": "error", "message": "tool/route rejected: project_required — DO-NOT-PRINT"},
                       {"kind": "json", "value": {"error": {"code": "invalid_params", "message": "DO-NOT-PRINT"}}}):
            with self.subTest(output=output):
                result = dict(self.result["result"], type="tool_result", is_error=True, output=output)
                self.messages[1]["message"]["content"] = [result]
                with patch.object(scoped, "invoke", side_effect=self.reply):
                    status, text = self.wait()
                self.assertEqual(status, 1)
                self.assertIn("error_codes=", text)
                self.assertNotIn("no scoped traffic", text)
                self.assertIn(next(code for code in ("permission_denied", "project_required", "invalid_params")
                                   if code in json.dumps(output)), text)

    def test_synthetic_unknown_and_missing_error_flag_never_pass(self):
        self.store()
        complete = dict(self.result["result"], type="tool_result")
        for result, outcome in ((complete, "unknown"),
                                ({"tool_call_id": "fixture-call", "type": "tool_result"}, "succeeded"),
                                (dict(complete, output={"kind": "error"}), "succeeded")):
            with self.subTest(result=result, outcome=outcome):
                self.messages[1]["message"]["content"] = [result]
                self.calls[0]["outcome"] = outcome
                with patch.object(scoped, "invoke", side_effect=self.reply):
                    status, text = self.wait()
                self.assertEqual(status, 1)
                self.assertIn("error_codes=unclassified_error", text)

    def test_new_storage_only_success_uses_daemon_and_counts_examined_sessions(self):
        self.store()
        with patch.object(scoped, "invoke", side_effect=self.reply, create=True):
            status, output = self.wait()
        self.assertEqual(status, 0, output)
        self.assertIn("examined_sessions=1 qualifying_results=1", output)
        for command in self.commands:
            self.assertEqual(command[command.index("--project-root") + 1], "broca-unscoped-v1")
            self.assertEqual(command[command.index("--harness") + 1], "core")
            self.assertEqual(command[command.index("--session") + 1], "DO-NOT-PRINT-SESSION")
        params = json.loads(self.commands[0][-1])
        self.assertTrue(params["include_display_facts"])
        self.assertEqual(params["limit"], 500)

    def test_new_storage_empty_read_is_no_traffic_with_counts(self):
        self.store()
        self.messages = []
        with patch.object(scoped, "invoke", side_effect=self.reply):
            status, output = self.wait()
        self.assertEqual(status, 1)
        self.assertIn("no scoped traffic was seen", output)
        self.assertIn("examined_sessions=1 qualifying_results=0", output)

    def test_new_storage_pre_restart_or_errored_results_never_count(self):
        self.store()
        for timestamp, error, outcome in ((100, False, "succeeded"), (99, False, "succeeded"),
                                           (102, True, "failed"), (102, False, "indeterminate")):
            with self.subTest(timestamp=timestamp, error=error, outcome=outcome):
                self.messages[1]["written_at"] = timestamp
                self.messages[1]["message"]["content"][0]["is_error"] = error
                self.calls[0]["outcome"] = outcome
                with patch.object(scoped, "invoke", side_effect=self.reply):
                    status, output = self.wait()
                self.assertEqual(status, 1, output)
                self.assertIn("examined_sessions=1 qualifying_results=0", output)

    def test_new_storage_requires_real_scope_and_recorded_aft_dispatch(self):
        self.store()
        variants = [dict(self.admission, started_at_ms=100),
                    dict(self.admission, scope=dict(self.admission["scope"], principal={"kind": "direct"})),
                    dict(self.admission, scope=dict(self.admission["scope"], owner={"kind": "direct"})),
                    dict(self.admission, scope=dict(self.admission["scope"], ref=""))]
        original = self.admission
        for admission in variants:
            self.admission = admission
            with self.subTest(admission=admission), patch.object(scoped, "invoke", side_effect=self.reply):
                status, output = self.wait()
            self.assertEqual(status, 1, output)
        self.admission = original
        self.calls[0]["dispatched_to"] = "other-module"
        with patch.object(scoped, "invoke", side_effect=self.reply):
            self.assertEqual(self.wait()[0], 1)

    def test_new_storage_missing_scope_is_could_not_tell_not_no_traffic(self):
        self.store()
        del self.admission["scope"]
        with patch.object(scoped, "invoke", side_effect=self.reply):
            status, output = self.wait()
        self.assertEqual(status, 1)
        self.assertIn("could not tell", output)
        self.assertIn("this daemon's run.admission serves no scope", output)
        self.assertNotIn("no scoped traffic", output)

    def test_failed_daemon_read_reports_could_not_tell_with_error(self):
        self.store()
        failure = subprocess.CompletedProcess([], 7, '{"error":{"code":"unavailable"}}', "DO-NOT-PRINT")
        with patch.object(scoped, "invoke", return_value=failure):
            status, output = self.wait()
        self.assertEqual(status, 1)
        self.assertIn("could not tell", output)
        self.assertIn("session.read: client exited 7 code=unavailable", output)
        self.assertIn("examined_sessions=0 qualifying_results=0 could_not_tell=1", output)
        self.assertNotIn("no scoped traffic", output)

    def test_new_storage_pages_keep_call_identity_across_boundaries(self):
        self.store()
        original = self.reply

        def reply(command, timeout):
            if command[command.index("--op") + 1] != "session.read":
                return original(command, timeout)
            self.commands.append(command)
            params = json.loads(command[-1])
            page = ({"messages": self.messages[:1], "next_from_ordinal": 2, "history_version": 1}
                    if params.get("from_ordinal") == 1 else {"messages": self.messages[1:], "history_version": 1})
            return subprocess.CompletedProcess(command, 0, json.dumps({"result": page}), "")

        with patch.object(scoped, "invoke", side_effect=reply):
            status, output = self.wait()
        self.assertEqual(status, 0, output)
        # The newest page first, then the page before it for the call that the result answers.
        self.assertNotIn("from_ordinal", json.loads(self.commands[0][-1]))
        self.assertEqual(json.loads(self.commands[1][-1])["from_ordinal"], 1)
        self.assertEqual(json.loads(self.commands[1][-1])["history_version"], 1)

    def test_new_storage_reads_only_back_to_the_restart(self):
        # A long history: only its newest page holds messages written after the restart, so
        # the check reads that page alone, never the history before it.
        self.store()
        old = {"ordinal": 1, "written_at": 50, "message": {"role": "user", "content": []}}
        for message, ordinal in zip(self.messages, (1000, 1001)):
            message["ordinal"] = ordinal
        self.messages[0]["written_at"] = 99
        self.messages.insert(0, old)
        original = self.reply

        def reply(command, timeout):
            if command[command.index("--op") + 1] != "session.read":
                return original(command, timeout)
            self.commands.append(command)
            params = json.loads(command[-1])
            rows = self.messages[1:] if "from_ordinal" not in params else self.messages[:1]
            return subprocess.CompletedProcess(
                command, 0, json.dumps({"result": {"messages": rows, "history_version": 1}}), "")

        with patch.object(scoped, "invoke", side_effect=reply):
            status, output = self.wait()
        self.assertEqual(status, 0, output)
        reads = [command for command in self.commands
                 if command[command.index("--op") + 1] == "session.read"]
        self.assertEqual(len(reads), 1, reads)


class DeployScopedTests(unittest.TestCase):
    def setUp(self):
        suite = load("scoped_deploy_fixture", "scripts/test-deploy.py")
        self.fixture = suite.DeployTests("test_failed_worker_admission_never_publishes")
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)

    def test_scoped_leg_runs_after_both_turns_with_recorded_restart_boundary(self):
        result = self.fixture.deploy()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.fixture.assert_gated_steps(["ensure-origin", "place", "verify", "accept", "worker-accept", "scoped-accept", "publish"])
        records = dict(self.fixture.records())
        args = records["scoped-accept"]
        self.assertEqual(args[0], "--placement-report")
        report = json.loads(Path(args[1]).read_text())
        self.assertGreater(report["restart_observed_at_ms"], 0)
        self.assertEqual(records["worker-accept"], args)

    def test_scoped_leg_failure_blocks_publication_and_reports_rollback(self):
        result = self.fixture.deploy(FAIL_STEP="scoped-accept")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.fixture.assert_gated_steps(["ensure-origin", "place", "verify", "accept", "worker-accept", "scoped-accept"])
        self.assertIn("SCOPED DISPATCH ACCEPTANCE FAILED; not publishing", result.stdout + result.stderr)
        self.assertIn("Rollback:", result.stdout + result.stderr)

    def test_direct_refusal_warns_and_runs_both_other_checks_without_claiming_pass(self):
        result = self.fixture.deploy(ACCEPT_STATUS="3")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.fixture.assert_gated_steps(["ensure-origin", "place", "verify", "accept", "worker-accept", "scoped-accept", "publish"])
        self.assertIn("WARNING -- direct tool acceptance: TOOL REFUSED (project_required), exit 3",
                      result.stdout + result.stderr)
        self.assertIn("acceptance direct: TOOL REFUSED (project_required); worker: PASS; scoped: PASS", result.stdout)
        self.assertNotIn("acceptance PASS", result.stdout)

    def test_direct_real_failure_still_stops_other_checks_and_publication(self):
        result = self.fixture.deploy(ACCEPT_STATUS="1")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.fixture.assert_gated_steps(["ensure-origin", "place", "verify", "accept"])
        self.assertIn("LIVE ACCEPTANCE FAILED", result.stdout + result.stderr)


class DirectTurnTests(unittest.TestCase):
    def setUp(self):
        suite = load("direct_turn_fixture", "scripts/test-turn-harnesses.py")
        self.fixture = suite.TurnHarnesses("test_acceptance_completed_tool_turn_still_passes")
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.placed = self.fixture.home / ".local/share/cortexkit/bin/ck-broca"
        self.placed.write_text("bind-no-project/v1\n")
        client = self.fixture.root / "target/release/broca-session"
        client.write_text('''#!/usr/bin/env python3
import json, os, sys
if "describe" in sys.argv:
    print(json.dumps({"result": {"capabilities": []}}))
elif "fixture/refused" in sys.argv:
    if os.environ.get("AFTER_CALL"):
        print("TOOL_CALL seq=1 id=fixture-call name=read")
    print("ERROR send: subc rejected: " + os.environ["SEND_CODE"] + " — routing refusal")
    sys.exit(1)
else:
    if not os.environ.get("NO_DISPATCH"):
        print("TOOL_CALL seq=1 id=fixture-call name=read")
    if not os.environ.get("NO_RESULT"):
        print("TOOL_RESULT seq=2 id=fixture-call is_error=" + os.environ.get("TOOL_ERROR", "true")
              + " text=" + os.environ.get("TOOL_TEXT", ""))
    if not os.environ.get("NO_COMPLETE"):
        print("RUN_FINISHED reason=Completed")
''')

    def run_turn(self, **env):
        return self.fixture.run_script("acceptance-turn.sh", BROCA_BIN=str(self.placed),
                                       ACCEPTANCE_MODELS="fixture/model", **env)

    def test_quota_rotation_requires_an_actual_success_and_no_prior_dispatch(self):
        for code, second, dispatched, expected in (
            ("account_limit_exhausted", True, False, 0),
            ("account_limit_exhausted", False, False, 2),
            ("account_limit_exhausted", True, True, 1),
            ("open_failed", True, False, 1),
        ):
            with self.subTest(code=code, second=second, dispatched=dispatched):
                result = self.fixture.run_script(
                    "acceptance-turn.sh", BROCA_BIN=str(self.placed),
                    ACCEPTANCE_MODELS="fixture/refused" + (" fixture/model" if second else ""),
                    SEND_CODE=code, AFTER_CALL="yes" if dispatched else "", TOOL_ERROR="false",
                )
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                self.assertEqual("acceptance-turn: PASS" in result.stdout, expected == 0)

    def test_project_required_has_distinct_verdict_and_exit_code(self):
        for text in (contract.PROJECT_REQUIRED, "tool/route rejected: project_required — newer explanation"):
            with self.subTest(text=text):
                result = self.run_turn(TOOL_TEXT=text)
                self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
                self.assertIn("acceptance-turn: TOOL REFUSED (project_required) -- the test session has no scope, "
                              "so the tool module refused its route; dispatch, result and run completion worked", result.stdout)
                self.assertNotIn("acceptance-turn: PASS", result.stdout)
                self.assertNotIn("acceptance-turn: FAILED", result.stdout + result.stderr)

    def test_successful_result_still_passes_on_declared_and_legacy_builds(self):
        for declaration in ("bind-no-project/v1", "legacy"):
            with self.subTest(declaration=declaration):
                self.placed.write_text(declaration + "\n")
                result = self.run_turn(TOOL_ERROR="false")
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_other_tool_errors_fail_with_the_result_text(self):
        for text in (contract.PROJECT_REQUIRED.replace("project_required", "permission_denied"),
                     "project_required", "is_error=false"):
            with self.subTest(text=text):
                result = self.run_turn(TOOL_TEXT=text)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertIn("TOOL RESULT ERRORED -- " + text, result.stderr)

    def test_project_required_is_not_a_pass_on_legacy_builds_either(self):
        self.placed.write_text("legacy\n")
        result = self.run_turn(TOOL_TEXT=contract.PROJECT_REQUIRED)
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)

    def test_missing_dispatch_result_or_completion_still_fails(self):
        for missing in ("NO_DISPATCH", "NO_RESULT", "NO_COMPLETE"):
            with self.subTest(missing=missing):
                result = self.run_turn(TOOL_ERROR="false", **{missing: "1"})
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_project_required_without_completed_run_is_a_failure(self):
        result = self.run_turn(TOOL_TEXT=contract.PROJECT_REQUIRED, NO_COMPLETE="1")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("RUN DID NOT COMPLETE", result.stderr)
        self.assertNotIn("acceptance-turn: TOOL REFUSED", result.stdout)

    def test_role_describe_declaration_is_used_when_available(self):
        with patch.dict(contract.os.environ, {"BROCA_BIN": "/not-a-placed-binary"}), \
                patch.object(contract.subprocess, "run") as probe:
            self.assertTrue(contract.bind_no_project({"capabilities": [contract.NO_PROJECT]}))
        probe.assert_not_called()

    def test_a_later_success_does_not_hide_another_tool_error(self):
        output = ("TOOL_RESULT seq=2 id=one is_error=true text=other refusal\n"
                  "TOOL_RESULT seq=3 id=two is_error=false text=ok\n")
        self.assertEqual(contract.tool_result_verdict(output), (1, "TOOL RESULT ERRORED -- other refusal"))


class WorkerTrafficFixture(unittest.TestCase):
    def setUp(self):
        self.worker = load("worker_traffic_fixture", "scripts/acceptance-worker-turn.py")
        scratch = ROOT / "target/scratch"
        scratch.mkdir(parents=True, exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        usage_records(self.root)
        self.fetches = [{"provider": "aft", "declarations_frozen": {"late_results": True}}]

    def wait(self, timeout=0):
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            status = self.worker.wait_for_worker(self.root, 100, timeout, poll=1)
        self.assertNotIn("DO-NOT-PRINT", out.getvalue())
        return status, out.getvalue()

class StoreWorkerTrafficTests(WorkerTrafficFixture):
    def setUp(self):
        super().setUp()
        self.admission = {"run_id": "DO-NOT-PRINT-RUN-ID", "session_class": "sidekick",
                          "started_at_ms": 101, "storage": "store",
                          "fetches": self.fetches}
        self.commands = []

    def store(self, sent_at_ms=101):
        usage_records(self.root, ("DO-NOT-PRINT-SESSION", sent_at_ms))

    def reply(self, command, timeout):
        self.commands.append(command)
        op = command[command.index("--op") + 1]
        if op == "session.head":
            return json.dumps({"result": {"last_run_state": {"run_id": self.admission["run_id"],
                                                              "state": "completed"}}})
        if op == "run.admission":
            return json.dumps({"result": self.admission})
        self.assertEqual(op, "run.status")
        return json.dumps({"result": {"state": "completed"}})

    def test_store_completed_sidekick_passes(self):
        self.store()
        with patch.object(self.worker, "invoke", side_effect=self.reply):
            status, output = self.wait()
        self.assertEqual(status, 0, output)
        self.assertIn("class=sidekick", output)
        self.assertEqual(len(self.commands), 3)

    def test_store_sessions_without_a_new_request_are_not_asked_again(self):
        # A session that holds no worker run is asked about once, then not again until it sends
        # another request: each question costs the daemon a read of the session, every poll.
        self.store()
        self.admission["session_class"] = "head"

        class Stop(Exception):
            pass

        sleeps = []

        def sleep(_):
            sleeps.append(1)
            if len(sleeps) == 2:
                raise Stop

        with patch.object(self.worker, "invoke", side_effect=self.reply), \
                patch.object(self.worker.time, "monotonic", return_value=0), \
                patch.object(self.worker.time, "sleep", side_effect=sleep), \
                self.assertRaises(Stop):
            self.wait(timeout=600)
        self.assertEqual(len(self.commands), 3, self.commands)

    def test_store_missing_frozen_declarations_fails(self):
        self.store()
        self.admission["fetches"] = [{"provider": "aft"}]
        with patch.object(self.worker, "invoke", side_effect=self.reply):
            status, output = self.wait()
        self.assertEqual(status, 1, output)
        self.assertIn("AFT fetch has no frozen result formats or late_results declaration", output)

    def test_unreadable_store_client_fails_without_echoing_its_error(self):
        self.store()
        for error in (FileNotFoundError("DO-NOT-PRINT-CLIENT"),
                      ValueError("DO-NOT-PRINT-DAEMON-REFUSAL")):
            with self.subTest(error=type(error).__name__), \
                    patch.object(self.worker, "invoke", side_effect=error):
                status, output = self.wait()
            self.assertEqual(status, 1, output)
            self.assertIn("unreadable_store_client", output)
            self.assertNotIn("PASS", output)

    def test_store_run_seen_going_is_asked_about_until_it_ends(self):
        # The run's end is written after the usage record of its last request.
        self.store()
        states = iter(("active", "completed"))

        def reply(command, timeout):
            if command[command.index("--op") + 1] != "run.status":
                return self.reply(command, timeout)
            return json.dumps({"result": {"state": next(states)}})

        with patch.object(self.worker, "invoke", side_effect=reply), \
                patch.object(self.worker.time, "monotonic", return_value=0), \
                patch.object(self.worker.time, "sleep") as sleep:
            status, output = self.wait(timeout=600)
        self.assertEqual(status, 0, output)
        sleep.assert_called_once()

    def test_store_requests_from_before_the_restart_need_no_client(self):
        self.store(sent_at_ms=99)
        with patch.object(self.worker, "invoke") as invoke:
            status, output = self.wait()
        self.assertEqual(status, 1, output)
        self.assertIn("no_worker_candidate", output)
        invoke.assert_not_called()

    def test_store_request_without_a_new_run_is_not_a_candidate_or_a_failure(self):
        # A head's idle warm-up sends a request after the restart but starts no run.
        self.store()
        self.admission["started_at_ms"] = 99
        with patch.object(self.worker, "invoke", side_effect=self.reply):
            status, output = self.wait()
        self.assertEqual(status, 1, output)
        self.assertIn("no_worker_candidate", output)

    def test_store_session_with_no_run_yet_is_skipped(self):
        self.store()
        with patch.object(self.worker, "invoke", return_value=json.dumps({"result": {}})):
            status, output = self.wait()
        self.assertEqual(status, 1, output)
        self.assertIn("no_worker_candidate", output)

    def test_missing_usage_records_are_named_and_not_created(self):
        (self.root / "run-index.db").unlink()
        status, output = self.wait()
        self.assertEqual(status, 1, output)
        self.assertIn("unreadable_usage_records", output)
        self.assertFalse((self.root / "run-index.db").exists())

    def test_store_start_boundary_and_class_are_checked_not_inferred_from_requests(self):
        self.store()
        for update in ({"started_at_ms": 100}, {"session_class": "head"}, {"session_class": None}):
            with self.subTest(update=update), patch.object(self.worker, "invoke", side_effect=self.reply):
                original = self.admission.copy()
                self.admission.update(update)
                status, output = self.wait()
                self.admission = original
            self.assertEqual(status, 1, output)
            self.assertIn("no_worker_candidate", output)

    def test_store_noncompleted_status_cannot_certify_admission(self):
        self.store()
        for state in ("active", "paused", "error", "interrupted", "DO-NOT-PRINT-STATUS"):
            head = {"last_run_state": {"run_id": self.admission["run_id"], "state": state}}
            with self.subTest(state=state), patch.object(self.worker, "invoke", side_effect=[
                    json.dumps({"result": head}), json.dumps({"result": self.admission}),
                    json.dumps({"result": {"state": state}})]):
                status, output = self.wait()
            self.assertEqual(status, 1, output)
            self.assertIn("worker_completion_timeout", output)

    def test_store_worker_passes_once_it_has_finished_two_steps(self):
        # Workers can run for an hour. The second step starts only after the first one's tool
        # results, so two finished steps show what a finished run would.
        self.store()
        for state, steps, passes in (("active", 1, False), ("active", 2, True), ("active", 40, True),
                                     ("active", None, False), ("active", True, False),
                                     ("paused", 2, False), ("error", 9, False)):
            head = {"last_run_state": {"run_id": self.admission["run_id"], "state": state}}
            with self.subTest(state=state, steps=steps), patch.object(self.worker, "invoke", side_effect=[
                    json.dumps({"result": head}), json.dumps({"result": self.admission}),
                    json.dumps({"result": {"state": state, "usage": {"steps": steps}}})]):
                status, output = self.wait()
            self.assertEqual(status, 0 if passes else 1, output)
            if passes:
                self.assertIn("admitted, 2 or more steps finished", output)

    def test_store_aft_declarations_cannot_be_borrowed_from_another_provider(self):
        self.store()
        self.admission["fetches"] = [{"provider": "other", "declarations_frozen": {"late_results": True}},
                                     {"provider": "aft"}]
        with patch.object(self.worker, "invoke", side_effect=self.reply):
            status, output = self.wait()
        self.assertEqual(status, 1, output)
        self.assertIn("AFT fetch has no frozen", output)

    def test_store_planless_worker_is_counted_but_does_not_certify_a_turn(self):
        self.store()
        self.admission["fetches"] = []
        with patch.object(self.worker, "invoke", side_effect=self.reply):
            status, output = self.wait()
        self.assertEqual(status, 1, output)
        self.assertIn("no_worker_candidate", output)
        self.assertIn("ignored_counts=mason:0,sidekick:1", output)


class WorkerMainTests(WorkerTrafficFixture):
    def run_main(self, *args):
        out = io.StringIO()
        argv = ["acceptance-worker-turn.py", "--state-root", str(self.root), *args]
        with patch.object(sys, "argv", argv), redirect_stdout(out), redirect_stderr(out):
            try:
                status = self.worker.main()
            except SystemExit as exit:
                status = exit.code
        return status, out.getvalue()

    def test_valid_restart_boundary_and_bounded_wait_are_required(self):
        report = self.root / "placement.json"
        cases = [({"other": "DO-NOT-PRINT"}, "0"),
                 ({"restart_observed_at_ms": "DO-NOT-PRINT"}, "0"),
                 ({"restart_observed_at_ms": True}, "0"), ({"restart_observed_at_ms": 0}, "0")]
        cases += [({"restart_observed_at_ms": 100}, timeout) for timeout in ("601", "-1", "nan", "inf")]
        for boundary, timeout in cases:
            with self.subTest(boundary=boundary, timeout=timeout), \
                    patch.object(self.worker, "invoke") as invoke:
                report.write_text(json.dumps(boundary))
                status, output = self.run_main("--placement-report", str(report), "--timeout", timeout)
                self.assertEqual(status, 1, output)
                self.assertIn("valid placement report restart boundary", output)
                self.assertNotIn("DO-NOT-PRINT", output)
                invoke.assert_not_called()
        status, output = self.run_main()
        self.assertEqual(status, 2, output)
        self.assertIn("--placement-report", output)

    def test_no_candidate_fails_and_names_both_classes(self):
        report = self.root / "placement.json"
        report.write_text('{"restart_observed_at_ms":100}')
        status, output = self.run_main("--placement-report", str(report), "--timeout", "0")
        self.assertEqual(status, 1, output)
        self.assertIn("no_worker_candidate", output)
        self.assertIn("classes=mason,sidekick candidates=0", output)

    def test_observation_defaults_to_ten_minutes(self):
        report = self.root / "placement.json"
        report.write_text('{"restart_observed_at_ms":100}')
        env = {key: value for key, value in os.environ.items() if key != "CARGO_TARGET_DIR"}
        with patch.object(self.worker, "wait_for_worker", return_value=1) as wait, \
                patch.dict(os.environ, env, clear=True):
            status, output = self.run_main("--placement-report", str(report))
        self.assertEqual(status, 1, output)
        wait.assert_called_once_with(self.root, 100, 600,
                                     session_bin=ROOT / "target/release/broca-session",
                                     subc=Path.home() / ".local/share/cortexkit/run/subc-connection.json")


class ScopedCommandTests(unittest.TestCase):
    def test_missing_restart_boundary_and_excessive_wait_fail_without_echoing_report(self):
        for report in ({"other": "DO-NOT-PRINT"}, {"restart_observed_at_ms": "DO-NOT-PRINT"},
                       {"restart_observed_at_ms": 100}):
            out = io.StringIO()
            with patch.object(scoped.sys, "argv", ["acceptance-scoped", "--placement-report", "fixture.json",
                                                   "--timeout", "601"]), \
                    patch.object(Path, "read_text", return_value=json.dumps(report)), \
                    patch.object(scoped, "wait_for_traffic") as wait, redirect_stderr(out):
                self.assertEqual(scoped.main(), 1)
            self.assertNotIn("DO-NOT-PRINT", out.getvalue())
            self.assertIn("invalid restart boundary", out.getvalue())
            wait.assert_not_called()


if __name__ == "__main__":
    unittest.main()
