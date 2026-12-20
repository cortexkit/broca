#!/usr/bin/env python3
"""A deployment reports the settled state of the exact runs seen resuming."""

import importlib.util
import json
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("deploy_fixture", SCRIPTS / "test-deploy.py")
assert spec is not None and spec.loader is not None
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)


class DeployResumeTests(fixture.DeployFixture):
    def deploy_with_status(self, state, **fields):
        return self.deploy("--no-publish", RUN_STATUS_REPLY=json.dumps({
            "result": {"state": state, **fields},
        }))

    def placement_report(self):
        args = dict(self.records())["place"]
        path = args[args.index("--report") + 1]
        return json.loads(Path(path).read_text())

    def assert_status_request(self):
        args, = map(json.loads, (self.home / "status-requests").read_text().splitlines())
        project, harness, session = self.bind
        self.assertIn("--subc", args)
        self.assertEqual(args[2:-1], ["--project-root", project, "--harness", harness,
                                      "--session", session, "raw", "--op", "run.status", "--params"])
        self.assertEqual(json.loads(args[-1]), {"run_id": self.run_id})

    def test_running_run_is_still_counted_as_resumed(self):
        result = self.deploy_with_status("active")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"resumed after the restart: {self.address}", result.stdout)
        self.assertEqual(self.placement_report()["sessions_resumed"], [self.address])
        self.assert_status_request()

    def test_paused_run_is_still_counted_as_resumed(self):
        result = self.deploy_with_status("paused")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"resumed after the restart: {self.address}", result.stdout)

    def test_completed_run_is_reported_as_finished_after_resuming(self):
        result = self.deploy_with_status("completed")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"ended normally after resuming: {self.address}", result.stdout)
        self.assertNotIn("resumed after the restart:", result.stdout)
        self.assertEqual(self.placement_report()["sessions_finished_after_resume"], [self.address])

    def test_interrupted_resume_warns_with_refusal_without_failing_deploy(self):
        refusal = "resume refused: the provider frozen render config differs from the config recorded at run start"
        result = self.deploy_with_status("interrupted", error={
            "class": "permanent", "provider_code": "frozen_render_config_drift",
            "message": refusal, "detail": "DO-NOT-PRINT-ERROR-DETAIL",
        }, title="DO-NOT-PRINT-TITLE")
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, output)
        self.assertIn("WARNING: runs ended interrupted or error after resuming:", output)
        self.assertIn(f'run_id={self.run_id} session={self.address} class=permanent '
                      f'code=frozen_render_config_drift message="{refusal}"', output)
        self.assertNotIn("resumed after the restart:", output)
        self.assertNotIn("DO-NOT-PRINT", output)
        self.assertIn("Rollback:", result.stdout)
        report = self.placement_report()
        self.assertEqual(report["sessions_failed_after_resume"], [self.address])
        self.assertEqual(report["runs_failed_after_resume"], [
            {"session": self.address, "run_id": self.run_id, "class": "permanent",
             "code": "frozen_render_config_drift", "message": refusal},
        ])

    def test_error_reports_class_and_code_but_withholds_provider_message(self):
        result = self.deploy_with_status("error", error={
            "class": "permanent", "provider_code": "request_invalid",
            "message": "provider rejected DO-NOT-PRINT-SESSION-CONTENT",
        })
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, output)
        self.assertIn("WARNING: runs ended interrupted or error after resuming:", output)
        self.assertIn('class=permanent code=request_invalid message="message withheld', output)
        self.assertNotIn("DO-NOT-PRINT", output)
        self.assertEqual(self.placement_report()["sessions_failed_after_resume"], [self.address])

    def test_unreadable_run_is_reported_as_could_not_tell(self):
        result = self.deploy("--no-publish", RUN_STATUS_EXIT="1",
                             RUN_STATUS_REPLY='{"error": "DO-NOT-PRINT-REFUSAL-BODY"}')
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, output)
        self.assertIn(f"could not tell after resuming: run_id={self.run_id} session={self.address}", output)
        self.assertIn("run.status exited 1", output)
        self.assertNotIn("resumed after the restart:", output)
        self.assertNotIn("DO-NOT-PRINT", output)
        self.assertEqual(self.placement_report()["sessions_unreadable_after_resume"], [self.address])

    def test_resume_outcome_is_saved_before_live_verification(self):
        result = self.deploy(FAIL_STEP="verify", RUN_STATUS_REPLY='{"result": {"state": "interrupted"}}')
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("LIVE VERIFICATION FAILED", result.stderr)
        report = self.placement_report()
        self.assertEqual(report["sessions_failed_after_resume"], [self.address])
        self.assertEqual(report["dev_origin_record"], "written")


class ResumeSettleTests(unittest.TestCase):
    def test_time_spent_in_placement_counts_toward_the_settle_window(self):
        with patch.object(sys, "path", [str(SCRIPTS), *sys.path]):
            settle = runpy.run_path(str(SCRIPTS / "deploy-resume.py"))["settle_outcomes"]
        report = {"restart_ready_at_ms": 1000, "restart_observed_at_ms": 20_000,
                  "runs_resumed": [{"session": "addr", "run_id": "run"}]}
        with patch.dict("os.environ", {"BROCA_STATE_ROOT": "/state", "SUBC_CONNECTION": "/connection"}), \
                patch("time.sleep") as sleep, patch.dict(settle.__globals__):
            def read_status(*args):
                sleep.assert_called_once_with(41)
                return "active", None

            settle.__globals__["read_status"] = read_status
            settle(report, "broca-session")
        self.assertEqual(report["sessions_resumed"], ["addr"])


if __name__ == "__main__":
    unittest.main()
