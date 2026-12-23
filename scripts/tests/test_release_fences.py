#!/usr/bin/env python3
"""Exercise release admission at staging and at the final signed placement copy."""

import importlib.util
import os
from pathlib import Path
from compile_probe import api_probe, build
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
CLOCK_MARKER = "BROCA_TEST_CLOCK_RETENTION_CLOCK_OVERRIDE_V1"
RETRY_MARKER = "BROCA_TEST_HARNESS_VIRTUAL_RETRY_WAITS_V1"
ATTACHMENTS_MARKER = "broca-nonshipping-attachments-v1"
FS_OVERRIDE_MARKER = "BROCA_TEST_FS_OVERRIDE_V1"
LOOPBACK_MARKER = "BROCA_TEST_LOOPBACK_CREDENTIALS_V1"
RESUME_HELLO_DELAY_MARKER = "BROCA_TEST_HOOKS_RESUME_HELLO_DELAY_V1"

spec = importlib.util.spec_from_file_location("placement_fixture", ROOT / "scripts/test-place-release-gate.py")
placement = importlib.util.module_from_spec(spec)
spec.loader.exec_module(placement)


class CatalogApiFence(unittest.TestCase):
    def test_snapshot_installers_require_test_support(self):
        for name in ("install_for_test", "install_parsed_for_test"):
            source = f"pub fn probe() {{ let _ = broca_catalog::CatalogCache::{name}; }}"
            with self.subTest(api=name):
                admitted = api_probe("broca-catalog", source, features=("test-support",))
                self.assertEqual(admitted.returncode, 0, admitted.stderr)
                refused = api_probe("broca-catalog", source)
                self.assertNotEqual(refused.returncode, 0, refused.stderr)
                self.assertIn(name, refused.stderr)
                self.assertIn("E0599", refused.stderr)

    def test_catalog_test_support_is_forbidden_without_debug_assertions(self):
        result, _ = build("broca-catalog", features=("test-support",), release=True)
        self.assertNotEqual(result.returncode, 0, result.stderr)
        self.assertIn("catalog test-support cannot be enabled in a release build", result.stdout)


class SubcApiFence(unittest.TestCase):
    def test_release_builds_exclude_test_only_hooks(self):
        for name in ("with_scope_sync_hold_for_test", "test_cached_route_is_open",
                     "test_mint_lifecycle_token_uncancelled"):
            source = f"pub fn probe() {{ let _ = broca_subc::SubcToolPlane::{name}; }}"
            with self.subTest(api=name):
                admitted = api_probe("broca-subc", source)
                self.assertEqual(admitted.returncode, 0, admitted.stderr)
                refused = api_probe("broca-subc", source, release=True)
                self.assertNotEqual(refused.returncode, 0, refused.stderr)
                self.assertIn("E0599", refused.stderr)
                self.assertIn(name, refused.stderr)


class SentenceList(unittest.TestCase):
    def test_no_marker_is_part_of_a_log_sentence(self):
        """Every program carries the list of the log sentences, so a marker in one of them would
        make staging refuse a program that is fit for release."""
        script = (ROOT / "scripts/nonshipping-markers.sh").read_text()
        table = script.split("<<'MARKERS'\n")[1].split("\nMARKERS")[0]
        markers = [line.split()[1] for line in table.splitlines()]
        self.assertIn(CLOCK_MARKER, markers)
        sentences = (ROOT / "crates/broca-module-serve/doctor-manifest.json").read_text()
        self.assertEqual([marker for marker in markers if marker in sentences], [])


class RetryMarkerStaging(unittest.TestCase):
    def probe(self, content):
        with tempfile.TemporaryDirectory(prefix="broca-retry-marker-") as tmp:
            artifact = Path(tmp) / "artifact"
            artifact.write_bytes(content)
            return subprocess.run(
                ["bash", str(ROOT / "scripts/stage-release.sh"), "--probe-only", str(artifact)],
                cwd=ROOT, env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"),
                capture_output=True, text=True, timeout=120,
            )

    def test_test_harness_marker_refuses_artifact(self):
        result = self.probe(b"ordinary control\0" + RETRY_MARKER.encode() + b"\0")
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("artifact contains the test-harness override marker", result.stderr)

    def test_test_attachments_marker_refuses_artifact(self):
        result = self.probe(b"ordinary control\0" + ATTACHMENTS_MARKER.encode() + b"\0")
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("artifact contains the test-attachments override marker", result.stderr)

    def test_fs_override_marker_refuses_artifact(self):
        result = self.probe(b"ordinary control\0" + FS_OVERRIDE_MARKER.encode() + b"\0")
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("artifact contains the fs-override override marker", result.stderr)

    def test_loopback_credentials_marker_refuses_artifact(self):
        result = self.probe(b"ordinary control\0" + LOOPBACK_MARKER.encode() + b"\0")
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("artifact contains the test-loopback-credentials override marker", result.stderr)

    def test_test_hooks_marker_refuses_artifact(self):
        result = self.probe(b"ordinary control\0" + RESUME_HELLO_DELAY_MARKER.encode() + b"\0")
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("artifact contains the test-hooks override marker", result.stderr)

    def test_normal_artifact_passes_both_marker_checks(self):
        result = self.probe(b"ordinary production artifact\0")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("test-clock absent (planted strings control reads 1)", result.stdout)
        self.assertIn("test-harness absent (planted strings control reads 1)", result.stdout)
        self.assertIn("test-attachments absent (planted strings control reads 1)", result.stdout)
        self.assertIn("fs-override absent (planted strings control reads 1)", result.stdout)
        self.assertIn("test-loopback-credentials absent (planted strings control reads 1)", result.stdout)
        self.assertIn("test-hooks absent (planted strings control reads 1)", result.stdout)

    def test_retry_path_carries_the_marker(self):
        for armed in (False, True):
            features = ("live", "test-harness") if armed else ("live",)
            result, artifacts = build("broca-provider", features=features, codegen=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(len(artifacts), 1, artifacts)
            artifact = artifacts[0].read_bytes()
            self.assertEqual(RETRY_MARKER.encode() in artifact, armed)
            admission = self.probe(artifact)
            self.assertEqual(admission.returncode, 2 if armed else 0, admission.stdout + admission.stderr)
            if armed:
                self.assertIn("artifact contains the test-harness override marker", admission.stderr)

    def test_fs_override_path_carries_the_marker(self):
        source = (ROOT / "crates/broca-records/src/fs_ops.rs").read_text()
        override = source.split('#[cfg(feature = "fs-override")]\nfn current()', 1)[1].split('\n}', 1)[0]
        self.assertIn('std::hint::black_box("' + FS_OVERRIDE_MARKER + '");', override)
        real = source.split('#[cfg(not(feature = "fs-override"))]\nfn current()', 1)[1].split('\n}', 1)[0]
        self.assertIn('-> RealFs {\n    RealFs', real)
        self.assertNotIn('CURRENT', real)
        self.assertIn('#[cfg(feature = "fs-override")]\nthread_local!', source)
        self.assertIn('#[cfg(feature = "fs-override")]\npub fn with_fs_ops', source)


class ClientMarkerStaging(unittest.TestCase):
    def test_staging_refuses_test_harness_client(self):
        source = (ROOT / "scripts/stage-release.sh").read_text()
        start = source.index("for client in broca-session; do", source.index("# Clients are signed in private scratch too:"))
        block = source[start:source.index("# THE CURRENT-ARTIFACT MANIFEST.", start)]
        with tempfile.TemporaryDirectory(prefix="broca-client-marker-") as tmp:
            root = Path(tmp)
            target = root / "target/fixture output"
            (target / "release").mkdir(parents=True)
            (root / "scratch").mkdir()
            (root / "seam").mkdir()
            for client in ("broca-session",):
                (target / "release" / client).write_text(RETRY_MARKER + "\n")
            result = subprocess.run(
                ["bash", "-c", 'set -euo pipefail; source "$ROOT/scripts/nonshipping-markers.sh"; '
                 'uname() { echo Linux; }; publish_verified() { cp "$1" "$2"; }; ' + block],
                cwd=root, env=dict(os.environ, ROOT=str(ROOT), BUILD_SCRATCH=str(root / "scratch"),
                                  SEAM=str(root / "seam"), COMMIT="fixture", CARGO_TARGET_DIR=str(target)),
                capture_output=True, text=True, timeout=120,
            )
            self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
            self.assertIn("artifact contains the test-harness override marker", result.stderr)
            self.assertEqual(list((root / "seam").iterdir()), [])


class ReleaseMarkerPlacement(placement.GateBase):
    def setUp(self):
        super().setUp()
        placement.stub_binary(self.dest, version="0.3.148", signed="adhoc,runtime")
        placement.stub_binary(self.staged, features=[])
        self.before = self.dest.read_bytes()

    def assert_refused(self, result, name="ck-broca"):
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("placement gate check 'nonshipping-marker' failed", result.stderr)
        self.assertIn(f"file  {self.bindir / name}.place.", result.stderr)
        self.assertEqual(self.dest.read_bytes(), self.before)
        self.assertFalse(self.rollback.exists())
        self.assertFalse(any(".place." in p.name for p in self.bindir.iterdir()))

    def test_direct_placement_refuses_nonshipping_markers(self):
        for marker in (CLOCK_MARKER, RETRY_MARKER, ATTACHMENTS_MARKER, FS_OVERRIDE_MARKER,
                       RESUME_HELLO_DELAY_MARKER):
            with self.subTest(marker=marker):
                placement.stub_binary(self.staged, features=[])
                with self.staged.open("ab") as output:
                    output.write(b"\n# " + marker.encode() + b"\n")
                self.assert_refused(self.place("--skip-gate"))

    def test_marker_added_by_signing_is_refused(self):
        signer = self.fake_bin / "codesign"
        source = signer.read_text().replace(
            'data += MARK + f"flags={flags} entitlements={ents}\\n".encode()',
            'if os.path.basename(path).startswith("ck-broca.place."):\n'
            '        data += b"\\n# ' + RETRY_MARKER + '\\n"\n'
            '    data += MARK + f"flags={flags} entitlements={ents}\\n".encode()',
        )
        signer.write_text(source)
        self.assertNotIn(RETRY_MARKER.encode(), self.staged.read_bytes())
        self.assert_refused(self.place())

    def test_client_marker_refuses_before_any_binary_is_placed(self):
        client = self.tmp / "broca-session.staged"
        client.write_bytes(client.read_bytes().replace(
            b"# identity", b"# " + RETRY_MARKER.encode() + b"\n# identity",
        ))
        self.assert_refused(self.place(), name="broca-session")

    def test_normal_placement_passes_marker_checks(self):
        result = self.place()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("test-harness absent (planted strings control reads 1)", result.stdout)
        self.assertIn("test-attachments absent (planted strings control reads 1)", result.stdout)
        self.assertIn("fs-override absent (planted strings control reads 1)", result.stdout)
        self.assertIn("test-loopback-credentials absent (planted strings control reads 1)", result.stdout)
        self.assertIn("test-hooks absent (planted strings control reads 1)", result.stdout)
        self.assertNotEqual(self.dest.read_bytes(), self.before)


if __name__ == "__main__":
    unittest.main(verbosity=2)
