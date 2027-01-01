#!/usr/bin/env python3
"""Guard production Tokio features and transport-free non-live dependency graphs."""

import json
from pathlib import Path
import re
import subprocess
import sys
import tomllib
import unittest
from unittest import mock


ROOT = Path(__file__).resolve().parent.parent

# Members whose whole design is to stay free of Tokio declare it nowhere, not even for tests.
# A member listed here must declare no Tokio at all; the feature-agreement rule below exists so
# test builds that do pull Tokio agree, and a Tokio-free member cannot disagree.
# broca-session-store runs on any executor and builds for WebAssembly, where Tokio doesn't run.
# broca-neutral only turns messages into its rows and back, and programs elsewhere link it.
# broca-heap-profile is the global allocator: it answers snapshot requests from a plain thread
# and must not pull an async runtime into what every allocation calls.
TOKIO_FREE_MEMBERS = {
    "broca-heap-profile",
    "broca-owner-only",
    "broca-memory-relief",
    "broca-neutral",
    "broca-records",
    "broca-session-store",
}


def cargo_output(*args):
    result = subprocess.run(
        ["cargo", *args], cwd=ROOT, check=True, text=True, capture_output=True,
        timeout=120,
    )
    return result.stdout


def tree(*args):
    output = cargo_output("tree", "--locked", *args)
    if not output.strip():
        raise ValueError("cargo tree returned an empty graph for " + " ".join(args))
    return output


class DependencyGraphProof(unittest.TestCase):
    def test_the_gate_enables_every_feature_that_a_test_target_requires(self):
        # `cargo test --test '*'`, which scripts/mac-service-tests.sh runs, stops before it builds
        # anything when one target's required-features are missing. Such a target names them in a
        # `#![cfg(...)]` of its own instead, unless the gate enables them.
        gate = (ROOT / 'scripts/rust-test-gate.sh').read_text()
        enabled = set(re.findall(r'^ {2}-F (\S+)$', gate, re.M))
        self.assertIn('broca-provider/live', enabled)
        packages = json.loads(cargo_output(
            'metadata', '--locked', '--no-deps', '--format-version', '1'))['packages']
        missing = [
            f"{package['name']}/{feature} for {target['name']}"
            for package in packages for target in package['targets'] if 'test' in target['kind']
            for feature in target.get('required-features', [])
            if f"{package['name']}/{feature}" not in enabled
        ]
        self.assertEqual(missing, [])

    def test_standalone_locks_follow_workspace_packages(self):
        # Cargo's root update does not visit excluded workspaces. Build servers
        # still load their lockfiles before a job, even for an unrelated crate.
        def versions(path):
            with path.open('rb') as lock:
                return {p['name']: p['version'] for p in tomllib.load(lock)['package']
                        if 'source' not in p or p['name'] == 'subc-os'}

        workspace = versions(ROOT / 'Cargo.lock')
        for path, required in [
            ('crates/broca-session-store/fuzz/Cargo.lock', 'broca-session-store'),
            ('crates/broca-module-serve/tests/support/fake-surface/Cargo.lock', 'subc-os'),
        ]:
            with self.subTest(path=path):
                nested = versions(ROOT / path)
                shared = workspace.keys() & nested.keys()
                self.assertIn(required, shared)
                for package in sorted(shared):
                    self.assertEqual(nested[package], workspace[package], package)

    def test_builds_do_not_reintroduce_unused_direct_dependencies(self):
        excluded = {
            "broca-module": {"tokio-tungstenite", "cortexkit-role-llm-runner-v1"},
            "broca-module-serve": {"rustls"},
            "broca-provider": {"subc-protocol"},
            "broca-subc": {"broca-module-serve"},
        }
        metadata = json.loads(cargo_output(
            "metadata", "--locked", "--no-deps", "--format-version", "1",
        ))
        packages = {package["name"]: package for package in metadata["packages"]}
        for name, unused in excluded.items():
            with self.subTest(package=name):
                declared = {
                    dep["rename"] or dep["name"] for dep in packages[name]["dependencies"]
                }
                self.assertEqual(declared & unused, set())

    def test_lower_level_test_graphs_exclude_the_daemon_adapter(self):
        for package in ["broca-catalog", "broca-subc", "ck-session-import"]:
            with self.subTest(package=package):
                output = tree(
                    "-p", package, "-e", "normal,build,dev", "--prefix", "none", "--target", "all",
                )
                self.assertRegex(output, r"\A" + re.escape(package) + r" v\d")
                self.assertNotRegex(output, r"(?m)^broca-module-serve v\d")

    def test_production_tokio_excludes_test_util(self):
        # broca-module-serve owns ck-broca. Dev dependencies must be excluded:
        # test-util synchronizes Tokio's clock even when production never pauses it.
        output = tree(
            "-p", "broca-module-serve", "-e", "features,no-dev", "-i", "tokio",
            "--target", "all",
        )
        self.assertRegex(output, r"\Atokio v\d", "inverse tree must reach Tokio")
        self.assertIn("broca-module-serve v", output)
        self.assertNotIn('tokio feature "test-util"', output)

    def test_dev_tokio_includes_test_util(self):
        output = tree(
            "-p", "broca-module-serve", "-e", "features", "-i", "tokio",
            "--target", "all",
        )
        self.assertRegex(output, r"\Atokio v\d", "inverse tree must reach Tokio")
        self.assertIn('tokio feature "test-util"', output)

    def test_every_member_declares_identical_dev_tokio(self):
        # Cargo resolves inherited declarations for us.
        metadata = json.loads(cargo_output(
            "metadata", "--locked", "--no-deps", "--format-version", "1",
        ))
        members = set(metadata["workspace_members"])
        self.assertTrue(members, "cargo metadata returned no workspace members")
        packages = [p for p in metadata["packages"] if p["id"] in members]
        self.assertEqual({p["id"] for p in packages}, members)
        expected_features = None
        for package in packages:
            with self.subTest(member=package["name"]):
                if package["name"] in TOKIO_FREE_MEMBERS:
                    declared = [d for d in package["dependencies"] if d["name"] == "tokio"]
                    self.assertEqual(declared, [], "a Tokio-free member declares Tokio")
                    continue
                dev_tokio = [
                    d for d in package["dependencies"]
                    if d["name"] == "tokio" and d["kind"] == "dev"
                ]
                self.assertEqual(len(dev_tokio), 1, "member must declare dev Tokio")
                features = set(dev_tokio[0]["features"])
                self.assertIn("test-util", features)
                if expected_features is None:
                    expected_features = features
                self.assertEqual(features, expected_features)
                self.assertFalse(dev_tokio[0]["optional"])
        print("dependency feature check: {} workspace members checked".format(len(packages)))

    def test_tokio_free_members_normal_graphs_exclude_tokio(self):
        # Declaring no Tokio is not enough: a dependency can pull it in. subc-os does when its
        # `tokio` feature is on, which the workspace's declaration of subc-os turns on.
        for package in sorted(TOKIO_FREE_MEMBERS):
            with self.subTest(package=package):
                output = tree("-p", package, "-e", "normal", "--target", "all")
                self.assertRegex(output, r"\A" + re.escape(package) + r" v\d")
                self.assertIsNone(re.search(r"\btokio v", output))

    def test_owner_only_subc_os_matches_the_workspace_pin(self):
        # broca-owner-only declares subc-os itself, without the workspace's `tokio` feature,
        # so its version must be kept equal to the workspace's by hand.
        metadata = json.loads(cargo_output(
            "metadata", "--locked", "--no-deps", "--format-version", "1",
        ))

        def subc_os_requirement(member):
            package = next(p for p in metadata["packages"] if p["name"] == member)
            declared = [d for d in package["dependencies"] if d["name"] == "subc-os"]
            self.assertEqual(len(declared), 1, member + " must declare subc-os once")
            return declared[0]["req"]

        # broca-module-serve inherits the workspace's declaration.
        self.assertEqual(
            subc_os_requirement("broca-owner-only"),
            subc_os_requirement("broca-module-serve"),
        )

    def test_crates_linked_from_git_take_version_ranges(self):
        # Another program that links these crates pins its own patch version of the shared crates.
        # With an exact version here, Cargo finds no version that fits both.
        shared = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["dependencies"]
        exact, checked, seen, todo = [], 0, set(), ["broca-session-store", "broca-neutral"]
        while todo:
            member = todo.pop()
            if member in seen:
                continue
            seen.add(member)
            manifest = tomllib.loads((ROOT / "crates" / member / "Cargo.toml").read_text())
            for scope in [manifest, *manifest.get("target", {}).values()]:
                for table in ("dependencies", "build-dependencies"):
                    for name, spec in scope.get(table, {}).items():
                        if (ROOT / "crates" / name).is_dir():
                            todo.append(name)
                            continue
                        if isinstance(spec, dict) and spec.get("workspace"):
                            spec = shared[name]
                        version = spec if isinstance(spec, str) else spec.get("version", "")
                        checked += 1
                        if version.startswith("="):
                            exact.append(f"{member}: {name} {version}")
        self.assertGreater(checked, 20)
        self.assertEqual(exact, [])

    def test_non_live_normal_graphs_exclude_live_transport(self):
        # These packages must not acquire the provider's optional networking stack
        # through feature unification or a workspace-hack dependency. broca-catalog is not
        # among them: its live resolver builds the provider's transport.
        for package in ["broca-protocol", "broca-records", "broca-provider"]:
            with self.subTest(package=package):
                output = tree("-p", package, "-e", "normal,build", "--target", "all")
                self.assertRegex(output, r"\A" + re.escape(package) + r" v\d")
                self.assertIsNone(re.search(
                    r"\b(?:reqwest|rustls|ring|aws-lc-rs|aws-lc-sys|hyper|tungstenite|tokio-tungstenite) v",
                    output,
                ))

    def test_cargo_tree_refuses_empty_graph(self):
        # Absence checks must not turn a successful but empty Cargo response into
        # a claim about dependencies they never examined.
        for output in ["", " \n\t"]:
            with self.subTest(output=repr(output)):
                result = subprocess.CompletedProcess(["cargo", "tree"], 0, output, "")
                with mock.patch("subprocess.run", return_value=result):
                    with self.assertRaisesRegex(ValueError, "cargo tree returned an empty graph"):
                        tree("-p", "broca-provider", "-e", "normal,build")

    def test_cargo_tree_failure_is_not_an_empty_graph_pass(self):
        error = subprocess.CalledProcessError(1, ["cargo", "tree"], stderr="Cargo failed")
        with mock.patch("subprocess.run", side_effect=error):
            with self.assertRaises(subprocess.CalledProcessError):
                tree("-p", "broca-provider", "-e", "normal,build")


if __name__ == "__main__":
    print("Python " + sys.version.split()[0], flush=True)
    print(cargo_output("--version").strip(), flush=True)
    unittest.main(verbosity=2)
