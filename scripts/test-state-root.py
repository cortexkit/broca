#!/usr/bin/env python3
"""Executable verification suite for how operator scripts locate broca's state root.

The Python helper must match the daemon's state-root resolver
(crates/broca-module-serve/src/state_root.rs). The shell reader is used only on macOS and Linux.
A different rule could read, gate or sweep a tree the daemon is not using and still report a
clean result.
"""

from __future__ import annotations

import os
import pathlib
import re
import subprocess
import sys
import unittest

SCRIPTS = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

from lib import state_root  # noqa: E402

# Environments paired with the root the daemon's rule gives for each.
CASES = [
    (
        "variable wins",
        {"BROCA_STATE_ROOT": "/srv/broca", "XDG_DATA_HOME": "/xdg", "HOME": "/home/u"},
        "/srv/broca",
    ),
    ("xdg over home", {"XDG_DATA_HOME": "/xdg", "HOME": "/home/u"}, "/xdg/cortexkit/broca"),
    ("home last", {"HOME": "/home/u"}, "/home/u/.local/share/cortexkit/broca"),
    (
        "empty values are unset",
        {"BROCA_STATE_ROOT": "", "XDG_DATA_HOME": "", "HOME": "/home/u"},
        "/home/u/.local/share/cortexkit/broca",
    ),
]


@unittest.skipIf(sys.platform == "win32", "uses Unix paths")
class PythonHelper(unittest.TestCase):
    def test_rungs_resolve_in_order(self) -> None:
        for name, env, expected in CASES:
            with self.subTest(name):
                self.assertEqual(state_root.default_state_root(env), pathlib.Path(expected))

    def test_nothing_set_refuses_by_name(self) -> None:
        with self.assertRaises(state_root.StateRootError) as caught:
            state_root.default_state_root({})
        for name in ("BROCA_STATE_ROOT", "XDG_DATA_HOME", "HOME"):
            self.assertIn(name, str(caught.exception))

    def test_relative_data_home_refuses(self) -> None:
        with self.assertRaises(state_root.StateRootError):
            state_root.default_state_root({"XDG_DATA_HOME": "relative/path"})


class WindowsPythonHelper(unittest.TestCase):
    def test_windows_data_home_rungs(self) -> None:
        root = pathlib.Path(SCRIPTS.anchor, "test-state-root")
        local = root / "local"
        roaming = root / "roaming"
        profile = root / "profile"
        home = root / "home"
        xdg = root / "xdg"
        homes = {
            "LOCALAPPDATA": str(local), "APPDATA": str(roaming),
            "USERPROFILE": str(profile), "HOME": str(home),
        }
        cases = [
            ("xdg before local", {**homes, "XDG_DATA_HOME": str(xdg)}, xdg),
            ("local before profile and roaming", homes, local),
            ("profile when local is empty", {**homes, "LOCALAPPDATA": ""},
             profile / "AppData" / "Local"),
            ("home when only roaming is set otherwise", {"APPDATA": str(roaming), "HOME": str(home)},
             home / ".local" / "share"),
        ]
        for name, env, expected in cases:
            with self.subTest(name):
                self.assertEqual(
                    state_root.default_state_root(env, platform="win32"),
                    expected / "cortexkit" / "broca",
                )
        self.assertEqual(
            state_root.default_state_root({**homes, "BROCA_STATE_ROOT": "custom"}, platform="win32"),
            pathlib.Path("custom"),
        )

    def test_windows_roaming_alone_is_not_a_data_home(self) -> None:
        roaming = pathlib.Path(SCRIPTS.anchor, "roaming")
        with self.assertRaises(state_root.StateRootError) as caught:
            state_root.default_state_root({"APPDATA": str(roaming)}, platform="win32")
        self.assertIn("LOCALAPPDATA", str(caught.exception))
        self.assertIn("USERPROFILE", str(caught.exception))


@unittest.skipIf(sys.platform == "win32", "the release shell reader is for macOS and Linux")
class ShellReader(unittest.TestCase):
    """feature-floor.sh, which place-release.sh and stage-release.sh source, agrees with the helper."""

    def shell_root(self, env: dict[str, str]) -> str:
        result = subprocess.run(
            ["bash", "-c", f'source "{SCRIPTS / "feature-floor.sh"}" && broca_state_root'],
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), **env},
            capture_output=True,
            text=True,
            check=True,
        )
        return result.stdout.strip()

    def test_shell_and_python_agree_on_every_rung(self) -> None:
        for name, env, expected in CASES:
            with self.subTest(name):
                self.assertEqual(self.shell_root(env), expected)

    def test_floor_file_follows_the_state_root(self) -> None:
        result = subprocess.run(
            ["bash", "-c", f'source "{SCRIPTS / "feature-floor.sh"}" && broca_floor_path'],
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "XDG_DATA_HOME": "/xdg", "HOME": "/h"},
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual(result.stdout.strip(), "/xdg/cortexkit/broca/feature-floor")


class NoScriptHardCodesTheRoot(unittest.TestCase):
    """No script spells the state root as a fixed path under HOME any more.

    A literal `.local/share/cortexkit/broca` skips the BROCA_STATE_ROOT and XDG_DATA_HOME rungs.
    Python scripts call lib/state_root.py; shell scripts expand
    `${BROCA_STATE_ROOT:-${XDG_DATA_HOME:-$HOME/.local/share}/cortexkit/broca}`.
    """

    HARD_CODED = re.compile(r"\.local/share/cortexkit/broca(?![\w-])")

    def test_no_literal_state_root_outside_comments(self) -> None:
        offenders = []
        checked = 0
        for path in sorted(SCRIPTS.rglob("*")):
            # The helper and this suite spell the path on purpose: one defines the rule, the
            # other states its expected results.
            if path.suffix not in (".py", ".sh") or path in (
                SCRIPTS / "lib" / "state_root.py",
                pathlib.Path(__file__).resolve(),
            ):
                continue
            checked += 1
            for number, line in enumerate(path.read_text().splitlines(), 1):
                if line.lstrip().startswith("#"):
                    continue
                if self.HARD_CODED.search(line):
                    offenders.append(f"{path.relative_to(SCRIPTS)}:{number}: {line.strip()}")
        self.assertGreater(checked, 20, "the scan reached too few scripts to mean anything")
        self.assertEqual(offenders, [], "\n".join(offenders))


if __name__ == "__main__":
    unittest.main()
