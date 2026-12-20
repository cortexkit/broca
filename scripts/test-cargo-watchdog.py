#!/usr/bin/env python3
"""Check that Cargo watchdog timeouts are named and ordinary failures pass through."""

from contextlib import ExitStack
import importlib.util
import io
import os
from pathlib import Path
import signal
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
WATCHDOG = ROOT / "scripts/lib/cargo-watchdog.py"


def load_watchdog():
    spec = importlib.util.spec_from_file_location("cargo_watchdog", WATCHDOG)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class CargoWatchdogTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="broca-cargo-watchdog-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.bins = self.root / "bin"
        self.bins.mkdir()
        self.child_marker = self.root / "child-survived"
        cargo = self.bins / "cargo"
        cargo.write_text(
            "#!/usr/bin/env python3\n"
            "import os, pathlib, subprocess, sys, time\n"
            "mode = os.environ['CARGO_STUB_MODE']\n"
            "if mode == 'lock':\n"
            "    print('Blocking waiting for file lock on package cache', flush=True)\n"
            "    child = (\"import pathlib,time; time.sleep(0.6); pathlib.Path(%r).touch()\" % os.environ['CHILD_MARKER'])\n"
            "    subprocess.Popen([sys.executable, '-c', child])\n"
            "    time.sleep(10)\n"
            "elif mode == 'leak':\n"
            "    # A descendant inherits Cargo's stdout and outlives it, as a leaked test daemon does.\n"
            "    child = (\"import pathlib,time; time.sleep(0.6); pathlib.Path(%r).touch()\" % os.environ['CHILD_MARKER'])\n"
            "    subprocess.Popen([sys.executable, '-c', child])\n"
            "    print('fixture cargo finished', flush=True)\n"
            "    raise SystemExit(3)\n"
            "elif mode == 'silent':\n"
            "    time.sleep(10)\n"
            "else:\n"
            "    print('fixture cargo failure', flush=True)\n"
            "    print('fixture cargo diagnostic', file=sys.stderr, flush=True)\n"
            "    raise SystemExit(101)\n"
        )
        cargo.chmod(0o755)
        self.env = {
            **os.environ,
            "PATH": f"{self.bins}:{os.environ['PATH']}",
            "CHILD_MARKER": str(self.child_marker),
        }

    def run_cargo(self, mode, **limits):
        env = {**self.env, "CARGO_STUB_MODE": mode, **limits}
        return subprocess.run(
            [sys.executable, str(WATCHDOG), "--step", "inventory list", "--", "cargo", "test"],
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_lock_timeout_names_lock_and_step_and_kills_process_group(self):
        result = self.run_cargo(
            "lock",
            BROCA_CARGO_LOCK_TIMEOUT_SECONDS="0.15",
            BROCA_CARGO_IDLE_TIMEOUT_SECONDS="2",
        )
        self.assertEqual(result.returncode, 125, result.stdout + result.stderr)
        self.assertIn("file lock on package cache", result.stderr)
        self.assertIn("inventory list", result.stderr)
        time.sleep(0.7)
        self.assertFalse(self.child_marker.exists(), "Cargo's child process survived the timeout")

    def test_idle_timeout_names_step(self):
        result = self.run_cargo(
            "silent",
            BROCA_CARGO_LOCK_TIMEOUT_SECONDS="2",
            BROCA_CARGO_IDLE_TIMEOUT_SECONDS="0.15",
        )
        self.assertEqual(result.returncode, 124, result.stdout + result.stderr)
        self.assertIn("inventory list", result.stderr)
        self.assertIn("no output progress", result.stderr)

    def test_a_silent_idle_step_names_its_processes(self):
        result = self.run_cargo(
            "silent",
            BROCA_CARGO_IDLE_TIMEOUT_SECONDS="0.3",
            BROCA_CARGO_BUSY_CPU_SECONDS="0.5",
        )
        self.assertEqual(result.returncode, 124, result.stdout + result.stderr)
        self.assertIn("processes:", result.stderr)
        self.assertNotIn("still working", result.stderr)

    def test_an_exited_cargo_is_not_held_open_by_a_descendant(self):
        """Cargo has exited, but a child it started still holds the output pipe. The step is
        over: its status is Cargo's own, not an idle timeout after the descendant goes quiet."""
        result = self.run_cargo(
            "leak",
            BROCA_CARGO_LOCK_TIMEOUT_SECONDS="30",
            BROCA_CARGO_IDLE_TIMEOUT_SECONDS="30",
            BROCA_CARGO_EXIT_DRAIN_SECONDS="0.15",
        )
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        self.assertEqual(result.stdout, "fixture cargo finished\n")
        self.assertIn("exited with status 3", result.stderr)
        self.assertIn("still holds its output open", result.stderr)
        self.assertNotIn("no output progress", result.stderr)
        time.sleep(0.7)
        self.assertFalse(self.child_marker.exists(), "the descendant holding the pipe survived")

    def test_normal_cargo_failure_status_and_output_pass_through(self):
        result = self.run_cargo("failure")
        self.assertEqual(result.returncode, 101, result.stdout + result.stderr)
        self.assertEqual(result.stdout, "fixture cargo failure\n")
        self.assertEqual(result.stderr, "fixture cargo diagnostic\n")


class CompilerSampleTests(unittest.TestCase):
    def setUp(self):
        self.module = load_watchdog()
        directory = tempfile.TemporaryDirectory(prefix="broca-cargo-sample-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.proc = self.root / "proc"
        self.proc.mkdir()
        self.target = self.root / "cargo target"
        self.out = self.target / "release" / "deps"
        self.out.mkdir(parents=True)

    def write_process(self, pid, group, start, cpu, name, args=(), executable="rustc"):
        entry = self.proc / str(pid)
        if not entry.exists():
            entry.mkdir()
            (entry / "exe").symlink_to(self.root / executable)
        fields = ["0"] * 20
        fields[0], fields[2], fields[19] = "S", str(group), str(start)
        fields[11] = str(cpu * os.sysconf("SC_CLK_TCK"))
        (entry / "stat").write_text(f"{pid} ({name}) {' '.join(fields)}\n")
        (entry / "cmdline").write_bytes(b"\0".join(os.fsencode(arg) for arg in (executable, *args, "")))

    def test_proc_counts_only_rustc_resolved_inside_target(self):
        alias = self.root / "target alias"
        alias.symlink_to(self.target, target_is_directory=True)
        inside = alias / "release/deps"
        similar = self.root / "cargo target-other" / "deps"
        similar.mkdir(parents=True)
        escape = self.target / "escape"
        escape.symlink_to(similar, target_is_directory=True)
        self.write_process(10, 10, 1, 1, "cargo (runner)", executable="cargo")
        self.write_process(20, 2, 1, 3, "rustc", ("--out-dir", inside))
        self.write_process(21, 2, 1, 40, "rustc", ("--out-dir", similar))
        self.write_process(22, 2, 1, 40, "rustc", ("--out-dir", escape))
        self.write_process(23, 2, 1, 40, "rustc", ("--out-dir", "release/deps"))
        self.write_process(24, 2, 1, 40, "sccache", ("--out-dir", inside), executable="sccache")
        self.write_process(25, 2, 1, 40, "rustc", ("--out-dir", inside), executable="unrelated")
        self.write_process(26, 2, 1, 40, "rustc", (f"--crate-name=--out-dir={inside}",))
        self.write_process(27, 2, 1, 4, "rustc", (f"--out-dir={inside}",))
        self.write_process(28, 2, 1, 40, "rustc", (f"--out-dir={inside}", "--out-dir", similar))
        usage = self.module.proc_build_cpu(10, alias.resolve(), self.proc)
        self.assertEqual(usage, {
            (10, 1, False): (1.0, "cargo (runner)"),
            (20, 1, True): (3.0, "rustc"),
            (27, 1, True): (4.0, "rustc"),
        })

    def test_watched_target_resolves_the_configured_path_but_not_other_builds(self):
        alias = self.root / "target alias"
        alias.symlink_to(self.target, target_is_directory=True)
        with mock.patch.dict(os.environ, {"CARGO_TARGET_DIR": str(alias)}):
            self.assertEqual(self.module.watched_target(["cargo", "build"]), self.target)
            self.assertIsNone(self.module.watched_target(["cargo", "build", "--target-dir=other"]))
            self.assertIsNone(self.module.watched_target(["cargo", "build", "--manifest-path", "other/Cargo.toml"]))

    def test_external_pid_reuse_never_credits_lifetime_cpu(self):
        self.write_process(20, 2, 1, 3, "rustc", ("--out-dir", self.out))
        self.write_process(21, 2, 1, 3, "rustc", ("--out-dir", self.out))
        before = self.module.proc_build_cpu(10, self.target, self.proc)
        self.write_process(20, 2, 2, 100, "rustc", ("--out-dir", self.out))
        self.write_process(21, 2, 1, 8, "rustc", ("--out-dir", self.out))
        after = self.module.proc_build_cpu(10, self.target, self.proc)
        self.assertEqual(self.module.cpu_since(before, after), 5)

    def test_proc_rejects_reuse_during_argument_read(self):
        self.write_process(20, 2, 1, 3, "rustc", ("--out-dir", self.out))
        with mock.patch.object(self.module, "proc_stat", side_effect=[
            (2, 1, 3.0, "rustc"), (2, 2, 0.0, "rustc"),
        ]):
            self.assertEqual(self.module.proc_build_cpu(10, self.target, self.proc), {})

    def test_darwin_selects_only_compiler_candidates_and_checks_start_identity(self):
        listing = "10 10 0:01.00 cargo\n2 20 1:00.00 /compiler/rustc\n2 21 9:00.00 sccache\n"
        with mock.patch.object(self.module, "darwin_rusage", side_effect=[(1, 3.0), (2, 0.0)]) as usage:
            with mock.patch.object(self.module, "darwin_argv", return_value=(
                b"/compiler/rustc", [b"rustc", b"--out-dir", os.fsencode(self.out)],
            )) as argv:
                got = self.module.ps_build_cpu(listing, 10, self.target, self.module.darwin_rustc_cpu)
        self.assertEqual(got, {(10, None, False): (1.0, "cargo")})
        self.assertEqual(usage.call_args_list, [mock.call(20), mock.call(20)])
        argv.assert_called_once_with(20)

    def test_darwin_argv_keeps_argument_boundaries_and_stops_before_environment(self):
        data = (struct.pack("=i", 3) + b"/compiler/rustc\0\0rustc\0--out-dir\0"
                + os.fsencode(self.out) + b"\0--out-dir=/not/a/command/argument\0")
        got = self.module.parse_darwin_argv(data)
        self.assertEqual(got, (b"/compiler/rustc", [b"rustc", b"--out-dir", os.fsencode(self.out)]))

    @unittest.skipUnless(sys.platform == "darwin", "requires macOS process APIs")
    def test_darwin_reads_exact_argv_and_stable_identity_of_its_own_child(self):
        args = ["/bin/sh", "-c", "read unused", "fixture", "--out-dir", str(self.out)]
        with subprocess.Popen(args, stdin=subprocess.PIPE) as child:
            assert child.stdin is not None
            try:
                before = self.module.darwin_rusage(child.pid)
                executable, argv = self.module.darwin_argv(child.pid)
                after = self.module.darwin_rusage(child.pid)
                self.assertEqual(argv, [os.fsencode(arg) for arg in args])
                self.assertEqual(executable, b"/bin/sh")
                self.assertEqual(before[0], after[0])
            finally:
                child.stdin.close()


class IdleDecisionTests(unittest.TestCase):
    def run_watchdog(self, samples, *, finish_at=None, busy_limit="20", deadline=None):
        module = load_watchdog()
        process = mock.Mock(pid=10)
        process.poll.return_value = process.wait.return_value = 0
        process.stdout.fileno.return_value = 51
        process.stderr.fileno.return_value = 52
        selector = mock.Mock()
        now = 0.0

        def select(timeout):
            nonlocal now
            self.assertGreater(timeout, 0, "watchdog polled an expired timer")
            now += timeout
            if finish_at is not None and now >= finish_at:
                now = finish_at
                return [(mock.Mock(data=(stream, None)), None)
                        for stream in (process.stdout, process.stderr)]
            return []

        selector.select.side_effect = select
        stderr_bytes = io.BytesIO()
        stderr = io.TextIOWrapper(stderr_bytes, encoding="utf-8", write_through=True)
        argv = ["cargo-watchdog.py", "--step", "release fixture"]
        if deadline is not None:
            argv += ["--deadline-seconds", deadline]
        argv += ["--", "cargo", "build"]
        limits = {"BROCA_CARGO_IDLE_TIMEOUT_SECONDS": "4", "BROCA_CARGO_BUSY_CPU_SECONDS": "1",
                  "BROCA_CARGO_BUSY_LIMIT_SECONDS": busy_limit, "CARGO_TARGET_DIR": ""}
        with ExitStack() as stack:
            stack.enter_context(mock.patch.dict(os.environ, limits))
            for obj, attr, kwargs in [
                (sys, "argv", {"new": argv}),
                (sys, "stderr", {"new": stderr}),
                (module.subprocess, "Popen", {"return_value": process}),
                (module.selectors, "DefaultSelector", {"return_value": selector}),
                (module.time, "monotonic", {"side_effect": lambda: now}),
                (module.threading, "Thread", {}),
                (os, "pipe", {"return_value": (53, 54)}),
                (os, "close", {}),
                (os, "read", {"return_value": b""}),
            ]:
                stack.enter_context(mock.patch.object(obj, attr, **kwargs))
            killed = stack.enter_context(mock.patch.object(os, "killpg"))
            sampler = stack.enter_context(mock.patch.object(module, "build_cpu", side_effect=samples,
                                                            create=True))
            status = module.main()
        return status, stderr_bytes.getvalue().decode(), killed.call_args_list, sampler.call_args_list

    def test_a_new_external_compiler_can_keep_a_silent_build_alive(self):
        worker = (20, 1, True)
        result = self.run_watchdog([{}, {worker: (25.0, "rustc")}, {worker: (27.0, "rustc")}],
                                   finish_at=6)
        status, stderr, killed, samples = result
        self.assertEqual(status, 0, stderr)
        self.assertIn("its processes used 2s of CPU", stderr)
        self.assertIn("still working (rustc 27s)", stderr)
        self.assertEqual(killed, [])
        self.assertEqual(samples, [mock.call(10, Path("target").resolve())] * 3)

    def test_a_silent_step_that_keeps_using_its_group_cpu_is_not_stopped(self):
        cargo = (10, 1, False)
        status, stderr, killed, _ = self.run_watchdog([{cargo: (0.0, "cargo")}, {cargo: (3.0, "cargo")}],
                                                      finish_at=6)
        self.assertEqual(status, 0, stderr)
        self.assertIn("still working (cargo 3s)", stderr)
        self.assertEqual(killed, [])

    def test_a_step_busy_past_the_limit_stops_only_cargos_group(self):
        worker = (20, 1, True)
        samples = [{worker: (cpu, "rustc")} for cpu in (0.0, 3.0, 6.0)]
        status, stderr, killed, _ = self.run_watchdog(samples, busy_limit="8")
        self.assertEqual(status, 124, stderr)
        self.assertIn("past the 8s limit", stderr)
        self.assertEqual(killed, [mock.call(10, signal.SIGTERM), mock.call(10, signal.SIGKILL)])

    def test_hard_deadline_interrupts_a_compiler_probe(self):
        worker = (20, 1, True)
        status, stderr, killed, samples = self.run_watchdog([{}, {worker: (25.0, "rustc")}], deadline="4.5")
        self.assertEqual(status, 124, stderr)
        self.assertIn("exceeded its 4.5s liveness deadline", stderr)
        self.assertEqual(len(samples), 2)
        self.assertEqual(killed, [mock.call(10, signal.SIGTERM), mock.call(10, signal.SIGKILL)])

    def test_a_new_compiler_gets_no_probe_if_it_cannot_extend_the_build(self):
        worker = (20, 1, True)
        status, stderr, _, samples = self.run_watchdog([{}, {worker: (25.0, "rustc")}], busy_limit="8.5")
        self.assertEqual(status, 124, stderr)
        self.assertNotIn("still working", stderr)
        self.assertEqual(len(samples), 2)


class WindowsPassThroughTests(unittest.TestCase):
    """Windows lacks SIGHUP, process groups and pipe selectors; the watchdog must not use them."""

    def test_windows_runs_the_command_directly_and_keeps_its_status(self):
        module = load_watchdog()
        argv = ["cargo-watchdog.py", "--step", "windows fixture", "--",
                sys.executable, "-c", "raise SystemExit(7)"]
        # signal.SIGHUP is absent on Windows; removing it proves the Windows path never reads it.
        sighup = module.signal.SIGHUP
        del module.signal.SIGHUP
        try:
            with mock.patch.object(module.os, "name", "nt"), mock.patch.object(sys, "argv", argv):
                self.assertEqual(module.main(), 7)
        finally:
            module.signal.SIGHUP = sighup


if __name__ == "__main__":
    unittest.main(verbosity=2)
