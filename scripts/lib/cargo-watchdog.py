#!/usr/bin/env python3
"""Run Cargo with no-progress and optional wall-clock watchdogs.

BROCA_CARGO_LOCK_TIMEOUT_SECONDS defaults to 300 seconds; after Cargo reports
that it is waiting for a named file lock, no further output for this long is
reported as a lock timeout (exit 125). BROCA_CARGO_IDLE_TIMEOUT_SECONDS
defaults to 900 seconds; no output for this long is an idle timeout (exit 124)
unless Cargo's processes or its external compiler workers are still using CPU.

Silence alone doesn't mean Cargo is stuck: a cold build links its largest test
binaries, or a compiler works on one crate, for many minutes without a line of
output. So when the idle timeout passes, the watchdog asks how much CPU the
processes in Cargo's group and rustc workers compiling into its target directory
used since it last looked. At least
BROCA_CARGO_BUSY_CPU_SECONDS (default 5) counts as work in progress: it says so
once, then waits another idle period. A step stuck on a lock or a wedged
compiler cache uses no CPU and is stopped as before. Being busy can keep a silent
step alive for at most BROCA_CARGO_BUSY_LIMIT_SECONDS (default 3600) past its
last output, so a process spinning forever is still stopped. Every idle timeout
names the sampled processes and their CPU time, so the next stall says what hung.
External workers are observed, never signaled.

All values may be fractional seconds for tests. An optional
--deadline-seconds keeps callers' existing hard wall-clock limits (also exit
124). Ordinary Cargo exit statuses pass through unchanged.

Cargo's exit is watched directly, not inferred from its output pipes closing. A
descendant that outlives Cargo (a leaked test daemon, say) keeps those pipes
open, and waiting for them would turn a finished step into an idle timeout.
After Cargo exits, output is drained for BROCA_CARGO_EXIT_DRAIN_SECONDS
(default 5); a pipe still open then is reported, the leftover processes in
Cargo's private group are stopped, and Cargo's own status is returned.
"""

import argparse
import ctypes
from functools import lru_cache
import math
import os
from pathlib import Path
import re
import selectors
import signal
import struct
import subprocess
import sys
import threading
import time
from typing import Optional


LOCK_LINE = re.compile(rb"Blocking waiting for file lock on ([^\r\n]+)")
TERMINATE_GRACE_SECONDS = 0.25


def positive_seconds(name: str, default: str) -> float:
    raw = os.environ.get(name)
    if raw is None:
        raw = default
    try:
        value = float(raw)
    except ValueError:
        raise ValueError(f"{name} must be a positive number, got {raw!r}")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive number, got {raw!r}")
    return value


def terminate_group(process: subprocess.Popen) -> int:
    """Stop Cargo and every child in its private process group."""
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    except OSError:
        pass

    deadline = time.monotonic() + TERMINATE_GRACE_SECONDS
    while process.poll() is None and time.monotonic() < deadline:
        time.sleep(0.01)

    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except OSError:
        pass
    return process.wait()


def cpu_seconds(text: str) -> float:
    """Parse ps's cumulative CPU time: `[[dd-]hh:]mm:ss[.ff]` (Linux) or `mm:ss.ff` (macOS)."""
    days = 0
    if "-" in text:
        day_text, text = text.split("-", 1)
        days = int(day_text)
    seconds = 0.0
    for part in text.split(":"):
        seconds = seconds * 60 + float(part)
    return days * 86400 + seconds


def watched_target(command: list) -> Optional[Path]:
    # A caller building another manifest or passing an explicit target directory may not be
    # writing to this checkout's target. Keep the ordinary group-only check for those calls.
    for arg in command:
        if arg == "--":
            break
        if arg.split("=", 1)[0] in ("--manifest-path", "--target-dir"):
            return None
    try:
        return Path(os.environ.get("CARGO_TARGET_DIR") or "target").resolve()
    except (OSError, RuntimeError, ValueError):
        return None


def rustc_outputs_to(argv: list, target: Path) -> bool:
    out_dirs = []
    for i, arg in enumerate(argv[1:], 1):
        if arg == b"--":
            break
        if arg == b"--out-dir":
            out_dirs.append(argv[i + 1] if i + 1 < len(argv) else b"")
        elif arg.startswith(b"--out-dir="):
            out_dirs.append(arg.split(b"=", 1)[1])
    if len(out_dirs) != 1:
        return False
    out_dir = Path(os.fsdecode(out_dirs[0]))
    if not out_dir.is_absolute():
        return False
    try:
        return target in out_dir.resolve(strict=True).parents
    except (OSError, RuntimeError, ValueError):
        return False


def build_cpu(pgid: int, target: Optional[Path]) -> dict:
    """Cumulative CPU and name keyed by (pid, start identity, external)."""
    if os.path.exists("/proc/self/stat"):
        return proc_build_cpu(pgid, target)
    try:
        listing = subprocess.run(
            ["ps", "-Aww", "-o", "pgid=,pid=,time=,comm="],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=10,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return {}
    return ps_build_cpu(listing, pgid, target, darwin_rustc_cpu if sys.platform == "darwin" else None)


def ps_build_cpu(listing: str, pgid: int, target: Optional[Path], external_rustc_cpu) -> dict:
    usage = {}
    for line in listing.splitlines():
        fields = line.split(None, 3)
        if len(fields) < 3:
            continue
        try:
            pid = int(fields[1])
            name = fields[3] if len(fields) > 3 else "?"
            if fields[0] == str(pgid):
                usage[pid, None, False] = (cpu_seconds(fields[2]), name)
            elif target is not None and external_rustc_cpu and name.rsplit("/", 1)[-1] == "rustc":
                sample = external_rustc_cpu(pid, target)
                if sample is not None:
                    start, cpu = sample
                    usage[pid, start, True] = (cpu, name)
        except ValueError:
            continue
    return usage


def proc_stat(path: Path, ticks: int):
    # The command name may contain spaces and parentheses. After the last ')' the fields are
    # state, ppid, pgrp, ..., utime and stime at 11 and 12, and starttime at 19.
    name, _, rest = path.read_text(errors="replace").rpartition(")")
    fields = rest.split()
    return int(fields[2]), int(fields[19]), (int(fields[11]) + int(fields[12])) / ticks, name.partition("(")[2]


def proc_build_cpu(pgid: int, target: Optional[Path], proc: Path = Path("/proc")) -> dict:
    ticks = os.sysconf("SC_CLK_TCK")
    usage = {}
    try:
        entries = list(proc.iterdir())
    except OSError:
        return usage
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            stat = entry / "stat"
            group, start, cpu, name = proc_stat(stat, ticks)
            external = group != pgid
            if external:
                if target is None or name != "rustc" or (entry / "exe").readlink().name != "rustc":
                    continue
                argv = (entry / "cmdline").read_bytes().split(b"\0")
                # The PID could have been reused between reading stat and reading the command.
                current_group, current_start, _, current_name = proc_stat(stat, ticks)
                if (current_group, current_start, current_name) != (group, start, name):
                    continue
                if not rustc_outputs_to(argv, target):
                    continue
            usage[int(entry.name), start, external] = (cpu, name)
        except (OSError, IndexError, ValueError):
            continue
    return usage


@lru_cache(maxsize=1)
def darwin_libc():
    libc = ctypes.CDLL(None)
    libc.sysctl.argtypes = [ctypes.POINTER(ctypes.c_int), ctypes.c_uint, ctypes.c_void_p,
                            ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t]
    libc.proc_pid_rusage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
    return libc


def parse_darwin_argv(data):
    # KERN_PROCARGS2 begins with argc, the executable path and NUL padding. Stop after argc
    # strings: the kernel appends the environment, which isn't needed for attribution.
    if len(data) < 4:
        return None
    argc, = struct.unpack_from("=i", data)
    if not 0 < argc < len(data):
        return None
    values = []
    i = 4
    for n in range(argc + 1):
        start = i
        while i < len(data) and data[i] != 0:
            i += 1
        if i == len(data):
            return None
        values.append(bytes(data[start:i]))
        i += 1
        if n == 0:
            while i < len(data) and data[i] == 0:
                i += 1
    return values[0], values[1:]


def darwin_argv(pid: int):
    sysctl = darwin_libc().sysctl
    mib = (ctypes.c_int * 3)(1, 49, pid)  # CTL_KERN, KERN_PROCARGS2
    size = ctypes.c_size_t()
    if sysctl(mib, len(mib), None, ctypes.byref(size), None, 0) != 0 or not size.value:
        return None
    data = ctypes.create_string_buffer(size.value)
    if sysctl(mib, len(mib), data, ctypes.byref(size), None, 0) != 0:
        return None
    return parse_darwin_argv(memoryview(data).cast("B")[:size.value])


def darwin_rusage(pid: int):
    # rusage_info_v0: a 16-byte UUID followed by ten uint64_t fields. User and system CPU time
    # are in nanoseconds; the kernel's process start timestamp is the identity token.
    info = (ctypes.c_uint64 * 12)()
    if darwin_libc().proc_pid_rusage(pid, 0, info) != 0 or not info[10] or info[11]:
        return None
    return info[10], (info[2] + info[3]) / 1e9


def darwin_rustc_cpu(pid: int, target: Path):
    try:
        sample = darwin_rusage(pid)
        if sample is None:
            return None
        command = darwin_argv(pid)
        current = darwin_rusage(pid)
    except (AttributeError, OSError):
        return None
    if command is None or current is None or sample[0] != current[0]:
        return None
    executable, argv = command
    if executable.rsplit(b"/", 1)[-1] == b"rustc" and argv[0].rsplit(b"/", 1)[-1] == b"rustc":
        if rustc_outputs_to(argv, target):
            return sample
    return None


def cpu_since(before: dict, after: dict) -> float:
    """External workers must match the target and process identity at both samples."""
    return sum(
        max(0.0, cpu - before.get(key, (0.0, ""))[0])
        for key, (cpu, _) in after.items()
        if not key[2] or key in before
    )


def describe_processes(usage: dict) -> str:
    busiest = sorted(usage.values(), reverse=True)[:5]
    return ", ".join(f"{name.rsplit('/', 1)[-1]} {cpu:.0f}s" for cpu, name in busiest) or "none"


def shell_status(returncode: int) -> int:
    return returncode if returncode >= 0 else 128 - returncode


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--step", required=True, help="human-readable Cargo step name")
    parser.add_argument(
        "--deadline-seconds",
        type=float,
        help="optional hard wall-clock limit, independent of output progress",
    )
    parser.add_argument(
        "--discard-stderr",
        action="store_true",
        help="read but do not display Cargo stderr (watchdog failures remain visible)",
    )
    parser.add_argument("command", nargs=argparse.REMAINDER, help="Cargo command after --")
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("a command is required after --")
    if args.deadline_seconds is not None and (
        not math.isfinite(args.deadline_seconds) or args.deadline_seconds <= 0
    ):
        parser.error("--deadline-seconds must be a positive number")

    if os.name == "nt":
        # Windows has no SIGHUP or process groups, and selectors cannot watch pipes there. The
        # watchdog exists for the macOS stuck-lock case; on Windows run Cargo directly, keeping
        # its output and exit status, and let the CI job timeout catch a hang.
        try:
            return subprocess.run(command).returncode
        except OSError as error:
            print(f"cargo watchdog: could not start step '{args.step}': {error}", file=sys.stderr)
            return 127

    try:
        lock_timeout = positive_seconds("BROCA_CARGO_LOCK_TIMEOUT_SECONDS", "300")
        idle_timeout = positive_seconds("BROCA_CARGO_IDLE_TIMEOUT_SECONDS", "900")
        exit_drain = positive_seconds("BROCA_CARGO_EXIT_DRAIN_SECONDS", "5")
        busy_cpu = positive_seconds("BROCA_CARGO_BUSY_CPU_SECONDS", "5")
        busy_limit = positive_seconds("BROCA_CARGO_BUSY_LIMIT_SECONDS", "3600")
    except ValueError as error:
        parser.error(str(error))

    target = watched_target(command)
    try:
        process = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            start_new_session=True,
        )
    except OSError as error:
        print(f"cargo watchdog: could not start step '{args.step}': {error}", file=sys.stderr)
        return 127

    stdout = process.stdout
    stderr = process.stderr
    assert stdout is not None and stderr is not None
    selector = selectors.DefaultSelector()
    pending_lines = {}
    for stream, output in (
        (stdout, sys.stdout.buffer),
        (stderr, None if args.discard_stderr else sys.stderr.buffer),
    ):
        selector.register(stream, selectors.EVENT_READ, (stream, output))
        pending_lines[stream] = b""

    # A thread reaps Cargo and wakes the selector through this pipe, so its exit is seen as soon
    # as it happens rather than at the next timeout. The thread owns the write end and closes it
    # itself, so a late write can never land on a descriptor this process has reused.
    exit_read, exit_write = os.pipe()

    def report_exit():
        try:
            process.wait()
            os.write(exit_write, b"x")
        except OSError:
            pass
        finally:
            os.close(exit_write)

    selector.register(exit_read, selectors.EVENT_READ, None)
    threading.Thread(target=report_exit, daemon=True).start()
    output_streams = {stdout, stderr}
    exited_at = None

    started = time.monotonic()
    last_output = started
    # When the idle clock last restarted, by output or by CPU activity, and the CPU sample taken
    # then. Output clears the sample rather than taking a new one, so a
    # chatty step never pays for listing processes; a silent step then takes its first sample
    # at the idle timeout and decides after a short probe.
    idle_since = started
    cpu_sample = build_cpu(process.pid, target)
    probe = min(60.0, idle_timeout / 4)
    probe_until = None
    lock_name = None
    lock_started = None
    interrupted = []

    def remember_signal(signum, _frame):
        interrupted.append(signum)

    previous_handlers = {}
    for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        previous_handlers[signum] = signal.signal(signum, remember_signal)

    try:
        while output_streams:
            now = time.monotonic()
            if interrupted:
                signum = interrupted[0]
                terminate_group(process)
                return 128 + signum

            if exited_at is not None and now - exited_at >= exit_drain:
                status = shell_status(process.returncode)
                print(
                    f"cargo watchdog: step '{args.step}' exited with status {status}, but a "
                    f"process it started still holds its output open {exit_drain:g}s later; "
                    "stopping what is left of Cargo's process group",
                    file=sys.stderr,
                    flush=True,
                )
                terminate_group(process)
                return status

            if lock_name is not None and lock_started is not None and now - lock_started >= lock_timeout:
                print(
                    f"cargo watchdog: step '{args.step}' is still waiting for file lock "
                    f"on {lock_name} after {lock_timeout:g}s; terminating Cargo process group "
                    "(exit 125)",
                    file=sys.stderr,
                    flush=True,
                )
                terminate_group(process)
                return 125

            elapsed = now - started
            if args.deadline_seconds is not None and elapsed >= args.deadline_seconds:
                print(
                    f"gate: command exceeded its {args.deadline_seconds:g}s liveness deadline "
                    f"(wedged?): {args.step}; terminating Cargo process group (exit 124)",
                    file=sys.stderr,
                    flush=True,
                )
                terminate_group(process)
                return 124

            idle = now - idle_since
            probe_remaining = probe_until - now if probe_until is not None else 0.0
            if idle >= idle_timeout and probe_remaining <= 0:
                usage = build_cpu(process.pid, target)
                now = time.monotonic()
                if args.deadline_seconds is not None and now - started >= args.deadline_seconds:
                    continue
                silent = now - last_output
                if cpu_sample is None and silent < busy_limit:
                    cpu_sample = usage
                    probe_until = min(now + probe, last_output + busy_limit)
                    continue
                used = cpu_since(cpu_sample, usage) if cpu_sample is not None else 0.0
                if (cpu_sample is not None and used < busy_cpu and probe_until is None
                        and silent + probe + idle_timeout <= busy_limit):
                    # A compiler that started just before this check has no baseline. Give it
                    # one chance to show CPU growth instead of crediting its lifetime CPU time.
                    fresh = {key: value for key, value in usage.items() if key[2] and key not in cpu_sample}
                    if fresh:
                        cpu_sample.update(fresh)
                        probe_until = now + probe
                        continue
                if used >= busy_cpu and silent + idle_timeout <= busy_limit:
                    print(
                        f"cargo watchdog: step '{args.step}' has printed nothing for {silent:.0f}s "
                        f"but its processes used {used:.0f}s of CPU in the last {idle:.0f}s; "
                        f"still working ({describe_processes(usage)})",
                        file=sys.stderr,
                        flush=True,
                    )
                    idle_since = now
                    cpu_sample = usage
                    probe_until = None
                    continue
                reason = (
                    f"made no output progress for {silent:.0f}s while its processes kept using CPU, "
                    f"past the {busy_limit:g}s limit"
                    if used >= busy_cpu
                    else f"made no output progress for {silent:.0f}s and its processes used "
                    f"{used:.1f}s of CPU in the last {idle:.0f}s"
                )
                print(
                    f"cargo watchdog: step '{args.step}' {reason}; processes: "
                    f"{describe_processes(usage)}; terminating Cargo process group (exit 124)",
                    file=sys.stderr,
                    flush=True,
                )
                terminate_group(process)
                return 124

            remaining = [probe_remaining if probe_remaining > 0 else idle_timeout - idle]
            if exited_at is not None:
                remaining.append(exit_drain - (now - exited_at))
            if lock_name is not None and lock_started is not None:
                remaining.append(lock_timeout - (now - lock_started))
            if args.deadline_seconds is not None:
                remaining.append(args.deadline_seconds - elapsed)
            events = selector.select(max(0.0, min(remaining)))
            if not events:
                continue

            for key, _ in events:
                if key.data is None:
                    selector.unregister(exit_read)
                    exited_at = time.monotonic()
                    continue
                stream, output = key.data
                data = os.read(stream.fileno(), 65536)
                if not data:
                    selector.unregister(stream)
                    output_streams.discard(stream)
                    stream.close()
                    continue

                if output is not None:
                    output.write(data)
                    output.flush()
                last_output = time.monotonic()
                idle_since = last_output
                cpu_sample = None
                probe_until = None

                buffered = pending_lines[stream] + data
                lines = buffered.split(b"\n")
                pending_lines[stream] = lines.pop()
                for line in lines:
                    lock_match = LOCK_LINE.search(line)
                    if lock_match:
                        observed_lock = lock_match.group(1).decode("utf-8", errors="replace").strip()
                        if observed_lock != lock_name:
                            lock_name = observed_lock
                            lock_started = time.monotonic()
                    elif lock_name is not None:
                        # Cargo has emitted output after the lock notice, so it acquired the lock.
                        lock_name = None
                        lock_started = None

        return shell_status(process.wait())
    finally:
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
        selector.close()
        os.close(exit_read)
        for stream in (stdout, stderr):
            if not stream.closed:
                stream.close()


if __name__ == "__main__":
    raise SystemExit(main())
