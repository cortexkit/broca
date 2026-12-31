#!/usr/bin/env python3
"""Exercise archive/shard guards and the workflow dependency graph without compiling."""
import copy
import json
import hashlib
import io
import importlib.util
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import tarfile
import tomllib
import unittest
import zipfile
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[1]
CARGO = r'''#!/usr/bin/env python3
import json, os, pathlib, sys
args = sys.argv[1:]
with open(os.environ['EVENTS'], 'a') as f:
    f.write(json.dumps(args) + '\n')
if args[:2] == ['nextest', 'archive']:
    pathlib.Path(args[args.index('--archive-file') + 1]).write_text('fixture archive')
elif args[:2] == ['nextest', 'list']:
    print(json.dumps({'test-count': int(os.environ.get('NEXTEST_COUNT', '1'))}))
elif args[:2] == ['nextest', 'run']:
    if not os.environ.get('NO_CLOCK_PASS'):
        print('PASS [0.01s] ( 1/1) broca-module::it test_clock::test_clock_feature_is_enabled_for_retention_tests')
    print('Summary [0.01s] 1 test run: 1 passed')
    if os.environ.get('UNRUN_SHARD') and '--partition' in args:
        print('warning: 1/2 tests were not run')
        print('error: test run failed')
        sys.exit(100)
    sys.exit(int(os.environ.get('RUN_EXIT', '0')))
elif args[0] == 'test' and '--list' in args:
    for binary in ('fixture', 'live'):
        print(f'Running tests/{binary}.rs (target/debug/{binary})')
        print('1 test, 0 benchmarks')
else:
    sys.exit('unexpected cargo: ' + repr(args))
'''


class FastRustInvariants(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location('fast_invariants', ROOT / 'scripts/check-fast-rust-invariants.py')
        assert spec is not None and spec.loader is not None
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)
        self.tmp = tempfile.TemporaryDirectory(prefix='broca-invariants-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        paths = (
            'Cargo.lock',
            'crates/broca-replay/tests/bench_envelope_is_representative.rs',
            'crates/broca-wire/src/role.rs', 'crates/broca-wire/src/lib.rs',
        )
        for name in paths:
            destination = self.root / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(ROOT / name, destination)
        shutil.copytree(ROOT / 'crates/broca-wire/tests/golden',
                        self.root / 'crates/broca-wire/tests/golden')

    def test_current_file_invariants(self):
        self.module.check(self.root)

    def test_unreviewed_protocol_pair_fails(self):
        lock = self.root / 'Cargo.lock'
        lock.write_text('[[package]]\nname="subc-protocol"\nversion="0.1.0"\n'
                        '[[package]]\nname="subc-protocol"\nversion="9.9.9"\n')
        with self.assertRaisesRegex(ValueError, 'needs replay envelope review'):
            self.module.check(self.root)

    def test_changed_golden_bytes_fail(self):
        golden = self.root / 'crates/broca-wire/tests/golden/session_head.json'
        golden.write_bytes(golden.read_bytes() + b'\n')
        with self.assertRaisesRegex(ValueError, 'golden hash mismatch'):
            self.module.check(self.root)

    def test_missing_golden_inventory_fails(self):
        for path in (self.root / 'crates/broca-wire/tests/golden').glob('run_status.*'):
            path.unlink()
        with self.assertRaisesRegex(ValueError, 'run.status golden inventory'):
            self.module.check(self.root)


class PrepushDispatch(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='broca-prepush-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / 'scripts').mkdir()
        shutil.copy(ROOT / 'scripts/prepush.sh', self.root / 'scripts/prepush.sh')
        (self.root / 'scripts/lib').mkdir()
        shutil.copy(ROOT / 'scripts/lib/prepush-report.sh', self.root / 'scripts/lib/prepush-report.sh')
        shutil.copy(ROOT / 'scripts/lib/exit-guard.sh', self.root / 'scripts/lib/exit-guard.sh')
        shutil.copy(ROOT / 'scripts/lib/prepush-motor-timing.py', self.root / 'scripts/lib/prepush-motor-timing.py')
        (self.root / 'scripts/prepare-prepush-windows.py').write_text('''import argparse
from pathlib import Path
p=argparse.ArgumentParser()
p.add_argument('--output'); p.add_argument('--source-cache'); p.add_argument('--cache')
p.add_argument('--require-snapshot-visible',action='store_true')
a=p.parse_args(); Path(a.output).mkdir(parents=True, exist_ok=True)
(Path(a.output)/'fixture-input').write_text('verified fixture')
''')
        (self.root / '.gitignore').write_text('target/\nlane-pool/\n.prepush-runtime/\nbin/\nevents\n*.started\n')
        subprocess.run(['git', 'init', '-q', str(self.root)], check=True, capture_output=True)
        subprocess.run(['git', '-C', str(self.root), 'add', 'scripts', '.gitignore'], check=True, capture_output=True)
        subprocess.run(['git', '-C', str(self.root), '-c', 'user.name=Test',
                        '-c', 'user.email=test@example.invalid', '-c', 'core.hooksPath=/dev/null',
                        'commit', '-qm', 'fixture'], check=True, capture_output=True)
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        ck = self.bin / 'ck'
        ck.write_text('''#!/usr/bin/env python3
import atexit, fcntl, json, os, pathlib, sys, time
lane = sys.argv[-1].split()[-1]
root = pathlib.Path(os.environ['FIXTURE'])
cpus = int(sys.argv[sys.argv.index('--vcpus') + 1]) if '--vcpus' in sys.argv else 2
def reserve(delta):
    with (root / 'target/cpu.lock').open('a+') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        path = root / 'target/cpus.json'
        state = json.loads(path.read_text()) if path.exists() else {'active': 0, 'peak': 0, 'starts': 0}
        state['active'] += delta
        state['peak'] = max(state['peak'], state['active'])
        if delta > 0 and lane != 'fast':
            state['starts'] += 1
            if state['starts'] <= 5:
                state.setdefault('first_wave', []).append(lane)
        path.write_text(json.dumps(state))
        return state['starts']
barrier = os.open(root / 'target/barrier', os.O_RDWR) if os.environ.get('CPU_BARRIER') and lane != 'fast' else None
starts = reserve(cpus)
atexit.register(reserve, -cpus)
if barrier is not None:
    if starts <= 5:
        if starts == 5:
            os.write(barrier, b'x' * 5)
        os.read(barrier, 1)
    os.close(barrier)
record = pathlib.Path(sys.argv[sys.argv.index('--record-file') + 1])
record.write_text('{"type":"accepted"}\\n')
with (root / 'events').open('a') as out:
    out.write(' '.join(sys.argv[1:]) + '\\n')
if lane == os.environ.get('REFUSE_LANE'):
    print('ck motor run: refused before start: runner_full: hosted_capacity')
    sys.exit(200)
if lane == os.environ.get('UNKNOWN_LANE') or (os.environ.get('UNKNOWN_ALL') and lane != 'fast'):
    print('ck motor run: connection lost; outcome unknown')
    sys.exit(201)
(root / (lane + '.started')).touch()
with record.open('a') as events:
    import json
    events.write(json.dumps({'type':'started','started_at_ms':time.time_ns()//1000000})+'\\n')
    events.write(json.dumps({'type':'terminal','wall_ms':17,'queue_wait_ms':1})+'\\n')
if lane == os.environ.get('FAIL_LANE'):
    if lane == 'linux-msrv':
        print('error[E0599]: fixture MSRV compiler error')
    print('FAIL broca-module::it permissions::warming_route')
    sys.exit(19)
if lane == 'windows' and os.environ.get('OWNER_PARTIAL'):
    print('owner-distinct check not run: token cannot assign a foreign owner')
print('Summary: 1 test run: 1 passed')
''')
        ck.chmod(0o755)

    def run_prepush(self, *, checkout=None, **extra):
        env = dict(os.environ, PATH=f'{self.bin}:{os.environ["PATH"]}',
                   FIXTURE=str(self.root), BROCA_PREPUSH_LANE_POOL=str(self.root / 'lane-pool'))
        env.update(extra)
        return subprocess.run(['bash', 'scripts/prepush.sh'], cwd=checkout or self.root,
                               env=env, capture_output=True, text=True)

    def test_generated_inputs_are_never_tracked(self):
        tracked = subprocess.check_output(['git', 'ls-files', '--', 'prepush-inputs'],
                                          cwd=ROOT, text=True)
        self.assertEqual(tracked, '', 'generated prepush-inputs paths must not be committed')

    def test_tracked_inputs_refuse_dispatch_even_in_a_clean_candidate(self):
        inputs = self.root / 'prepush-inputs'
        inputs.mkdir()
        (inputs / 'fixture-input').write_text('generated bytes')
        subprocess.run(['git', 'add', 'prepush-inputs'], cwd=self.root, check=True)
        subprocess.run(['git', '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid',
                        '-c', 'core.hooksPath=/dev/null', 'commit', '-qm', 'tracked input fixture'],
                       cwd=self.root, check=True)
        result = self.run_prepush()
        self.assertEqual(result.returncode, 200, result.stdout + result.stderr)
        self.assertIn('generated prepush-inputs paths must not be tracked', result.stderr)
        self.assertIn('prepush-inputs/fixture-input', result.stderr)
        self.assertFalse((self.root / 'events').exists())

    def test_default_lane_pool_is_checkout_specific_and_outside_worker_pool(self):
        home = self.root / 'target/home'
        result = self.run_prepush(BROCA_PREPUSH_LANE_POOL='', HOME=str(home), FAIL_LANE='fast')
        self.assertNotEqual(result.returncode, 0)
        physical_root = self.root.resolve()
        checkout_id = physical_root.name + '-' + hashlib.sha256(str(physical_root).encode()).hexdigest()[:12]
        expected = home / 'Work/Projects/CortexKit-scratch/broca-prepush-lanes' / checkout_id / 'fast'
        event = shlex.split((self.root / 'events').read_text())
        self.assertEqual(Path(event[event.index('--cwd') + 1]), expected)
        self.assertTrue(expected.is_dir())

    def test_default_lane_pool_id_is_stable_through_a_checkout_symlink(self):
        alias = self.bin / 'checkout-alias'
        alias.symlink_to(self.root, target_is_directory=True)
        home = self.root / 'target/home'
        result = self.run_prepush(checkout=alias, BROCA_PREPUSH_LANE_POOL='', HOME=str(home), FAIL_LANE='fast')
        self.assertNotEqual(result.returncode, 0)
        physical_root = self.root.resolve()
        checkout_id = physical_root.name + '-' + hashlib.sha256(str(physical_root).encode()).hexdigest()[:12]
        expected = home / 'Work/Projects/CortexKit-scratch/broca-prepush-lanes' / checkout_id / 'fast'
        event = shlex.split((self.root / 'events').read_text())
        self.assertEqual(Path(event[event.index('--cwd') + 1]), expected)
        self.assertTrue(expected.is_dir())

    def test_fast_failure_prevents_heavy_dispatch_and_replays_failure(self):
        result = self.run_prepush(FAIL_LANE='fast')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        events = (self.root / 'events').read_text().splitlines()
        self.assertEqual(len(events), 1)
        self.assertIn('--platform linux --net', events[0])
        self.assertIn('--lane fast', events[0])
        self.assertIn('heavy lanes NOT RUN', result.stdout)
        self.assertIn('FAILED fast', result.stdout)
        self.assertGreaterEqual(result.stdout.count('permissions::warming_route'), 2)

    def test_heavy_lanes_parallel_and_windows_failure_not_hidden(self):
        (self.root / 'target').mkdir()
        os.mkfifo(self.root / 'target/barrier')
        # Hold the first wave until all five jobs have started so checkout duration
        # does not affect the parallel-dispatch check.
        result = self.run_prepush(FAIL_LANE='windows', CPU_BARRIER='1')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        events = (self.root / 'events').read_text().splitlines()
        self.assertEqual(len(events), 13)
        self.assertIn('--lane fast', events[0])
        self.assertTrue(any('--vcpus 8' in e and '--lane linux-lint' in e for e in events))
        self.assertTrue(any('--platform windows' in e and '--lane windows' in e for e in events))
        windows = next(e for e in events if '--platform windows' in e)
        self.assertNotIn('--net', windows)
        self.assertNotIn('--sibling', windows)
        self.assertIn('--vcpus 8', windows)
        self.assertIn('export CARGO_TARGET_DIR=', windows)
        requests = {e.split('--lane ')[-1].strip("'\""): shlex.split(e) for e in events}
        sizes = {'fast': 2, 'linux-small': 2, 'linux-production': 4, 'macos': 2,
                 'linux-lint': 8, 'linux-unit': 4, 'windows': 8, 'linux-msrv': 8, 'linux-deploy': 8,
                 **{f'linux-integration-{shard}': 8 for shard in range(1, 5)}}
        for name, cpus in sizes.items():
            args = requests[name]
            self.assertEqual(args[args.index('--vcpus') + 1], str(cpus))
        linux = [shlex.split(e) for e in events if '--lane linux-' in e]
        self.assertEqual(len(linux), 10)
        self.assertEqual(len({e[e.index('--cwd') + 1] for e in linux}), 10)
        self.assertTrue(any('--lane linux-small' in e for e in events))
        for old in ('linux-operator', 'linux-wal', 'linux-portable'):
            self.assertNotIn(old, requests)
        self.assertIn('FAILED windows', result.stdout)
        self.assertNotIn('FAILED linux', result.stdout)
        self.assertGreaterEqual(result.stdout.count('permissions::warming_route'), 2)
        self.assertFalse((self.root / 'lane-pool/windows/prepush-inputs').exists())
        state = json.loads((self.root / 'target/cpus.json').read_text())
        self.assertEqual(state['peak'], 32)
        self.assertEqual(set(state['first_wave']), {'linux-unit', 'linux-production', 'windows',
                                                   'linux-integration-4', 'linux-integration-2'})

    def test_success_reports_every_lane_and_wall_time(self):
        result = self.run_prepush()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('prepush lane summary', result.stdout)
        self.assertIn('total wall', result.stdout)
        for lane in ('fast', 'linux-small', 'linux-lint', 'linux-unit', 'windows', 'macos'):
            self.assertRegex(result.stdout, rf'{lane}\s+PASS\s+exit=0\s+wall=\d+s')
        self.assertIn('request-to-start=', result.stdout)
        self.assertIn('run=0.017s', result.stdout)
        self.assertIn('measured critical path ends at', result.stdout)
        self.assertIn('known reservation-time floor at 32 vCPUs', result.stdout)
        common = subprocess.check_output(['git', '-C', str(self.root), 'rev-parse',
                                          '--path-format=absolute', '--git-common-dir'], text=True).strip()
        lane_common = subprocess.check_output(['git', '-C', str(self.root / 'lane-pool/linux-unit'),
                                               'rev-parse', '--path-format=absolute', '--git-common-dir'], text=True).strip()
        self.assertEqual(lane_common, common)

    def test_windows_foreign_owner_gap_is_named_partial_not_full_pass(self):
        result = self.run_prepush(OWNER_PARTIAL='1')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertRegex(result.stdout, r'windows\s+PARTIAL\s+exit=0')
        self.assertNotRegex(result.stdout, r'windows\s+PASS\s+exit=0')
        self.assertIn('owner-distinct check not run: token cannot assign a foreign owner', result.stdout)

    def test_windows_summary_records_runner_instance(self):
        import re
        source = (ROOT / 'scripts/lib/prepush-lane.sh').read_text()
        summary = re.search(r'^summary\(\) \{.*?^\}', source, re.M | re.S)
        self.assertIsNotNone(summary)
        assert summary is not None
        script = ('set -euo pipefail\nlane=windows; labels=(); codes=(); times=(); files=(); '
                  'owner_partial=0; begin=$SECONDS; log_dir=fixture; scratch=fixture\n' +
                  summary.group(0) + '\nsummary\n')
        for host in ('ally', 'windows', None):
            with self.subTest(host=host):
                env = dict(os.environ)
                env.pop('MOTOR_RUNNER_INSTANCE', None)
                if host is not None:
                    env['MOTOR_RUNNER_INSTANCE'] = host
                result = subprocess.run(['bash', '-c', script], env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn('==> windows summary', result.stdout)
                self.assertIn('prepush: Windows runner instance=' + (host or 'unreported'), result.stdout)

    def test_linux_fixture_builds_omit_empty_offline_config_arrays(self):
        import re
        source = (ROOT / 'scripts/lib/prepush-lane.sh').read_text()
        function = re.search(r'^fixtures\(\) \{.*?^\}', source, re.M | re.S)
        self.assertIsNotNone(function)
        assert function is not None
        shutil.copy(ROOT / 'scripts/ci-fixture-revisions.conf', self.root / 'scripts/ci-fixture-revisions.conf')
        scratch = self.root / 'target/fixture scratch'
        target = self.root / 'target/build cache'
        (target / 'debug').mkdir(parents=True)
        for name in ('ck-subc', 'fake-aft-stub', 'ck', 'ck-claustrum', 'ck-auth'):
            (target / 'debug' / name).write_text('fixture binary')
        surface = target / 'fake-surface-target/debug'
        surface.mkdir(parents=True)
        (surface / 'fake-surface').write_text('fixture binary')
        script = '''set -euo pipefail
platform=linux; lane=linux-unit
checkout_pin() {
  mkdir -p "$3/crates/credentials-module/tests/fixtures"
  printf '{}' > "$3/crates/credentials-module/tests/fixtures/enrollment_wire_contract.json"
}
cargo() {
  python3 -c 'import json,sys; open("cargo-args", "a").write(json.dumps(sys.argv[1:])+"\\n")' "$@"
}
bash() { :; }
''' + function.group(0) + '\nfixtures\n'
        env = dict(os.environ, scratch=str(scratch), CARGO_TARGET_DIR=str(target))
        result = subprocess.run(['bash', '-c', script], cwd=self.root, env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        commands = [json.loads(line) for line in (self.root / 'cargo-args').read_text().splitlines()]
        self.assertEqual(len(commands), 3)
        for command, package in zip(commands, ('subc-core', 'credentials-module')):
            self.assertEqual(command[:3], ['build', '--locked', '--manifest-path'])
            self.assertEqual(command[-3:], ['-p', package, '--bins'])
            self.assertNotIn('', command)
            self.assertNotIn('--offline', command)
        self.assertTrue((scratch / 'fixtures.tar.gz').is_file())

    def test_linux_broker_setup_passes_no_empty_option_word(self):
        import re
        source = (ROOT / 'scripts/lib/prepush-lane.sh').read_text()
        function = re.search(r'^broker\(\) \{.*?^\}', source, re.M | re.S)
        self.assertIsNotNone(function)
        assert function is not None
        script = '''set -euo pipefail
platform=linux
python3() {
  [[ "$RUNNER_TEMP" == "$scratch" && "$GITHUB_ENV" == "$scratch/nats.env" ]]
  printf '%s\\n' "$#" "$@" > "$scratch/broker-args"
}
''' + function.group(0) + '\nbroker\n'
        result = subprocess.run(['bash', '-c', script], env=dict(os.environ, scratch=str(self.root)),
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual((self.root / 'broker-args').read_text().splitlines(),
                         ['1', 'scripts/install-ci-nats.py'])

    def test_concurrent_cpu_requests_never_exceed_32(self):
        (self.root / 'target').mkdir()
        os.mkfifo(self.root / 'target/barrier')
        result = self.run_prepush(CPU_BARRIER='1')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        state = json.loads((self.root / 'target/cpus.json').read_text())
        self.assertEqual(state['active'], 0)
        self.assertEqual(state['peak'], 32)
        self.assertEqual(set(state['first_wave']), {'linux-unit', 'linux-production', 'windows',
                                                   'linux-integration-4', 'linux-integration-2'})
        self.assertIn('at most 32 concurrent (76 across queued lanes)', result.stdout)

    def test_capacity_refusal_keeps_its_name_and_does_not_skip_other_lanes(self):
        result = self.run_prepush(REFUSE_LANE='linux-integration-3')
        self.assertNotEqual(result.returncode, 0)
        self.assertRegex(result.stdout, r'linux-integration-3\s+NOT-RUN\s+exit=200')
        self.assertIn('runner_full: hosted_capacity', result.stdout)
        self.assertNotRegex(result.stdout, r'linux-integration-3\s+PASS')
        self.assertTrue((self.root / 'linux-unit.started').exists())
        self.assertTrue((self.root / 'linux-small.started').exists())

    def test_caller_selects_installed_tomllib_python_over_old_default(self):
        real_python = shlex.quote(sys.executable)
        scripts = {
            'python3': 'if [ "$1" = -c ] && [ "$2" = "import tomllib" ]; then exit 1; fi\n'
                       f'exec {real_python} "$@"',
            'python3.14': 'if [ "$1" = scripts/prepare-prepush-windows.py ]; then touch "$FIXTURE/selected-prepare.started"; fi\n'
                          f'exec {real_python} "$@"',
        }
        for name, body in scripts.items():
            path = self.bin / name
            path.write_text('#!/bin/sh\n' + body + '\n')
            path.chmod(0o755)
        result = self.run_prepush()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue((self.root / 'selected-prepare.started').exists())

    def test_missing_tomllib_interpreter_is_named_not_run(self):
        body = ('#!/bin/sh\nif [ "$1" = -c ] && [ "$2" = "import tomllib" ]; then exit 1; fi\n'
                f'exec {shlex.quote(sys.executable)} "$@"\n')
        for name in ('python3', 'python3.14', 'python3.13', 'python3.12', 'python3.11', 'python'):
            path = self.bin / name
            path.write_text(body)
            path.chmod(0o755)
        result = self.run_prepush()
        self.assertNotEqual(result.returncode, 0)
        self.assertRegex(result.stdout, r'windows\s+NOT-RUN\s+exit=204')
        self.assertIn('requires an installed Python 3.11+', result.stdout)
        self.assertFalse((self.root / 'windows.started').exists())

    def test_unknown_jobs_do_not_release_cpu_budget_for_more_requests(self):
        result = self.run_prepush(UNKNOWN_ALL='1')
        self.assertNotEqual(result.returncode, 0)
        events = (self.root / 'events').read_text().splitlines()
        self.assertEqual(len(events), 6)
        for lane in ('linux-lint', 'linux-small', 'linux-msrv', 'linux-deploy',
                     'linux-integration-1', 'linux-integration-3', 'macos'):
            self.assertRegex(result.stdout, rf'{lane}\s+NOT-RUN\s+exit=204')
            self.assertFalse((self.root / (lane + '.started')).exists())
        self.assertIn('UNKNOWN jobs still hold the remaining vCPU budget', result.stdout)

    def test_small_lane_keeps_independent_checks_after_operator_failure(self):
        import re
        source = (ROOT / 'scripts/lib/prepush-lane.sh').read_text()
        for name in ('fixtures', 'deploy'):
            source = re.sub(r'^' + name + r'\(\) \{.*?^\}',
                            name + '() { echo ' + name + ' >> "$FIXTURE/order"; }',
                            source, flags=re.M | re.S)
        (self.root / 'scripts/lib/prepush-lane.sh').write_text(source)
        (self.root / 'scripts/script-suites.sh').write_text('echo operator >> "$FIXTURE/order"; exit 19\n')
        for name, body in {
            'rustc': 'echo fixture rustc', 'git': 'exit 0', 'uname': 'echo Linux',
            'cargo': 'echo "cargo $* jobs=$CARGO_BUILD_JOBS" >> "$FIXTURE/order"',
        }.items():
            path = self.bin / name
            path.write_text('#!/bin/sh\n' + body + '\n')
            path.chmod(0o755)
        home = self.root / 'home'
        home.mkdir(mode=0o700)
        result = subprocess.run(['bash', 'scripts/prepush.sh', '--lane', 'linux-small'], cwd=self.root,
                                env=dict(os.environ, PATH=f'{self.bin}:{os.environ["PATH"]}',
                                         HOME=str(home), FIXTURE=str(self.root),
                                         CARGO_TARGET_DIR=str(self.root / 'target-cache')),
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        order = (self.root / 'order').read_text().splitlines()
        for command in ('cargo fetch --locked jobs=2', 'operator'):
            self.assertIn(command, order)
        self.assertNotIn('fixtures', order)
        self.assertNotIn('deploy', order)
        self.assertFalse(any('+1.96' in command for command in order))
        self.assertIn('operator scripts, pins and dependency guards', result.stdout)

    def test_dirty_persistent_worktree_is_not_checked_out_or_dispatched(self):
        pool = self.root / 'lane-pool'
        pool.mkdir()
        lane = pool / 'fast'
        subprocess.run(['git', '-C', str(self.root), 'worktree', 'add', '-q', '--detach', str(lane), 'HEAD'],
                       check=True, capture_output=True)
        dirty = lane / 'scripts/prepush.sh'
        dirty.write_text(dirty.read_text() + '\n# local work\n')
        result = self.run_prepush()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('lane worktree is dirty', result.stdout)
        self.assertIn('NOT-RUN fast', result.stdout)
        self.assertTrue(dirty.read_text().endswith('# local work\n'))
        self.assertFalse((self.root / 'events').exists())

    def test_existing_windows_inputs_are_not_adopted_or_deleted(self):
        pool = self.root / 'lane-pool'
        pool.mkdir()
        lane = pool / 'windows'
        subprocess.run(['git', '-C', str(self.root), 'worktree', 'add', '-q', '--detach', str(lane), 'HEAD'],
                       check=True, capture_output=True)
        inputs = lane / 'prepush-inputs'
        inputs.mkdir()
        (inputs / 'user-data').write_text('do not delete')
        result = self.run_prepush()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('NOT-RUN windows', result.stdout)
        self.assertEqual((inputs / 'user-data').read_text(), 'do not delete')
        self.assertFalse((self.root / 'windows.started').exists())

    def test_ignored_existing_windows_inputs_are_not_overwritten_or_deleted(self):
        pool = self.root / 'lane-pool'
        pool.mkdir()
        lane = pool / 'windows'
        subprocess.run(['git', '-C', str(self.root), 'worktree', 'add', '-q', '--detach', str(lane), 'HEAD'],
                       check=True, capture_output=True)
        exclude = Path(subprocess.check_output(['git', '-C', str(lane), 'rev-parse',
                                               '--git-path', 'info/exclude'], text=True).strip())
        with exclude.open('a') as out:
            out.write('\n/prepush-inputs/\n')
        inputs = lane / 'prepush-inputs'
        inputs.mkdir()
        (inputs / 'user-data').write_text('do not delete')
        result = self.run_prepush()
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue((inputs / 'user-data').is_file(), 'ignored input data was deleted')
        self.assertEqual((inputs / 'user-data').read_text(), 'do not delete')
        self.assertIn('refusing existing Windows input path', result.stdout)
        self.assertFalse((self.root / 'windows.started').exists())

    def test_unknown_windows_outcome_retains_inputs_and_refuses_reuse(self):
        result = self.run_prepush(UNKNOWN_LANE='windows')
        self.assertNotEqual(result.returncode, 0)
        self.assertRegex(result.stdout, r'windows\s+UNKNOWN\s+exit=201')
        inputs = self.root / 'lane-pool/windows/prepush-inputs'
        self.assertEqual((inputs / 'fixture-input').read_text(), 'verified fixture')
        (self.root / 'events').unlink()
        result = self.run_prepush()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('NOT-RUN windows', result.stdout)
        self.assertNotIn('--lane windows', (self.root / 'events').read_text())
        self.assertTrue(inputs.is_dir())

    def test_clean_persistent_lane_is_reused_at_the_exact_new_candidate(self):
        pool = self.root / 'lane-pool'
        pool.mkdir()
        lane = pool / 'fast'
        subprocess.run(['git', '-C', str(self.root), 'worktree', 'add', '-q', '--detach', str(lane), 'HEAD'],
                       check=True, capture_output=True)
        inode = lane.stat().st_ino
        (self.root / 'candidate.txt').write_text('new candidate\n')
        subprocess.run(['git', '-C', str(self.root), 'add', 'candidate.txt'], check=True, capture_output=True)
        subprocess.run(['git', '-C', str(self.root), '-c', 'user.name=Test',
                        '-c', 'user.email=test@example.invalid', '-c', 'core.hooksPath=/dev/null',
                        'commit', '-qm', 'new candidate'], check=True, capture_output=True)
        expected = subprocess.check_output(['git', '-C', str(self.root), 'rev-parse', 'HEAD'], text=True).strip()
        result = self.run_prepush()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(lane.stat().st_ino, inode)
        actual = subprocess.check_output(['git', '-C', str(lane), 'rev-parse', 'HEAD'], text=True).strip()
        self.assertEqual(actual, expected)
        self.assertEqual((lane / 'candidate.txt').read_text(), 'new candidate\n')

    def test_lint_reuses_the_existing_portable_checkout_and_warm_target(self):
        pool = self.root / 'lane-pool'
        pool.mkdir()
        lane = pool / 'linux-portable'
        subprocess.run(['git', '-C', str(self.root), 'worktree', 'add', '-q', '--detach', str(lane), 'HEAD'],
                       check=True, capture_output=True)
        (lane / 'target').mkdir()
        marker = lane / 'target/warm-marker'
        marker.write_text('existing portable compiler cache')
        inode = lane.stat().st_ino
        result = self.run_prepush()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        event = next(shlex.split(line) for line in (self.root / 'events').read_text().splitlines()
                     if '--lane linux-lint' in line)
        self.assertEqual(event[event.index('--cwd')+1], str(lane))
        self.assertEqual(lane.stat().st_ino, inode)
        self.assertEqual(marker.read_text(), 'existing portable compiler cache')
        self.assertFalse((pool / 'linux-lint').exists())

    def test_refused_windows_is_not_run_and_fails_gate_by_name(self):
        result = self.run_prepush(REFUSE_LANE='windows')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertRegex(result.stdout, r'windows\s+NOT-RUN\s+exit=200')
        self.assertIn('NOT-RUN windows: complete output', result.stdout)
        self.assertNotIn('FAILED windows', result.stdout)
        self.assertFalse((self.root / 'windows.started').exists())

    def test_operator_failure_is_required_but_does_not_block_native_dispatch(self):
        result = self.run_prepush(FAIL_LANE='linux-small')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('FAILED linux-small', result.stdout)
        self.assertTrue((self.root / 'linux-unit.started').exists())
        self.assertTrue((self.root / 'windows.started').exists())
        self.assertTrue((self.root / 'linux-msrv.started').exists())
        self.assertTrue((self.root / 'linux-deploy.started').exists())

    def test_msrv_failure_summary_prints_first_error_and_complete_output(self):
        result = self.run_prepush(FAIL_LANE='linux-msrv')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        summary = result.stdout.split('==> prepush lane summary', 1)[1]
        self.assertIn('FIRST ERRORS linux-msrv', summary)
        self.assertIn('error[E0599]: fixture MSRV compiler error', summary)
        self.assertIn('FAILED linux-msrv: complete output', summary)

    def test_msrv_uses_installed_patch_toolchain_not_syncing_minor_alias(self):
        shutil.copy(ROOT / 'scripts/lib/prepush-lane.sh', self.root / 'scripts/lib/prepush-lane.sh')
        cargo = self.bin / 'cargo'
        cargo.write_text('''#!/usr/bin/env python3
import json, os, pathlib, sys
with (pathlib.Path(os.environ['FIXTURE']) / 'cargo-calls').open('a') as out:
    out.write(json.dumps(sys.argv[1:]) + '\\n')
(pathlib.Path(os.environ['FIXTURE']) / 'supplied-target').write_text(os.environ['CARGO_TARGET_DIR'])
(pathlib.Path(os.environ['FIXTURE']) / 'supplied-jobs').write_text(os.environ['CARGO_BUILD_JOBS'])
if '+1.96' in sys.argv:
    sys.exit('error: could not create temp file: Read-only file system')
print('fixture cargo completed')
''')
        cargo.chmod(0o755)
        for name, body in {'rustc': 'echo fixture rustc', 'git': 'exit 0',
                           'uname': 'echo Linux'}.items():
            path = self.bin / name
            path.write_text('#!/bin/sh\n' + body + '\n')
            path.chmod(0o755)
        home = self.root / 'home'
        home.mkdir(mode=0o700)
        env = dict(os.environ, PATH=f'{self.bin}:{os.environ["PATH"]}',
                   HOME=str(home), FIXTURE=str(self.root),
                   CARGO_TARGET_DIR=str(self.root / 'target-cache'))
        result = subprocess.run(['bash', 'scripts/prepush.sh', '--lane', 'linux-msrv'],
                                cwd=self.root, env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        calls = [json.loads(line) for line in (self.root / 'cargo-calls').read_text().splitlines()]
        self.assertIn(['+1.96.0', 'check', '--locked', '--workspace', '--all-targets'], calls)
        self.assertFalse(any('+1.96' in args for args in calls))
        self.assertEqual((self.root / 'supplied-target').read_text(), str(self.root / 'target-cache'))
        self.assertEqual((self.root / 'supplied-jobs').read_text(), '8')

    def test_lint_lane_retains_both_workspace_clippies_and_all_ci_features(self):
        shutil.copy(ROOT / 'scripts/lib/prepush-lane.sh', self.root / 'scripts/lib/prepush-lane.sh')
        cargo = self.bin / 'cargo'
        cargo.write_text('''#!/usr/bin/env python3
import json,os,pathlib,sys
assert os.environ['CARGO_BUILD_JOBS']=='8'
with (pathlib.Path(os.environ['FIXTURE'])/'lint-calls').open('a') as output:
    output.write(json.dumps(sys.argv[1:])+'\\n')
''')
        cargo.chmod(0o755)
        for name, body in {'git': 'exit 0', 'uname': 'echo Linux'}.items():
            path = self.bin / name
            path.write_text('#!/bin/sh\n' + body + '\n')
            path.chmod(0o755)
        home = self.root / 'home'
        home.mkdir(mode=0o700)
        result = subprocess.run(['bash', 'scripts/prepush.sh', '--lane', 'linux-lint'], cwd=self.root,
                                env=dict(os.environ, PATH=f'{self.bin}:{os.environ["PATH"]}',
                                         HOME=str(home), FIXTURE=str(self.root)), capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        calls = [json.loads(line) for line in (self.root / 'lint-calls').read_text().splitlines()]
        self.assertEqual(calls[0], ['fmt', '--all', '--', '--check'])
        self.assertEqual(len(calls), 3)
        for command in calls[1:]:
            self.assertEqual(command[:4], ['clippy', '--locked', '--workspace', '--all-targets'])
            self.assertEqual(command[-3:], ['--', '-D', 'warnings'])
            for feature in ('broca-provider/live', 'broca-provider/test-harness',
                            'broca-module-serve/test-clock'):
                self.assertIn(feature, command)
        self.assertNotIn('--target', calls[1])
        self.assertEqual(calls[2][calls[2].index('--target')+1], 'x86_64-pc-windows-gnu')

    def test_missing_file_tool_refuses_before_running_checks(self):
        lib = self.root / 'scripts/lib'
        lib.mkdir(exist_ok=True)
        shutil.copy(ROOT / 'scripts/lib/prepush-lane.sh', lib / 'prepush-lane.sh')
        tools = self.root / 'minimal-tools'
        tools.mkdir()
        for tool in ('bash', 'dirname', 'mkdir', 'mktemp', 'chmod', 'cat'):
            binary = shutil.which(tool)
            assert binary is not None
            (tools / tool).symlink_to(binary)
        uname = tools / 'uname'
        uname.write_text('#!/bin/sh\necho Linux\n')
        uname.chmod(0o755)
        home = self.root / 'home'
        home.mkdir(mode=0o700)
        env = dict(os.environ, PATH=str(tools), HOME=str(home))
        result = subprocess.run([str(tools / 'bash'), 'scripts/prepush.sh', '--lane', 'fast'],
                                cwd=self.root, env=env, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('MOTOR Linux build image is missing file(1)', result.stdout)
        self.assertNotIn('==> fast: fmt', result.stdout)
        self.assertNotIn('operator scripts, pins and dependency guards', result.stdout)

    def run_private_scratch_probe(self):
        lib = self.root / 'scripts/lib'
        lib.mkdir(exist_ok=True)
        shutil.copy(ROOT / 'scripts/lib/prepush-lane.sh', lib / 'prepush-lane.sh')
        logs = self.root / 'target/scratch'
        logs.mkdir(parents=True)
        logs.chmod(0o775)
        checkout = logs / 'checkouts/worker'
        (checkout / 'scripts/lib').mkdir(parents=True)
        for name in ('scripts/prepush.sh', 'scripts/lib/prepush-lane.sh', 'scripts/lib/prepush-report.sh',
                     'scripts/lib/exit-guard.sh'):
            shutil.copy(ROOT / name, checkout / name)
        home = self.root / 'home'
        home.mkdir(mode=0o700)
        tools = self.root / 'minimal-tools'
        tools.mkdir()
        for tool in ('bash', 'dirname', 'mkdir', 'mktemp', 'chmod', 'cat'):
            binary = shutil.which(tool)
            assert binary is not None
            (tools / tool).symlink_to(binary)
        for name, body in {
            'uname': 'echo Linux',
            'cc': 'exit 0',
            'file': 'printf "TEST_TMPDIR=%s\\nTEST_UMASK=%s\\n" "$TMPDIR" "$(umask)"; exit 1',
        }.items():
            path = tools / name
            path.write_text('#!/bin/sh\n' + body + '\n')
            path.chmod(0o755)
        env = dict(os.environ, PATH=str(tools), HOME=str(home))
        result = subprocess.run([str(tools / 'bash'), 'scripts/prepush.sh', '--lane', 'fast'],
                                cwd=checkout, env=env, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        return result, logs

    def test_test_processes_use_ci_umask_not_private_setup_umask(self):
        result, _ = self.run_private_scratch_probe()
        ambient = next(line.split('=', 1)[1] for line in result.stdout.splitlines()
                       if line.startswith('TEST_UMASK='))
        self.assertEqual(int(ambient, 8), 0o022,
                         'owner-only tests must distinguish explicit modes from the ambient default')

    def test_daemon_tmpdir_is_private_and_outside_group_writable_log_root(self):
        result, logs = self.run_private_scratch_probe()
        temporary = Path(next(line.split('=', 1)[1] for line in result.stdout.splitlines()
                              if line.startswith('TEST_TMPDIR=')))
        self.assertNotIn(logs, temporary.parents,
                         'daemon connection files must not descend from the 0775 log directory')
        self.assertEqual(temporary.stat().st_mode & 0o777, 0o700)
        for parent in temporary.parents:
            if parent == self.root:
                break
            self.assertEqual(parent.stat().st_mode & 0o022, 0, str(parent))

    def test_windows_scratch_bootstrap_never_requests_unix_modes(self):
        shutil.copy(ROOT / 'scripts/lib/prepush-lane.sh', self.root / 'scripts/lib/prepush-lane.sh')
        real_mkdir = shutil.which('mkdir')
        assert real_mkdir is not None
        stubs = {
            'uname': 'echo MINGW64_NT',
            'cygpath': 'for value; do :; done; printf "%s\\n" "$value"',
            'mkdir': 'for value; do case "$value" in -m|--mode*) echo "POSIX mode refused" >&2; exit 77;; esac; done\n'
                     f'exec {shlex.quote(real_mkdir)} "$@"',
            'chmod': 'echo "POSIX chmod refused" >&2; exit 77',
            'rustc': 'printf reached > "$FIXTURE/toolchain-reached"; exit 66',
            'powershell.exe': 'mkdir -p "$FIXTURE/target/scratch"; printf "%s\\n" "$FIXTURE/offline tools" > "$FIXTURE/target/scratch/prepush-windows.paths"',
        }
        for name, body in stubs.items():
            path = self.bin / name
            path.write_text('#!/bin/sh\n' + body + '\n')
            path.chmod(0o755)
        cargo = self.bin / 'cargo'
        cargo.write_text('''#!/usr/bin/env python3
import os,pathlib,sys
assert 'prepush_scratch' in sys.argv and '--offline' in sys.argv
root=pathlib.Path(os.environ['FIXTURE'])
assert os.environ['PATH'].split(os.pathsep)[0] == str(root/'offline tools')
(root/'native-helper-called').touch()
scratch=root/'native-private-temp'; scratch.mkdir()
print(scratch)
''')
        cargo.chmod(0o755)
        env = dict(os.environ, PATH=f'{self.bin}:{os.environ["PATH"]}', FIXTURE=str(self.root),
                   CARGO_TARGET_DIR=str(self.root / 'cargo-cache'))
        result = subprocess.run(['bash', 'scripts/prepush.sh', '--lane', 'windows'],
                                cwd=self.root, env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 66, result.stdout + result.stderr)
        self.assertTrue((self.root / 'native-helper-called').exists())
        self.assertTrue((self.root / 'toolchain-reached').exists())
        self.assertNotIn('POSIX', result.stderr)

    def test_windows_input_refusal_precedes_any_cargo_bootstrap(self):
        shutil.copy(ROOT / 'scripts/lib/prepush-lane.sh', self.root / 'scripts/lib/prepush-lane.sh')
        stubs = {
            'uname': 'echo MINGW64_NT',
            'cygpath': 'for value; do :; done; printf "%s\\n" "$value"',
            'powershell.exe': '''case "$*" in
  *verify-prepush-inputs.ps1*"-InputsDirectory $PWD/prepush-inputs "*"-ToolsDirectory "*"-PathFile "*) ;;
  *) echo 'wrong verifier invocation' >&2; exit 88;;
esac
echo 'prepush: NOT-RUN windows: offline input manifest.json is missing on the runner' >&2
exit 200''',
            'cargo': 'touch "$FIXTURE/cargo-reached"; exit 99',
        }
        for name, body in stubs.items():
            path = self.bin / name
            path.write_text('#!/bin/sh\n' + body + '\n')
            path.chmod(0o755)
        result = subprocess.run(['bash', 'scripts/prepush.sh', '--lane', 'windows'], cwd=self.root,
                                env=dict(os.environ, PATH=f'{self.bin}:{os.environ["PATH"]}',
                                         FIXTURE=str(self.root)), capture_output=True, text=True)
        self.assertEqual(result.returncode, 200, result.stdout + result.stderr)
        self.assertIn('offline input manifest.json', result.stderr)
        self.assertFalse((self.root / 'cargo-reached').exists())

    def test_windows_clean_check_allows_only_the_input_directory(self):
        import re
        source = (ROOT / 'scripts/lib/prepush-lane.sh').read_text()
        match = re.search(r'^clean\(\) \{.*?^\}', source, re.M | re.S)
        assert match is not None
        command = match.group(0) + '\nplatform=windows; git() { if [ "$1" = status ]; then printf "%s" "$STATUS"; fi; }; clean\n'
        for status, passed in (
            ('', True), ('?? prepush-inputs/', True), ('?? other/', False),
            ('?? prepush-inputs/\n M scripts/prepush.sh', False),
        ):
            with self.subTest(status=status):
                result = subprocess.run(['bash', '-c', command], env=dict(os.environ, STATUS=status),
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode == 0, passed)


class MotorTiming(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location('motor_timing', ROOT / 'scripts/lib/prepush-motor-timing.py')
        assert spec is not None and spec.loader is not None
        self.timing = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.timing)
        self.tmp = tempfile.TemporaryDirectory(prefix='prepush-timing-')
        self.addCleanup(self.tmp.cleanup)
        self.events = Path(self.tmp.name) / 'events.jsonl'

    def test_request_gap_is_not_the_runner_reported_queue(self):
        self.events.write_text('\n'.join(json.dumps(event) for event in (
            {'type': 'accepted'},
            {'type': 'started', 'started_at_ms': 1_501_000},
            {'type': 'terminal', 'wall_ms': 227_000, 'queue_wait_ms': 8},
        )))
        result = self.timing.summarize(self.events, 1000, 300, 1_728_000)
        self.assertEqual(result['request_to_start_ms'], 1_500_000)
        self.assertEqual(result['run_ms'], 227_000)
        self.assertEqual(result['reported_queue_ms'], 8)

    def test_refused_job_has_no_execution_time(self):
        self.events.write_text('{"type":"accepted"}\n')
        result = self.timing.summarize(self.events, 1000, 100, 500)
        self.assertIsNone(result['request_to_start_ms'])
        self.assertIsNone(result['run_ms'])

    def test_partial_record_does_not_hide_known_metadata_or_clock_skew(self):
        self.events.write_text('{"type":"started","started_at_ms":900}\n{"partial":')
        result = self.timing.summarize(self.events, 1000, 0, 500)
        self.assertEqual(result['request_to_start_ms'], -100)
        self.assertIsNone(result['run_ms'])

    def test_critical_path_reports_last_finish_longest_runner_and_cpu_floor(self):
        directory = self.events.parent
        for name, start, run, cpus in (('portable', 1000, 1_300_000, 8),
                                       ('second-wave', 1_000_000, 600_000, 8),
                                       ('refused', None, None, 8)):
            (directory / f'{name}.timing.json').write_text(json.dumps(
                {'started_at_ms': start, 'run_ms': run, 'vcpus': cpus}))
        result = self.timing.critical_path(directory, 1000, 1_601_000, 32)
        self.assertEqual(result['longest_runner']['lane'], 'portable')
        self.assertEqual(result['last_runner']['lane'], 'second-wave')
        self.assertEqual(result['last_runner']['finish_after_start_ms'], 1_599_000)
        self.assertEqual(result['end_to_end_ms'], 1_600_000)
        self.assertEqual(result['known_reservation_floor_ms'], 475_000)
        self.assertEqual(result['incomplete_lanes'], ['refused'])
        with patch('sys.stdout', new_callable=io.StringIO) as output:
            self.timing.print_critical_path(directory, 1000, 1_601_000, 32)
        self.assertIn('20-minute floor exceeded: portable alone took 1300.000s', output.getvalue())
        self.assertIn('timing coverage INCOMPLETE: refused', output.getvalue())
        self.assertTrue((directory / 'critical-path.json').exists())

    def test_no_runner_completion_does_not_claim_a_measured_critical_path(self):
        directory = self.events.parent
        (directory / 'refused.timing.json').write_text(json.dumps(
            {'started_at_ms': None, 'run_ms': None, 'vcpus': 8}))
        result = self.timing.critical_path(directory, 1000, 2000, 32)
        self.assertIsNone(result['longest_runner'])
        self.assertIsNone(result['last_runner'])
        with patch('sys.stdout', new_callable=io.StringIO) as output:
            self.timing.print_critical_path(directory, 1000, 2000, 32)
        self.assertIn('critical path UNKNOWN', output.getvalue())


class ArchiveShards(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='broca-ci-archive-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / 'scripts').mkdir()
        library = self.root / 'scripts/lib'
        library.mkdir()
        shutil.copy2(ROOT / 'scripts/lib/cargo-watchdog.py', library / 'cargo-watchdog.py')
        shutil.copy2(ROOT / 'scripts/lib/exit-guard.sh', library / 'exit-guard.sh')
        for name in ('ci-integration.sh', 'rust-test-gate.sh'):
            shutil.copy2(ROOT / 'scripts' / name, self.root / 'scripts' / name)
        bins = self.root / 'bin'
        bins.mkdir()
        for name, text in (('cargo', CARGO), ('cargo-nextest', '#!/bin/sh\nexit 0\n'),
                           ('sleep', '#!/bin/sh\n/bin/sleep 0.01\n')):
            path = bins / name
            path.write_text(text)
            path.chmod(0o755)
        self.events = self.root / 'events'
        self.env = {**os.environ, 'PATH': f'{bins}:{os.environ["PATH"]}',
                    'EVENTS': str(self.events), 'GITHUB_ACTIONS': 'true', 'NEXTEST_PROFILE': 'ci'}
        self.archive = self.root / 'tests.tar.zst'

    def run_mode(self, *args, **env):
        return subprocess.run(['bash', 'scripts/ci-integration.sh', *args], cwd=self.root,
                              env={**self.env, **env}, text=True, capture_output=True, timeout=10)

    def commands(self):
        return [json.loads(line) for line in self.events.read_text().splitlines()]

    def test_build_checks_independent_inventories_before_archive(self):
        result = self.run_mode('build', str(self.archive))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.archive.read_text(), 'fixture archive')
        commands = self.commands()
        self.assertEqual(commands[0][0], 'test')
        self.assertEqual(commands[1][:2], ['nextest', 'list'])
        self.assertEqual(commands[2][:2], ['nextest', 'archive'])
        self.assertIn('--locked', commands[2])
        self.assertIn('broca-module-serve/test-clock', commands[2])

    def test_inventory_mismatch_refuses_archive(self):
        result = self.run_mode('build', str(self.archive), NEXTEST_COUNT='2')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('differs from independent libtest', result.stderr)
        self.assertFalse(self.archive.exists())

    def test_archive_build_uses_exported_target_but_replay_does_not_mix_build_options(self):
        result = self.run_mode('build', str(self.archive), CARGO_TARGET_DIR='C:/t')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        archive = self.commands()[-1]
        self.assertEqual(archive[archive.index('--target-dir')+1], 'C:/t')
        self.events.unlink()
        extracted = self.root / 'private-temp/replay'
        result = self.run_mode('run', str(self.archive), '2/4', CARGO_TARGET_DIR='C:/t',
                               BROCA_PREPUSH_ARCHIVE_EXTRACT_TO=str(extracted))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for command in self.commands():
            self.assertNotIn('--target-dir', command)
            self.assertEqual(command[command.index('--extract-to')+1], str(extracted))

    def test_run_uses_archive_partition_and_original_selection_without_compiling(self):
        result = self.run_mode('run', str(self.archive), '3/4', RUNNER_OS='Linux')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        commands = self.commands()
        self.assertEqual(len(commands), 2)
        for args in commands:
            self.assertEqual(args[:2], ['nextest', 'run'])
            self.assertIn('--archive-file', args)
            # The script resolves its root (`pwd -P`); on macOS /var is a symlink to /private/var.
            self.assertEqual(Path(args[args.index('--extract-to') + 1]).resolve(), self.root.resolve())
            self.assertIn('--success-output', args)
        shard = commands[1]
        self.assertEqual(shard[shard.index('--partition') + 1], 'hash:3/4')
        self.assertEqual(shard[shard.index('-E') + 1], 'kind(test) and not binary(=live)')

    def test_hosted_windows_shard_keeps_the_full_integration_selection(self):
        result = self.run_mode('run', str(self.archive), '3/4', RUNNER_OS='Windows')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        clock, shard = self.commands()
        self.assertEqual(clock[clock.index('-E') + 1],
                         'kind(test) and package(=broca-module) and '
                         'test(=test_clock::test_clock_feature_is_enabled_for_retention_tests)')
        self.assertEqual(shard[shard.index('-E') + 1], 'kind(test) and not binary(=live)')
        self.assertEqual(shard[shard.index('--partition') + 1], 'hash:3/4')
        self.assertEqual(shard.count('-E'), 1)
        self.assertNotIn('--filterset', shard)

    def test_only_runs_of_the_conformance_kit_have_a_per_test_timeout_override(self):
        profiles = tomllib.loads((ROOT / '.config/nextest.toml').read_text())['profile']
        self.assertEqual(profiles['ci']['slow-timeout'], {'period': '60s', 'terminate-after': 5})
        overrides = [(profile, override) for profile, config in profiles.items()
                     for override in config.get('overrides', []) if 'slow-timeout' in override]
        self.assertEqual(overrides, [('ci', {
            'filter': 'package(=broca-module-serve) and binary(=llm_runner_conformance) and '
                      'test(=ck_broca_passes_the_llm_runner_conformance_suite)',
            'slow-timeout': {'period': '60s', 'terminate-after': 15},
        }), ('ci', {
            'filter': 'package(=broca-module-serve) and binary(=llm_runner_conformance) and '
                      'test(/::the_kits_/)',
            'slow-timeout': {'period': '60s', 'terminate-after': 10},
        })])

    def test_missing_clock_pass_refuses_shard(self):
        result = self.run_mode('run', str(self.archive), '1/4', NO_CLOCK_PASS='1')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('sentinel did not execute successfully', result.stderr)
        self.assertEqual(len(self.commands()), 1)

    def test_test_failure_is_not_masked_by_tee(self):
        result = self.run_mode('run', str(self.archive), '1/4', RUN_EXIT='19')
        self.assertEqual(result.returncode, 19)

    def test_unrun_warning_fails_shard_even_if_every_printed_test_passed(self):
        result = self.run_mode('run', str(self.archive), '2/4', UNRUN_SHARD='1')
        self.assertEqual(result.returncode, 100, result.stdout + result.stderr)
        self.assertIn('tests were not run', result.stdout + result.stderr)

    def test_shard_reports_failure_output_immediately_without_stopping_other_tests(self):
        result = self.run_mode('run', str(self.archive), '1/4')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        shard = self.commands()[1]
        self.assertEqual(shard[shard.index('--failure-output') + 1], 'immediate-final')
        config = (ROOT / '.config/nextest.toml').read_text()
        import tomllib
        self.assertFalse(tomllib.loads(config)['profile']['ci']['fail-fast'])


PRECHECK_CALLER_JOB = 'already_tested'
PRECHECK_REUSABLE = './.github/workflows/already-tested.yml'
SKIP_IF_FRAGMENT = "needs.already_tested.outputs.already_tested != 'true'"


def _needs_list(job):
    needs = job.get('needs')
    if needs is None:
        return []
    return list(needs) if isinstance(needs, list) else [needs]


def precheck_run_block(precheck_doc):
    steps = precheck_doc['jobs']['check']['steps']
    assert len(steps) == 1
    return steps[0]['run']


def precheck_python_source(precheck_doc):
    lines = precheck_run_block(precheck_doc).splitlines()
    assert lines[0].strip() == "python3 - <<'PY'" and lines[-1].strip() == 'PY', lines[:2]
    return '\n'.join(lines[1:-1]) + '\n'


def load_precheck_module(precheck_doc):
    namespace = {'__name__': 'precheck_inline'}
    exec(compile(precheck_python_source(precheck_doc), 'already-tested.yml', 'exec'), namespace)
    return namespace


def already_tested_problems(workflows, precheck):
    """Rule violations for master-push test reuse; empty list means every rule holds."""
    problems = []

    def need(condition, message):
        if not condition:
            problems.append(message)

    triggers = precheck.get('on') if isinstance(precheck, dict) else None
    need(isinstance(triggers, dict) and set(triggers) == {'workflow_call'},
         'precheck workflow must trigger only on workflow_call')
    need(isinstance(precheck, dict) and precheck.get('permissions') == {'actions': 'read'},
         'precheck workflow permissions must be only actions: read')
    call_spec = triggers.get('workflow_call') if isinstance(triggers, dict) else None
    outputs_spec = (call_spec or {}).get('outputs') if isinstance(call_spec, dict) else None
    need((outputs_spec or {}).get('already_tested', {}).get('value') == '${{ jobs.check.outputs.already_tested }}',
         'workflow_call output already_tested must expose jobs.check output')

    pre_jobs = precheck.get('jobs') if isinstance(precheck, dict) else None
    pre_job = (pre_jobs or {}).get('check') if isinstance(pre_jobs, dict) else None
    need(isinstance(pre_job, dict), 'precheck workflow has no jobs.check')
    if isinstance(pre_job, dict):
        need(pre_job.get('permissions') == {'actions': 'read'},
             'precheck job permissions must be only actions: read')
        need(pre_job.get('runs-on') == 'ubuntu-latest', 'precheck job must run on ubuntu-latest')
        timeout = pre_job.get('timeout-minutes')
        need(isinstance(timeout, str) and timeout.isdigit() and int(timeout) <= 3,
             'precheck job must have a small timeout-minutes (<= 3)')
        need('if' not in pre_job, 'precheck job must not have an if gate')
        job_outputs = pre_job.get('outputs') or {}
        need(job_outputs.get('already_tested') == '${{ steps.check.outputs.already_tested }}',
             'precheck job output must map steps.check.outputs.already_tested')
        steps = pre_job.get('steps')
        need(isinstance(steps, list) and len(steps) == 1,
             'precheck job must have exactly one inline step (no checkout)')
        if isinstance(steps, list):
            for step in steps:
                if not isinstance(step, dict):
                    problems.append('precheck step is not a mapping')
                    continue
                need('uses' not in step, f"precheck step must not run an action: {step.get('uses')}")
            if len(steps) == 1 and isinstance(steps[0], dict):
                step = steps[0]
                env = step.get('env') or {}
                need(step.get('id') == 'check', 'precheck step id must be check')
                expected_env = {
                    'GH_TOKEN': '${{ github.token }}',
                    'EVENT_NAME': '${{ github.event_name }}',
                    'REF': '${{ github.ref }}',
                    'COMMIT_SHA': '${{ github.sha }}',
                    'RUN_ID': '${{ github.run_id }}',
                    'REPOSITORY': '${{ github.repository }}',
                    'WORKFLOW_FILE': '${{ inputs.workflow_file }}',
                }
                for key, value in expected_env.items():
                    need(env.get(key) == value, f'precheck env {key} must be {value}')
                try:
                    module = load_precheck_module(precheck)
                except Exception as error:
                    problems.append(f'precheck inline script does not load: {error}')
                else:
                    need(module.get('PRECHECK_JOB') == 'already_tested / check',
                         "precheck PRECHECK_JOB must match 'already_tested / check'")
                    need(module.get('API_TIMEOUT_SECONDS', 999) <= 10,
                         'precheck API_TIMEOUT_SECONDS must stay <= 10')
                    need(module.get('BUDGET_SECONDS', 999) <= 30,
                         'precheck BUDGET_SECONDS must stay <= 30')

    for workflow_name in ('ci.yml', 'native-release-windows.yml', 'oldest-macos.yml'):
        doc = workflows.get(workflow_name) or {}
        jobs = doc.get('jobs') or {}
        start = jobs.get(PRECHECK_CALLER_JOB)
        need(isinstance(start, dict), f'{workflow_name}: missing {PRECHECK_CALLER_JOB} job')
        if isinstance(start, dict):
            need(start.get('uses') == PRECHECK_REUSABLE,
                 f'{workflow_name}: {PRECHECK_CALLER_JOB} must call {PRECHECK_REUSABLE}')
            need(start.get('permissions') == {'actions': 'read'},
                 f'{workflow_name}: {PRECHECK_CALLER_JOB} permissions must be only actions: read')
            need(start.get('with') == {'workflow_file': workflow_name},
                 f'{workflow_name}: {PRECHECK_CALLER_JOB} must pass its own workflow_file')
            need('secrets' not in start, f'{workflow_name}: {PRECHECK_CALLER_JOB} must not pass secrets')
            need('if' not in start, f'{workflow_name}: {PRECHECK_CALLER_JOB} must run without an if gate')
        for job_id, job in jobs.items():
            if job_id == PRECHECK_CALLER_JOB or not isinstance(job, dict):
                continue
            label = f'{workflow_name}:{job_id}'
            need(PRECHECK_CALLER_JOB in _needs_list(job),
                 f'{label}: must wait for {PRECHECK_CALLER_JOB}')
            cond = ' '.join(str(job.get('if') or '').split())
            if workflow_name == 'ci.yml' and job_id == 'test':
                need(cond == 'always()', f'{label}: summary job must run with if: always()')
                continue
            need(SKIP_IF_FRAGMENT in cond, f'{label}: if must require {SKIP_IF_FRAGMENT}')
            for token in ('github.ref', 'github.event_name', 'github.head_ref', 'github.base_ref'):
                need(token not in cond, f'{label}: job if must not gate on {token}')
            for dep in _needs_list(job):
                if dep == PRECHECK_CALLER_JOB or job_id == 'test':
                    continue
                need(f"needs.{dep}.result == 'success'" in cond,
                     f"{label}: if must still require needs.{dep}.result == 'success'")

    ci_jobs = (workflows.get('ci.yml') or {}).get('jobs') or {}
    summary = ci_jobs.get('test') or {}
    need(summary.get('if') == 'always()', 'ci.yml:test summary must run with if: always()')
    return problems


class WorkflowGraph(unittest.TestCase):
    @staticmethod
    def workflow(name):
        return yaml.load((ROOT / '.github/workflows' / name).read_text(), Loader=yaml.BaseLoader)

    def test_portable_lanes_start_without_waiting_for_tests(self):
        jobs = self.workflow('ci.yml')['jobs']
        for name in ('lint', 'scripts', 'integration-build', 'fixtures'):
            # They wait only for the few-second precheck, never for other lanes or fixtures.
            self.assertEqual(jobs[name].get('needs'), ['already_tested'], name)
        self.assertEqual(jobs['integration']['strategy']['matrix']['shard'], ['1', '2', '3', '4'])
        self.assertEqual(jobs['integration']['strategy']['matrix']['os'], ['ubuntu', 'windows'])

    def test_shards_prepare_immediately_and_wait_only_for_platform_artifacts(self):
        jobs = self.workflow('ci.yml')['jobs']
        self.assertEqual(jobs['integration'].get('needs'), ['already_tested'])
        steps = jobs['integration']['steps']
        wait = next(i for i, step in enumerate(steps) if 'wait-ci-artifacts.py' in step.get('run', ''))
        self.assertTrue(any(step.get('run') == 'npm ci' for step in steps[:wait]))
        self.assertIn('"fixtures-${{ runner.os }}" "integration-${{ matrix.os }}"', steps[wait]['run'])
        self.assertEqual(steps[wait]['env']['GH_TOKEN'], '${{ github.token }}')
        downloads = [(i, shlex.split(step['run'])[3:]) for i, step in enumerate(steps)
                     if 'scripts/download-ci-artifact.py' in step.get('run', '')]
        self.assertEqual([args for _, args in downloads], [
            ['fixtures-${{ runner.os }}', '$RUNNER_TEMP/fixtures'],
            ['integration-${{ matrix.os }}', '$RUNNER_TEMP/archive'],
        ])
        self.assertTrue(all(i > wait for i, _ in downloads))
        self.assertEqual(set(jobs['test']['needs']),
                         {'already_tested', 'lint', 'scripts', 'unit', 'production-features',
                          'store-contention-macos', 'integration-build', 'fixtures', 'integration',
                          'linux-deploy'})

    def test_artifact_downloads_use_the_public_api_with_read_permissions(self):
        consumers = set()
        for workflow_path in (ROOT / '.github/workflows').glob('*.y*ml'):
            workflow = self.workflow(workflow_path.name)
            for name, job in workflow['jobs'].items():
                for step in job.get('steps', []):
                    self.assertFalse(step.get('uses', '').startswith('actions/download-artifact@'), step)
                    if 'scripts/download-ci-artifact.py' in step.get('run', ''):
                        consumers.add((workflow_path.name, name))
                        self.assertEqual(step['env']['GH_TOKEN'], '${{ github.token }}', step)
                        permissions = job.get('permissions', workflow.get('permissions', {}))
                        self.assertEqual(permissions.get('actions'), 'read', name)
        self.assertEqual(consumers, {('ci.yml', name) for name in (
            'integration', 'linux-deploy', 'production-features', 'unit',
        )} | {('release.yml', 'verify-assets'), ('release.yml', 'publish'),
              ('release-build.yml', 'starts-on-macos-15'), ('oldest-macos.yml', 'tests'),
              ('oldest-macos.yml', 'intel-service-tests')})

    def test_release_downloads_each_platform_artifact_into_the_shared_asset_directory(self):
        jobs = self.workflow('release.yml')['jobs']
        build = self.workflow('release-build.yml')['jobs']['build']
        platforms = [row['platform'] for row in build['strategy']['matrix']['include']]
        steps = jobs['verify-assets']['steps']
        download, = [i for i, step in enumerate(steps)
                     if 'scripts/download-ci-artifact.py' in step.get('run', '')]
        verify = steps[download]['run']
        loop = re.search(r'^for platform in (.+); do$', verify, re.MULTILINE)
        if loop is None:
            self.fail(f'No release platform download loop in: {verify}')
        self.assertCountEqual(loop[1].split(), platforms)
        self.assertIn('python3 -B scripts/download-ci-artifact.py --run "$BUILD_RUN" "release-$platform" assets', verify)
        # The release job must verify the assembled ZIPs before handing an inventory to publish.
        check, = [i for i, step in enumerate(steps) if step.get('run') == 'bash scripts/release/github-assets.sh verify']
        inventory, = [i for i, step in enumerate(steps) if step.get('with', {}).get('name') == 'verified-inventory']
        self.assertLess(download, check)
        self.assertLess(check, inventory)
        self.assertEqual(steps[inventory]['with']['path'], 'verified-assets/inventory.txt')
        publish = next(step['run'] for step in jobs['publish']['steps']
                       if 'scripts/download-ci-artifact.py' in step.get('run', ''))
        self.assertEqual(shlex.split(publish)[3:], ['verified-inventory', 'verified-assets'])

    def test_master_and_nightly_runs_are_never_cancelled_by_each_other(self):
        """A master push cancelled the nightly run on master, or a later push cancelled an
        earlier master commit's run, and release tagging then found a cancelled CI run."""
        concurrency = self.workflow('ci.yml')['concurrency']
        self.assertIn('${{ github.event_name }}', concurrency['group'])
        self.assertIn('${{ github.ref }}', concurrency['group'])
        # A shared master group keeps one pending run and drops the older one, so master and
        # nightly runs are grouped by commit. (`cond && '' || x` always yields x in GitHub's
        # expressions, so the commit suffix must be the truthy arm.)
        self.assertIn("${{ (github.event_name != 'pull_request' && "
                      "!startsWith(github.ref, 'refs/heads/train/')) && "
                      "format('-{0}', github.sha) || '' }}", concurrency['group'])
        self.assertEqual(
            concurrency['cancel-in-progress'],
            "${{ github.event_name == 'pull_request' || startsWith(github.ref, 'refs/heads/train/') }}",
        )

    def test_shard_budget_covers_production_download_and_replay(self):
        """The artifact wait ends when GitHub lists the archive, not when it finishes downloading."""
        jobs = self.workflow('ci.yml')['jobs']
        producers = {
            'integration-build': int(jobs['integration-build']['timeout-minutes']),
            'fixtures': int(self.workflow('fixtures.yml')['jobs']['fixtures']['timeout-minutes']),
        }
        steps = [step.get('uses', '') + step.get('run', '') for step in jobs['integration-build']['steps']]
        position = lambda part: next(index for index, step in enumerate(steps) if part in step)
        self.assertLess(position('actions/upload-artifact@'), position('test-portable-test-selection.py'),
                        'the shards wait for the archive, not for what is checked after it')
        wait_step = next(step for step in jobs['integration']['steps']
                         if 'wait-ci-artifacts.py' in step.get('run', ''))
        words = shlex.split(wait_step['run'])
        self.assertIn('--timeout', words, 'the artifact wait must state its own budget')
        wait_seconds = float(words[words.index('--timeout') + 1])
        self.assertGreaterEqual(wait_seconds, 60 * max(producers.values()), producers)
        # A verified 4.28 GB Linux archive took 29m27s to download. Keep the
        # replay allowance separate even when the producer uses its full budget.
        download_minutes = 30
        setup_and_replay_minutes = 15
        self.assertGreaterEqual(int(jobs['integration']['timeout-minutes']) * 60,
                                wait_seconds + 60 * (download_minutes + setup_and_replay_minutes))

    def test_production_clock_code_is_linted_and_tested_and_msrv_checked(self):
        """Every other lane enables test-clock, so the release clock path had no lint or test."""
        job = self.workflow('ci.yml')['jobs']['production-features']
        runs = [step.get('run', '') for step in job['steps']]
        crates = '-p broca-core -p broca-module -p broca-module-serve'
        clippy = next(run for run in runs if run.startswith('cargo clippy'))
        tests = next(run for run in runs if run.startswith('cargo test'))
        for command in (clippy, tests):
            self.assertIn(crates, command)
            self.assertNotIn('test-clock', command)
            self.assertNotIn('cargo_feature_args', command)
            self.assertNotIn('-F', command.split())
        self.assertIn('--lib --bins', tests)
        # Real-daemon tests in these crates must fail, not skip, when their binaries are missing.
        for name in ('SUBC', 'AIMOCK', 'VAULT'):
            self.assertEqual(job['env'][f'BROCA_REQUIRE_{name}'], '1')
        rust_version = tomllib.loads((ROOT / 'Cargo.toml').read_text())['workspace']['package']['rust-version']
        chosen = [step['with']['toolchain'] for step in job['steps']
                  if step.get('uses', '').startswith('dtolnay/rust-toolchain@')]
        self.assertEqual(chosen, ['${{ env.RUST_VERSION }}', rust_version])
        self.assertIn(f'cargo +{rust_version} check --locked --workspace --all-targets', runs)

    def test_every_workflow_names_the_same_rust_version(self):
        """With "stable", the lints of a new Rust fail a commit that passed the day before."""
        versions = set()
        for path in sorted((ROOT / '.github/workflows').glob('*.yml')):
            workflow = self.workflow(path.name)
            for job in workflow['jobs'].values():
                for step in job.get('steps', []):
                    if not step.get('uses', '').startswith('dtolnay/rust-toolchain@'):
                        continue
                    toolchain = str(step.get('with', {}).get('toolchain', ''))
                    self.assertRegex(toolchain, r'^(\$\{\{ env\.RUST_VERSION \}\}(-.*)?|1\.\d+)$', path.name)
                    versions.add(workflow['env']['RUST_VERSION'])
        self.assertEqual(len(versions), 1, versions)
        self.assertRegex(versions.pop(), r'^1\.\d+\.\d+$')

    def test_only_windows_test_builds_let_sqlite_skip_waiting_for_the_disk(self):
        """A program for people built that way could lose data in a power cut."""
        found = {}
        for path in sorted((ROOT / '.github/workflows').glob('*.yml')):
            self.assertNotIn('SQLITE_NO_SYNC', json.dumps(self.workflow(path.name).get('env', {})))
            for name, job in self.workflow(path.name)['jobs'].items():
                if 'SQLITE_NO_SYNC' in json.dumps(job):
                    found[path.name, name] = job.get('env', {}).get('LIBSQLITE3_FLAGS')
        flag = "${{ matrix.os == 'windows' && '-DSQLITE_NO_SYNC' || '' }}"
        self.assertEqual(found, {('ci.yml', 'integration-build'): flag, ('ci.yml', 'unit'): flag})
        for script in (ROOT / 'scripts').rglob('*.sh'):
            self.assertNotIn('SQLITE_NO_SYNC', script.read_text(), script.name)

    def test_store_contention_runs_on_all_three_native_platforms(self):
        jobs = self.workflow('ci.yml')['jobs']
        macos = jobs['store-contention-macos']
        self.assertEqual(macos['runs-on'], 'macos-latest')
        self.assertTrue(any(step.get('run') == 'cargo test --locked -p broca-store-contention-tests --lib'
                            for step in macos['steps']))
        self.assertEqual({row['os'] for row in jobs['unit']['strategy']['matrix']['include']},
                         {'ubuntu', 'windows'})
        self.assertTrue(any('cargo test --locked --workspace --lib' in step.get('run', '')
                            for step in jobs['unit']['steps']))

    def test_oldest_macos_runs_both_suites_on_each_native_runner(self):
        jobs = self.workflow('oldest-macos.yml')['jobs']
        job, intel = jobs['tests'], jobs['intel-service-tests']
        self.assertEqual(job['strategy']['fail-fast'], 'false')
        rows = [*job['strategy']['matrix']['include'], *intel['strategy']['matrix']['include']]
        self.assertCountEqual(rows, [
            {'part': part, 'arch': arch, 'runner': runner, 'os_name': os_name}
            for part in ('libraries', 'real service')
            for arch, runner, os_name in (('arm64', 'macos-15', 'macOS 15'),
                                          ('x86_64', 'macos-15-intel', 'macOS 15 Intel'))])
        for same in ('name', 'runs-on', 'defaults', 'steps'):
            self.assertEqual(job[same], intel[same])
        self.assertEqual(job['name'], '${{ matrix.os_name }} (${{ matrix.part }})')
        self.assertEqual(job['runs-on'], '${{ matrix.runner }}')
        steps = {step['name']: step for step in job['steps'] if 'name' in step}
        libraries = steps['Library and program tests']
        self.assertEqual(libraries['if'], "matrix.part == 'libraries'")
        self.assertIn('cargo nextest run --locked --workspace --lib --bins', libraries['run'])
        service = steps['Integration tests against the real service']
        self.assertEqual(service['if'], "matrix.part == 'real service'")
        self.assertIn('scripts/mac-service-tests.sh run', service['run'])
        broker = steps['Install the pinned bus server for the tests']
        self.assertEqual(broker['if'], service['if'])
        self.assertEqual(broker['run'], 'python3 scripts/install-ci-nats.py')
        self.assertLess(job['steps'].index(broker), job['steps'].index(service))
        cache, = [step for step in job['steps'] if step.get('uses', '').startswith('Swatinem/rust-cache@')]
        self.assertEqual(cache['with']['shared-key'],
                         "oldest-macos-${{ matrix.arch }}-${{ matrix.part == 'libraries' && 'libraries' || 'service' }}")

    def test_the_intel_machine_runs_what_another_job_compiled_for_it(self):
        jobs = self.workflow('oldest-macos.yml')['jobs']
        build, tests = jobs['intel-programs'], jobs['intel-service-tests']
        self.assertIn('intel-programs', tests['needs'])
        self.assertEqual(tests['if'], "${{ !cancelled() && needs.already_tested.outputs.already_tested != 'true' && needs.intel-programs.result == 'success' }}")
        self.assertEqual(build['runs-on'], 'macos-15')
        toolchain, = [step for step in build['steps'] if step.get('uses', '').startswith('dtolnay/rust-toolchain@')]
        self.assertEqual(toolchain['with']['targets'], 'x86_64-apple-darwin')
        runs = [step.get('run', '') for step in build['steps']]
        self.assertIn('bash broca/scripts/build-mac-fixtures.sh "$RUNNER_TEMP/intel/bin" x86_64-apple-darwin', runs)
        self.assertIn('bash scripts/mac-service-tests.sh archive "$RUNNER_TEMP/intel/tests" x86_64-apple-darwin', runs)
        upload = build['steps'][-1]
        self.assertEqual(upload['with']['name'], 'oldest-macos-intel-programs')

        steps = {step['name']: step for step in tests['steps'] if 'name' in step}
        native = steps['Build the service, the vault and the stand-in tools']
        self.assertEqual(native['if'], "matrix.part == 'real service' && matrix.arch == 'arm64'")
        self.assertEqual(native['working-directory'], '.')
        self.assertEqual(native['run'], 'bash broca/scripts/build-mac-fixtures.sh "$GITHUB_WORKSPACE/bin"')
        taken = steps['Take the programs that were built for Intel']
        self.assertEqual(taken['if'], "matrix.part == 'real service' && matrix.arch == 'x86_64'")
        self.assertIn('scripts/download-ci-artifact.py ' + upload['with']['name'], taken['run'])
        service = steps['Integration tests against the real service']
        self.assertLess(tests['steps'].index(taken), tests['steps'].index(service))
        for machine, expected in (('x86_64', 'replay {}/intel/tests'), ('arm64', 'run')):
            with self.subTest(machine=machine), tempfile.TemporaryDirectory(prefix='mac tests ') as tmp:
                stub = f'uname() {{ echo {machine}; }}\nbash() {{ echo "$*"; }}\n'
                result = subprocess.run(['bash', '-ec', stub + service['run']], text=True, capture_output=True,
                                        env={**os.environ, 'RUNNER_TEMP': tmp})
                self.assertEqual(result.stdout.strip(), 'scripts/mac-service-tests.sh ' + expected.format(tmp))

    def test_mac_service_tests_run_the_same_phases_wherever_they_are_compiled(self):
        with tempfile.TemporaryDirectory(prefix='mac phases ') as tmp:
            root = Path(tmp).resolve()
            (root / 'scripts').mkdir()
            shutil.copy(ROOT / 'scripts/mac-service-tests.sh', root / 'scripts')
            # Stands in for scripts/rust-test-gate.sh: the same names, but it only notes what would run.
            (root / 'scripts/rust-test-gate.sh').write_text(
                f"cd '{root}'\nrepo_root='{root}'\ncargo_feature_args=(-F some/feature)\n"
                "nextest_filter='kind(test) and not binary(=live)'\n"
                "run_phase() { printf '%s\\t' \"$@\" >> calls; echo >> calls; }\n")

            def calls(*args):
                (root / 'calls').unlink(missing_ok=True)
                result = subprocess.run(['bash', str(root / 'scripts/mac-service-tests.sh'), *args],
                                        text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                return [line.rstrip('\t').split('\t') for line in (root / 'calls').read_text().splitlines()]

            def after(call, option):
                return call[call.index(option) + 1]

            native, built, replayed = calls('run'), calls('archive', str(root / 'out'), 'x86_64-apple-darwin'), \
                calls('replay', str(root / 'out'))
            self.assertEqual([call[0] for call in native],
                             ['integration tests', 'the service test inside ck-broca', 'tests with pictures'])
            self.assertEqual([call[0] for call in native], [call[0] for call in built])
            self.assertEqual([call[0] for call in native], [call[0] for call in replayed])
            for here, there, again in zip(native, built, replayed):
                self.assertEqual(here[1:5], ['cargo', 'nextest', 'run', '--locked'])
                self.assertEqual(there[1:5], ['cargo', 'nextest', 'archive', '--locked'])
                # The same programs with the same features, and then the same tests of them.
                self.assertEqual(here[5:here.index('-P')], there[5:there.index('--target')])
                self.assertEqual(after(there, '--target'), 'x86_64-apple-darwin')
                self.assertEqual(after(there, '--archive-file'), after(again, '--archive-file'))
                self.assertEqual(after(here, '-E'), after(again, '-E'))
                for call in (here, again):
                    self.assertEqual(after(call, '-P'), 'ci')
                    self.assertIn('--no-fail-fast', call)
            self.assertEqual(len({after(call, '--archive-file') for call in built}), 3)
            self.assertIn('--test\t*', '\t'.join(native[0]))
            self.assertIn('session_close_releases_hook_and_compaction_routes', after(native[1], '-E'))
            self.assertIn('ck_broca_passes_the_llm_runner_conformance_suite', after(native[2], '-E'))
            self.assertIn('broca-module-serve/test-attachments', native[2])

    def test_mac_fixtures_share_a_fresh_build_directory_outside_the_runner_cache(self):
        # Exercise the actual copy commands with the outputs of each build, not a
        # directory already populated with programs from some earlier job.
        stub = '''cargo() {
    test "$1 $2 $3" = 'build --locked --manifest-path'
    printf '%s\\n' "$CARGO_TARGET_DIR" >> targets
    manifest=$4 rest=${*:5} out="$CARGO_TARGET_DIR/debug"
    if [ -n "$FIXTURE_TARGET" ]; then
        test "${rest%"--target $FIXTURE_TARGET"}" != "$rest"
        rest=${rest%"--target $FIXTURE_TARGET"} out="$CARGO_TARGET_DIR/$FIXTURE_TARGET/debug"
    fi
    case "$manifest" in
        subconscious/Cargo.toml)
            test "${rest% }" = '-p subc-core --features test-support --bins'
            set -- ck-subc fake-aft-stub ck ;;
        claustrum/Cargo.toml)
            test "${rest% }" = '-p credentials-module --bins'
            set -- ck-claustrum ck-auth ;;
        broca/crates/broca-module-serve/tests/support/fake-surface/Cargo.toml) set -- fake-surface ;;
        *) exit 2 ;;
    esac
    mkdir -p "$out"
    for program; do echo "$program" > "$out/$program"; done
}
export -f cargo
'''
        script = ROOT / 'scripts/build-mac-fixtures.sh'
        for target in ('', 'x86_64-apple-darwin'):
            with self.subTest(target=target), tempfile.TemporaryDirectory(prefix='mac fixtures ') as tmp:
                root = Path(tmp).resolve()
                scratch = root / 'job temp'
                scratch.mkdir()
                command = shlex.join(['bash', str(script), 'bin', *([target] if target else [])])
                result = subprocess.run(['bash', '-ec', stub + command], cwd=root, text=True, capture_output=True,
                                        env={**os.environ, 'RUNNER_TEMP': scratch.name,
                                             'CARGO_TARGET_DIR': 'runner', 'FIXTURE_TARGET': target})
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                targets = (root / 'targets').read_text().splitlines()
                self.assertEqual(len(targets), 3)
                self.assertEqual(len(set(targets)), 1)
                self.assertEqual((root / targets[0]).parent, scratch)
                self.assertFalse((root / targets[0]).exists())
                for name in ('ck-subc', 'fake-aft-stub', 'ck', 'ck-claustrum', 'ck-auth', 'fake-surface'):
                    self.assertEqual((root / 'bin' / name).read_text().strip(), name)

    def test_oldest_macos_refuses_a_mismatched_runner_architecture(self):
        steps = self.workflow('oldest-macos.yml')['jobs']['tests']['steps']
        guard, = [step for step in steps if step.get('name') == 'Require the native runner architecture']
        toolchain, = [step for step in steps if step.get('uses', '').startswith('dtolnay/rust-toolchain@')]
        self.assertLess(steps.index(guard), steps.index(toolchain))
        self.assertNotIn('if', guard)
        self.assertNotIn('continue-on-error', guard)
        self.assertEqual(guard['env']['EXPECTED_ARCH'], '${{ matrix.arch }}')
        stub = 'uname() { [ "$#" -eq 1 ] && [ "$1" = -m ] && printf "%s\\n" "$FIXTURE_ARCH"; }\n'
        for expected in ('arm64', 'x86_64'):
            for actual in ('arm64', 'x86_64'):
                with self.subTest(expected=expected, actual=actual):
                    result = subprocess.run(['bash', '-ec', stub + guard['run']],
                                            env={**os.environ, 'EXPECTED_ARCH': expected, 'FIXTURE_ARCH': actual},
                                            text=True, capture_output=True, timeout=5)
                    self.assertEqual(result.returncode, 0 if expected == actual else 1, result.stderr)
                    if expected != actual:
                        self.assertIn(f'Expected runner architecture {expected}, got {actual}', result.stderr)

    def test_scripts_prefetch_locked_dependencies_before_offline_suites(self):
        steps = self.workflow('ci.yml')['jobs']['scripts']['steps']
        fetch = next(i for i, step in enumerate(steps) if step.get('run') == 'cargo fetch --locked')
        suites = next(i for i, step in enumerate(steps) if step.get('run') == 'scripts/script-suites.sh')
        self.assertLess(fetch, suites)
        self.assertTrue(any(step.get('uses', '').startswith('dtolnay/rust-toolchain@') for step in steps[:fetch]))

    def test_real_bus_jobs_install_and_require_the_pinned_broker(self):
        for workflow, name in (('ci.yml', 'integration'),):
            job = self.workflow(workflow)['jobs'][name]
            self.assertEqual(job['env']['CK_BUS_TESTKIT_REQUIRE'], '1', workflow)
            install = next(i for i, step in enumerate(job['steps'])
                           if step.get('run', '').startswith('python3 scripts/install-ci-nats.py'))
            self.assertNotIn('if', job['steps'][install], workflow)
            self.assertIn('--cache-dir "$RUNNER_TEMP/nats-cache"', job['steps'][install]['run'])
            # The cache restores before the install, and its key names the pinned version, so a
            # version bump can never reuse an older archive.
            cache = next(i for i, step in enumerate(job['steps'])
                         if step.get('uses', '').startswith('actions/cache@')
                         and step['with']['path'] == '${{ runner.temp }}/nats-cache')
            self.assertLess(cache, install, workflow)
            version = re.search(r"VERSION = '([^']+)'",
                                (ROOT / 'scripts/install-ci-nats.py').read_text()).group(1)
            self.assertIn(f'v{version}', job['steps'][cache]['with']['key'])
            replay = next(i for i, step in enumerate(job['steps'])
                          if 'ci-integration.sh run' in step.get('run', ''))
            self.assertLess(install, replay, workflow)
        gate = (ROOT / 'scripts/gate.sh').read_text()
        self.assertIn('export CK_BUS_TESTKIT_REQUIRE=1', gate)
        self.assertIn('/opt/homebrew/bin:$PATH', gate)

    def test_fixtures_are_pinned_and_shared(self):
        fixtures = self.workflow('fixtures.yml')['jobs']['fixtures']
        pins = (ROOT / 'scripts/ci-fixture-revisions.conf').read_text()
        for key in ('SUBC_REV', 'CLAUSTRUM_REV'):
            self.assertRegex(pins, key + r'=[a-f0-9]{40}\b')
        load = next(s for s in fixtures['steps'] if s.get('name') == 'Load shared fixture pins')
        self.assertIn('source broca/scripts/ci-fixture-revisions.conf', load['run'])
        build = next(s for s in fixtures['steps'] if s.get('name') == 'Build fixtures once')
        self.assertIn('"subconscious/target/debug/ck$suffix"', build['run'])
        verify = next(s for s in fixtures['steps'] if s.get('name') == 'Verify and package fixtures')
        self.assertIn('names="ck-subc fake-aft-stub ck ck-claustrum ck-auth fake-surface"', verify['run'])
        nightly = next(s for s in fixtures['steps'] if s.get('name') == 'Resolve nightly sibling revisions')
        self.assertEqual(nightly['if'], "github.event_name == 'schedule'")
        self.assertEqual(nightly['run'].count('git ls-remote'), 2)

    def test_private_content_standin_is_prebuilt_and_forwarded(self):
        fixtures = self.workflow('fixtures.yml')['jobs']['fixtures']
        build = next(s for s in fixtures['steps'] if s.get('name') == 'Build fixtures once')['run']
        self.assertIn('cargo build --locked --manifest-path broca/crates/broca-module-serve/tests/support/fake-surface/Cargo.toml --target-dir fake-surface-target', build)
        self.assertIn('cp "fake-surface-target/debug/fake-surface$suffix" fixtures/bin/', build)
        self.assertNotIn('"$RUNNER_OS" != Windows', build)
        cache = next(s for s in fixtures['steps'] if s.get('id') == 'binaries')['with']['key']
        self.assertIn('fixtures-v4-', cache)
        self.assertIn("hashFiles('broca/crates/broca-module-serve/tests/support/fake-surface/**')", cache)

        def fixture_environments(node):
            if isinstance(node, dict):
                if 'FAKE_AFT_STUB_BIN' in node:
                    yield node
                for value in node.values():
                    yield from fixture_environments(value)
            elif isinstance(node, list):
                for value in node:
                    yield from fixture_environments(value)

        environments = list(fixture_environments(self.workflow('ci.yml')))
        self.assertEqual(len(environments), 3)
        for env in environments:
            self.assertEqual(env['FAKE_SURFACE_BIN'],
                             env['FAKE_AFT_STUB_BIN'].replace('fake-aft-stub', 'fake-surface'))

    def test_public_release_gate_requires_push_ci_and_native_mac_and_windows_suites(self):
        release = (ROOT / 'scripts/release-ci-gate.sh').read_text()
        calls = [shlex.split(line) for line in release.replace('\\\n', '').splitlines()
                 if 'bash scripts/ci-status.sh ' in line]
        self.assertEqual(len(calls), 1)
        call, = calls
        self.assertEqual(call[:6], ['GH_REPO=cortexkit/broca', 'bash', 'scripts/ci-status.sh',
                                    '$sha', '--event', 'push'])
        self.assertEqual(call[call.index('--only') + 1:call.index('||')], ['CI', '$windows', '$mac'])

    def test_required_status_refuses_failed_skipped_cancelled_or_empty_lanes(self):
        job = self.workflow('ci.yml')['jobs']['test']
        self.assertEqual(job['if'], 'always()')
        script = job['steps'][0]['run']
        for result in ('success', 'failure', 'skipped', 'cancelled', 'empty'):
            lanes = {} if result == 'empty' else {'integration': {'result': result}}
            run = subprocess.run(['bash', '-c', script], env={**os.environ, 'NEEDS_JSON': json.dumps(lanes)},
                                 text=True, capture_output=True, timeout=5)
            self.assertEqual(run.returncode == 0, result == 'success', run.stdout + run.stderr)

    def test_ci_uploads_survivor_dumps_even_after_failure(self):
        for job in ('unit', 'integration'):
            with self.subTest(job=job):
                steps = self.workflow('ci.yml')['jobs'][job]['steps']
                uploads = [step for step in steps if step.get('uses', '').startswith('actions/upload-artifact@')]
                dump = next((step for step in uploads
                             if 'broca/target/rig-survivors/*.txt' in step.get('with', {}).get('path', '').splitlines()), None)
                self.assertIsNotNone(dump, f'{job} must upload survivor dumps')
                self.assertEqual(dump['if'], 'always()')

class AlreadyTestedWiring(unittest.TestCase):
    NAMES = ('ci.yml', 'native-release-windows.yml', 'oldest-macos.yml')
    CI_LANES = ['lint', 'scripts', 'unit', 'production-features', 'store-contention-macos',
                'integration-build', 'fixtures', 'integration', 'linux-deploy']

    def setUp(self):
        self.workflows = {name: yaml.load((ROOT / '.github/workflows' / name).read_text(),
                                         Loader=yaml.BaseLoader) for name in self.NAMES}
        self.precheck = yaml.load((ROOT / '.github/workflows/already-tested.yml').read_text(),
                                  Loader=yaml.BaseLoader)

    def problems(self, workflows=None, precheck=None):
        return already_tested_problems(self.workflows if workflows is None else workflows,
                                       self.precheck if precheck is None else precheck)

    def test_real_workflows_satisfy_every_rule(self):
        self.assertEqual(self.problems(), [])

    def test_only_ci_has_a_summary_job(self):
        self.assertIn('test', self.workflows['ci.yml']['jobs'])
        self.assertEqual(set(self.workflows['native-release-windows.yml']['jobs']),
                         {'already_tested', 'native'})
        self.assertEqual(set(self.workflows['oldest-macos.yml']['jobs']),
                         {'already_tested', 'intel-programs', 'tests', 'intel-service-tests'})

    def test_a_starting_job_that_does_not_wait_for_the_question_is_caught(self):
        for workflow_name in self.NAMES:
            for job_id in self.workflows[workflow_name]['jobs']:
                if job_id == PRECHECK_CALLER_JOB or (workflow_name == 'ci.yml' and job_id == 'test'):
                    continue
                for break_kind in ('drop-needs', 'drop-if', 'drop-skip-term'):
                    with self.subTest(workflow=workflow_name, job=job_id, break_kind=break_kind):
                        mutated = copy.deepcopy(self.workflows)
                        job = mutated[workflow_name]['jobs'][job_id]
                        if break_kind == 'drop-needs':
                            job.pop('needs', None)
                        elif break_kind == 'drop-if':
                            job.pop('if', None)
                        else:
                            job['if'] = 'always()'
                        self.assertNotEqual(
                            already_tested_problems(mutated, self.precheck), [],
                            f'{break_kind} on {workflow_name}:{job_id} was not caught',
                        )
        for break_kind, field, value in (
            ('summary-drops-precheck-need', 'needs', ['lint']),
            ('summary-drops-if', 'if', None),
            ('summary-skips-on-success-only', 'if', 'success'),
        ):
            with self.subTest(break_kind=break_kind):
                mutated = copy.deepcopy(self.workflows)
                job = mutated['ci.yml']['jobs']['test']
                if value is None:
                    job.pop(field, None)
                else:
                    job[field] = value
                self.assertTrue(self.problems(workflows=mutated))

    def test_non_master_push_or_ungated_dependency_conditions_are_caught(self):
        for bad_if in (
            "${{ github.ref == 'refs/heads/master' && needs.already_tested.outputs.already_tested != 'true' }}",
            "${{ github.event_name == 'push' && needs.already_tested.outputs.already_tested != 'true' }}",
            "${{ !cancelled() && needs.already_tested.outputs.already_tested != 'true' || github.ref == 'refs/heads/master' }}",
        ):
            with self.subTest(bad_if=bad_if):
                mutated = copy.deepcopy(self.workflows)
                mutated['ci.yml']['jobs']['lint']['if'] = bad_if
                self.assertTrue(self.problems(mutated))
        # Removing fixtures' result check would let unit run when fixtures fail.
        mutated = copy.deepcopy(self.workflows)
        mutated['ci.yml']['jobs']['unit']['if'] = (
            "${{ !cancelled() && needs.already_tested.outputs.already_tested != 'true' }}"
        )
        self.assertTrue(self.problems(mutated))

    def test_precheck_permissions_checkout_and_triggers_are_checked(self):
        pre = copy.deepcopy(self.precheck)
        pre['permissions']['contents'] = 'read'
        self.assertTrue(self.problems(precheck=pre))

        pre = copy.deepcopy(self.precheck)
        pre['jobs']['check']['permissions']['contents'] = 'read'
        self.assertTrue(self.problems(precheck=pre))

        pre = copy.deepcopy(self.precheck)
        pre['jobs']['check']['steps'].insert(0, {
            'uses': 'actions/checkout@fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09'})
        self.assertTrue(self.problems(precheck=pre))

        pre = copy.deepcopy(self.precheck)
        pre['jobs']['check']['steps'][0]['uses'] = 'actions/checkout@fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09'
        self.assertTrue(self.problems(precheck=pre))

        pre = copy.deepcopy(self.precheck)
        pre['on']['push'] = None
        self.assertTrue(self.problems(precheck=pre))

        mutated = copy.deepcopy(self.workflows)
        mutated['oldest-macos.yml']['jobs']['already_tested']['with']['workflow_file'] = 'ci.yml'
        self.assertTrue(self.problems(workflows=mutated))

        mutated = copy.deepcopy(self.workflows)
        mutated['ci.yml']['jobs']['already_tested']['permissions'] = {'actions': 'write'}
        self.assertTrue(self.problems(workflows=mutated))

    def test_question_is_not_asked_outside_master_pushes(self):
        module = load_precheck_module(self.precheck)
        base = {
            'GH_TOKEN': 'token', 'EVENT_NAME': 'push', 'REF': 'refs/heads/master',
            'COMMIT_SHA': 'a' * 40, 'RUN_ID': '999', 'REPOSITORY': 'cortexkit/broca',
            'WORKFLOW_FILE': 'ci.yml',
        }
        outside = [
            {'EVENT_NAME': 'pull_request', 'REF': 'refs/pull/1/merge'},
            {'EVENT_NAME': 'pull_request', 'REF': 'refs/heads/master'},
            {'REF': 'refs/heads/train/release-1'},
            {'REF': 'refs/heads/main'},
            {'REF': 'refs/heads/master-2'},
            {'REF': 'refs/tags/v1.2.3'},
            {'EVENT_NAME': 'schedule'},
            {'EVENT_NAME': 'workflow_dispatch'},
            {'EVENT_NAME': 'workflow_call'},
        ]
        for override in outside:
            with self.subTest(override=override):
                env = dict(base, **override)
                calls = []
                skip, reason = module['decide'](env, api=lambda path: calls.append(path))
                self.assertFalse(skip, reason)
                self.assertEqual(calls, [], f'API was queried outside a master push: {calls}')

    def test_doubtful_api_answers_make_main_output_false_and_exit_cleanly(self):
        from unittest.mock import patch
        module = load_precheck_module(self.precheck)
        env = {
            'GH_TOKEN': 'token', 'EVENT_NAME': 'push', 'REF': 'refs/heads/master',
            'COMMIT_SHA': 'a' * 40, 'RUN_ID': '999', 'REPOSITORY': 'cortexkit/broca',
            'WORKFLOW_FILE': 'ci.yml',
        }
        doubtful_results = [
            subprocess.CompletedProcess(['gh'], 1, '', 'gh: HTTP 403 rate limit'),
            subprocess.CompletedProcess(['gh'], 1, '', 'gh: HTTP 500 Server Error'),
            subprocess.CompletedProcess(['gh'], 0, 'not json', ''),
            subprocess.CompletedProcess(['gh'], 0, '[]', ''),
            subprocess.CompletedProcess(['gh'], 0, '{"workflow_runs": null}', ''),
            subprocess.CompletedProcess(
                ['gh'], 0, json.dumps({'total_count': 5, 'workflow_runs': []}), ''),
        ]
        for completed in doubtful_results:
            with self.subTest(stdout=completed.stdout, rc=completed.returncode):
                with tempfile.TemporaryDirectory() as tmp:
                    out_file = Path(tmp) / 'github-output'
                    out_file.write_text('')
                    with patch.dict(os.environ, dict(env, GITHUB_OUTPUT=str(out_file)), clear=True), \
                            patch.object(subprocess, 'run', return_value=completed):
                        module['main']()
                    self.assertEqual(out_file.read_text(), 'already_tested=false\n')
        for raised in (subprocess.TimeoutExpired(['gh'], 8), OSError('gh missing')):
            with self.subTest(raised=type(raised).__name__):
                with tempfile.TemporaryDirectory() as tmp:
                    out_file = Path(tmp) / 'github-output'
                    with patch.dict(os.environ, dict(env, GITHUB_OUTPUT=str(out_file)), clear=True), \
                            patch.object(subprocess, 'run', side_effect=raised):
                        module['main']()
                    self.assertEqual(out_file.read_text(), 'already_tested=false\n')

    def run_summary(self, lanes):
        job = self.workflows['ci.yml']['jobs']['test']
        script = job['steps'][0]['run']
        return subprocess.run(
            ['bash', '-c', script], env={**os.environ, 'NEEDS_JSON': json.dumps(lanes)},
            text=True, capture_output=True, timeout=5,
        )

    def summary_lanes(self, lane_result='success', skip_one=False):
        lanes = {name: {'result': lane_result} for name in self.CI_LANES}
        if skip_one:
            lanes['integration'] = {'result': 'skipped'}
        return lanes

    def test_summary_green_only_for_proven_skip_or_full_success(self):
        proven = {'result': 'success', 'outputs': {'already_tested': 'true'}}
        unproven = {'result': 'success', 'outputs': {'already_tested': 'false'}}
        failed_precheck = {'result': 'failure', 'outputs': {}}

        # Skipped lanes pass only when already_tested proved a prior real pass.
        proven_skip = self.summary_lanes('skipped')
        proven_skip['already_tested'] = proven
        run = self.run_summary(proven_skip)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)

        # Tests that really ran and passed pass whether or not the precheck itself succeeded.
        for pre in (unproven, failed_precheck, None):
            lanes = self.summary_lanes('success')
            if pre is not None:
                lanes['already_tested'] = pre
            self.assertEqual(self.run_summary(lanes).returncode, 0, lanes)

    def test_summary_red_when_one_lane_fails_cancels_or_skips_for_any_other_reason(self):
        proven = {'result': 'success', 'outputs': {'already_tested': 'true'}}
        unproven = {'result': 'success', 'outputs': {'already_tested': 'false'}}

        # One lane failing or cancelled fails the summary even when skip was requested.
        for bad_result in ('failure', 'cancelled', 'success'):
            lanes = self.summary_lanes('skipped')
            lanes['integration'] = {'result': bad_result}
            lanes['already_tested'] = proven
            run = self.run_summary(lanes)
            self.assertNotEqual(run.returncode, 0, f'{bad_result} must fail summary: {run.stdout}')

        # Any skip not covered by already_tested=true turns the summary red.
        for pre in (unproven, {'result': 'failure'}, None):
            lanes = self.summary_lanes('success', skip_one=True)
            if pre is not None:
                lanes['already_tested'] = pre
            self.assertNotEqual(self.run_summary(lanes).returncode, 0, lanes)

        all_skipped_unproven = self.summary_lanes('skipped')
        all_skipped_unproven['already_tested'] = unproven
        self.assertNotEqual(self.run_summary(all_skipped_unproven).returncode, 0)

        # A failure on one lane with precheck false still fails.
        lanes = self.summary_lanes('success')
        lanes['unit'] = {'result': 'failure'}
        lanes['already_tested'] = unproven
        self.assertNotEqual(self.run_summary(lanes).returncode, 0)

        # Only already_tested reporting a proven skip, with every lane absent, is not green.
        self.assertNotEqual(self.run_summary({'already_tested': proven}).returncode, 0)

    def test_train_push_and_precondition_gates_see_no_new_findings(self):
        sys_python = sys.executable
        result = subprocess.run(
            [sys_python, str(ROOT / 'scripts/check-train-preconditions.py'),
             *[f'.github/workflows/{name}' for name in self.NAMES]],
            cwd=ROOT, text=True, capture_output=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

        gates = subprocess.run(
            [sys_python, str(ROOT / 'scripts/lib/workflow-gates.py'),
             '--train-ref', 'train/reuse-check',
             '--tests-workflow', '.github/workflows/ci.yml',
             *[f'.github/workflows/{name}' for name in self.NAMES],
             '.github/workflows/already-tested.yml'],
            cwd=ROOT, text=True, capture_output=True, timeout=30,
        )
        self.assertEqual(gates.returncode, 0, gates.stdout + gates.stderr)
        self.assertEqual(gates.stdout.strip(), 'trigger|ok', gates.stdout)


class ArtifactWait(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location('wait_ci_artifacts', ROOT / 'scripts/wait-ci-artifacts.py')
        assert spec is not None and spec.loader is not None
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)

    @staticmethod
    def artifacts(*names):
        return {'artifacts': [{'name': name, 'expired': False} for name in names]}

    @staticmethod
    def job(name, status='in_progress', conclusion=None):
        return {'name': name, 'status': status, 'conclusion': conclusion}

    def run_wait(self, replies, timeout=10.0):
        with patch.object(self.module, 'api', side_effect=replies) as api, \
             patch.object(self.module.time, 'sleep'), \
             patch('sys.argv', ['wait-ci-artifacts.py', 'fixtures-Windows', 'integration-windows',
                                '--timeout', str(timeout), '--poll-seconds', '0']), \
             patch.dict(os.environ, GITHUB_REPOSITORY='cortexkit/broca', GITHUB_RUN_ID='42'):
            self.module.main()
            return api

    def test_windows_ready_does_not_wait_for_linux_or_producer_post_steps(self):
        api = self.run_wait([self.artifacts('fixtures-Windows', 'integration-windows')])
        self.assertEqual(api.call_count, 1)
        self.assertEqual(api.call_args.args[0], 'repos/cortexkit/broca/actions/runs/42/artifacts?per_page=100&page=1')

    def test_waits_for_windows_archive_but_ignores_failed_linux_producer(self):
        api = self.run_wait([self.artifacts('fixtures-Windows'),
                             {'jobs': [self.job('Archive (windows)'), self.job('Archive (ubuntu)', 'completed', 'failure')]},
                             self.artifacts('fixtures-Windows', 'integration-windows')])
        self.assertEqual(api.call_count, 3)

    def test_a_server_error_on_either_query_is_retried_until_the_artifacts_arrive(self):
        # GitHub answered one poll with HTTP 502 and every waiting shard failed with it.
        transient = self.module.TransientQueryError('gh: Server Error (HTTP 502)')
        api = self.run_wait([transient,
                             self.artifacts('fixtures-Windows'),
                             transient,
                             self.artifacts('fixtures-Windows', 'integration-windows')])
        self.assertEqual(api.call_count, 4)

    def test_api_classifies_only_server_errors_cut_replies_timeouts_and_lost_connections_as_transient(self):
        def failed(stderr):
            return subprocess.CompletedProcess(['gh'], 1, stdout='', stderr=stderr)

        with patch.object(self.module.subprocess, 'run', return_value=failed('gh: Server Error (HTTP 502)')):
            with self.assertRaises(self.module.TransientQueryError):
                self.module.api('repos/x/actions/runs/1/artifacts')
        # A reply GitHub cut short: two shards of one run failed on it in November 2026.
        with patch.object(self.module.subprocess, 'run', return_value=failed('unexpected end of JSON input')):
            with self.assertRaises(self.module.TransientQueryError):
                self.module.api('repos/x/actions/runs/1/artifacts')
        # A connection that never got a reply: a Windows shard failed on it on 27 Nov 2026.
        for stderr in (
                'Get "https://api.github.com/repos/x/actions/runs/1/artifacts?per_page=100&page=1": '
                'dial tcp 140.82.114.5:443: connectex: A connection attempt failed because the '
                'connected party did not properly respond after a period of time',
                'Get "https://api.github.com/x": read tcp 10.1.0.4:5000->140.82.114.5:443: i/o timeout',
                'Get "https://api.github.com/x": net/http: TLS handshake timeout',
                # GitHub closed the connection before replying: an Ubuntu shard failed on it
                # after two handshake timeouts on 19 Dec 2026.
                'Get "https://api.github.com/repos/x/actions/runs/1/artifacts?per_page=100&page=1": EOF'):
            with patch.object(self.module.subprocess, 'run', return_value=failed(stderr)):
                with self.assertRaises(self.module.TransientQueryError, msg=stderr):
                    self.module.api('repos/x/actions/runs/1/artifacts')
        # The repository's Actions token ran out of requests: four runs' shards failed on it on
        # 1 Dec 2026.
        for stderr in (
                'gh: API rate limit exceeded for installation. If you reach out to GitHub Support '
                'for help, please include the request ID 1C12:349DA0 (HTTP 403)',
                'gh: You have exceeded a secondary rate limit (HTTP 403)',
                'gh: Too Many Requests (HTTP 429)'):
            with patch.object(self.module.subprocess, 'run', return_value=failed(stderr)):
                with self.assertRaises(self.module.TransientQueryError, msg=stderr):
                    self.module.api('repos/x/actions/runs/1/artifacts')
        with patch.object(self.module.subprocess, 'run', return_value=failed('gh: Not Found (HTTP 404)')):
            with self.assertRaises(RuntimeError) as raised:
                self.module.api('repos/x/actions/runs/1/artifacts')
            self.assertNotIsInstance(raised.exception, self.module.TransientQueryError)
        with patch.object(self.module.subprocess, 'run', return_value=failed('gh: Forbidden (HTTP 403)')):
            with self.assertRaises(RuntimeError) as raised:
                self.module.api('repos/x/actions/runs/1/artifacts')
            self.assertNotIsInstance(raised.exception, self.module.TransientQueryError)
        timeout = subprocess.TimeoutExpired(['gh'], 60)
        with patch.object(self.module.subprocess, 'run', side_effect=timeout):
            with self.assertRaises(self.module.TransientQueryError):
                self.module.api('repos/x/actions/runs/1/artifacts')

    def test_a_rate_limit_waits_longer_than_a_poll_before_retrying(self):
        limited = self.module.TransientQueryError('gh: API rate limit exceeded for installation (HTTP 403)')
        server = self.module.TransientQueryError('gh: Server Error (HTTP 502)')
        self.assertEqual(self.module.retry_delay(limited, 5), self.module.RATE_LIMIT_BACKOFF_SECONDS)
        self.assertEqual(self.module.retry_delay(server, 5), 5)
        self.assertEqual(self.module.retry_delay(server, 0), 1)

    def test_a_server_error_past_the_deadline_still_fails(self):
        transient = self.module.TransientQueryError('gh: Server Error (HTTP 502)')
        with self.assertRaises(self.module.TransientQueryError):
            self.run_wait([transient], timeout=1e-9)

    def test_failed_required_producer_is_reported_by_name(self):
        with self.assertRaisesRegex(RuntimeError, r'Producer failed: fixtures / Fixtures \(Windows\) \(failure\)'):
            self.run_wait([self.artifacts('integration-windows'),
                           {'jobs': [self.job('fixtures / Fixtures (Windows)', 'completed', 'failure')]}])

    def test_completed_producers_without_artifacts_refuse(self):
        finished = {'jobs': [self.job('Archive (windows)', 'completed', 'success')]}
        with self.assertRaisesRegex(RuntimeError, 'Producers finished without artifacts: integration-windows'):
            self.run_wait([self.artifacts('fixtures-Windows'), finished] * 3)

    def test_an_archive_listed_after_its_producer_finished_is_ready(self):
        # The artifacts are listed before the jobs: a producer that finishes between the two
        # reads looks finished without its archive once. The next poll lists it.
        api = self.run_wait([self.artifacts('fixtures-Windows'),
                             {'jobs': [self.job('Archive (windows)', 'completed', 'success')]},
                             self.artifacts('fixtures-Windows', 'integration-windows')])
        self.assertEqual(api.call_count, 3)

    def test_expired_archive_is_not_replayed(self):
        response = self.artifacts('fixtures-Windows', 'integration-windows')
        response['artifacts'][1]['expired'] = True
        finished = {'jobs': [self.job('Archive (windows)', 'completed', 'success')]}
        with self.assertRaisesRegex(RuntimeError, 'without artifacts: integration-windows'):
            self.run_wait([response, finished] * 3)

    def test_queued_producer_has_bounded_wait(self):
        with self.assertRaisesRegex(RuntimeError, 'Timed out waiting for artifacts: integration-windows'):
            self.run_wait([self.artifacts('fixtures-Windows'), {'jobs': []}], timeout=0.000001)

    def test_query_failure_refuses_instead_of_replaying(self):
        with patch.object(self.module.subprocess, 'run', return_value=subprocess.CompletedProcess([], 1, '', 'forbidden')):
            with self.assertRaisesRegex(RuntimeError, 'GitHub artifact query failed: forbidden'):
                self.module.api('repos/cortexkit/broca/actions/runs/42/artifacts')

    def test_paginates_artifacts_before_deciding_windows_is_missing(self):
        response = self.artifacts(*['other-' + str(i) for i in range(100)])
        api = self.run_wait([response, self.artifacts('fixtures-Windows', 'integration-windows')])
        self.assertTrue(api.call_args.args[0].endswith('page=2'))


class NativeReleaseLanes(unittest.TestCase):
    def test_not_applicable_empty_and_failed_lanes_are_reported_separately(self):
        with tempfile.TemporaryDirectory(prefix='broca-native-release-') as tmp:
            root = Path(tmp)
            cargo = root / 'cargo'
            cargo.write_text(r'''#!/usr/bin/env bash
[[ $1 == test && $2 == --no-fail-fast && ${*: -1} == --show-output ]] || exit 98
case " $* " in
    *" --features test-clock,test-hooks "*) exit 97 ;; # The Windows runner must not invoke the excluded lane.
    *" --test scope_real_daemon_e2e "*) p=0; f=0; result=ok ;;
    *" --test run_events_bus "*) p=1; f=2; result=FAILED ;;
    *) p=3; f=0; result=ok ;;
esac
printf 'test result: %s. %d passed; %d failed; 1 ignored; 0 measured; 5 filtered out\r\n' "$result" "$p" "$f"
[[ $result == ok ]] || exit 101
''')
            cargo.chmod(0o755)
            result = subprocess.run(
                ['bash', 'scripts/native-release-windows.sh', str(root / 'logs')],
                cwd=ROOT, text=True, capture_output=True, timeout=15,
                env={**os.environ, 'PATH': str(root) + os.pathsep + os.environ['PATH'],
                     'GITHUB_STEP_SUMMARY': str(root / 'actions-summary')},
            )
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            summary = (root / 'logs/summary.md').read_text()
            self.assertEqual(summary, (root / 'actions-summary').read_text())
            self.assertEqual(len(list((root / 'logs').glob('*.log'))), 12)
            self.assertIn('| daemon-upgrade | — | — | — | — | — | — | NOT APPLICABLE: SUBC help:', summary)
            self.assertRegex(summary, r'\| scope-real-daemon \| 0 \| 0 \| 0 \| 1 \| 5 \| \d+ \| NO TESTS RAN \|')
            self.assertRegex(summary, r'\| run-events-bus \| 3 \| 1 \| 2 \| 1 \| 5 \| \d+ \| FAIL \(cargo 101\) \|')
            self.assertRegex(summary, r'\| extractor-conformance \| 3 \| 3 \| 0 \| 1 \| 5 \| \d+ \| PASS \|')


class NatsInstall(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location('install_nats', ROOT / 'scripts/install-ci-nats.py')
        self.installer = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.installer)
        self.tmp = tempfile.TemporaryDirectory(prefix='broca-nats-install-')
        self.addCleanup(self.tmp.cleanup)
        self.destination = Path(self.tmp.name) / 'broker with spaces'

    def archive(self, os_name, arch='x64', content=b'broker fixture'):
        target = self.installer.ARCHIVES[os_name, arch][0]
        name = 'nats-server.exe' if os_name == 'Windows' else 'nats-server'
        data = io.BytesIO()
        with tarfile.open(fileobj=data, mode='w:gz') as package:
            member = tarfile.TarInfo(f'nats-server-v{self.installer.VERSION}-{target}/{name}')
            member.size = len(content)
            package.addfile(member, io.BytesIO(content))
        return data.getvalue()

    def test_installs_each_platform_archive_and_checks_its_version(self):
        for os_name, arch, machine, target in (
            ('Linux', 'x64', 'x86_64', 'linux-amd64'),
            ('Darwin', 'arm64', 'arm64', 'darwin-arm64'),
            ('Darwin', 'x64', 'x86_64', 'darwin-amd64'),
            ('Windows', 'x64', 'AMD64', 'windows-amd64'),
            ('Windows', 'arm64', 'ARM64', 'windows-arm64'),
        ):
            with self.subTest(os_name=os_name, arch=arch):
                self.assertEqual(self.installer.ARCHIVES[os_name, arch][0], target)
                archive = self.archive(os_name, arch)
                with patch.dict(self.installer.ARCHIVES, {
                    (os_name, arch): (target, hashlib.sha256(archive).hexdigest())
                }), patch.object(self.installer.urllib.request, 'urlopen',
                                  return_value=io.BytesIO(archive)) as download, \
                         patch.object(self.installer.subprocess, 'run', return_value=
                                      subprocess.CompletedProcess([], 0, 'nats-server: v2.10.26\n')) as run:
                    binary = self.installer.install(self.destination, os_name, machine)
                download.assert_called_once_with(
                    f'https://github.com/nats-io/nats-server/releases/download/v2.10.26/nats-server-v2.10.26-{target}.tar.gz',
                    timeout=self.installer.REQUEST_TIMEOUT_S,
                )
                self.assertEqual(binary.read_bytes(), b'broker fixture')
                self.assertEqual(binary.suffix, '.exe' if os_name == 'Windows' else '')
                # install() returns the resolved path; compare resolved, since macOS temp dirs
                # sit under a /var -> /private/var symlink.
                executed, *args = run.call_args.args[0]
                self.assertEqual(Path(executed).resolve(), binary)
                self.assertEqual(args, ['--version'])
                self.assertTrue(run.call_args.kwargs['check'])

    def test_pins_the_official_intel_mac_archive_checksum(self):
        self.assertEqual(self.installer.ARCHIVES['Darwin', 'x64'], (
            'darwin-amd64', 'c90e94a1a9537304ab59f9056baca6a3138d17c13d7fe218ccbbd24ca08ee8e9',
        ))

    def test_rejects_wrong_checksum_before_writing_or_executing(self):
        with patch.object(self.installer.urllib.request, 'urlopen',
                          return_value=io.BytesIO(self.archive('Linux'))), \
                patch.object(self.installer.subprocess, 'run') as run:
            with self.assertRaisesRegex(RuntimeError, 'checksum mismatch'):
                self.installer.install(self.destination, 'Linux', 'x86_64')
        self.assertFalse(self.destination.exists())
        run.assert_not_called()

    def http_error(self, code):
        return self.installer.urllib.error.HTTPError('https://example.test', code, 'x', {}, None)

    def test_download_retries_a_gateway_timeout_then_returns_the_archive(self):
        sleeps = []
        answers = [self.http_error(504), self.installer.urllib.error.URLError('reset'),
                   io.BytesIO(b'archive bytes')]
        with patch.object(self.installer.urllib.request, 'urlopen', side_effect=answers) as urlopen:
            data = self.installer.download('https://example.test', sleep=sleeps.append)
        self.assertEqual(data, b'archive bytes')
        self.assertEqual(urlopen.call_count, 3)
        self.assertEqual(sleeps, list(self.installer.RETRY_DELAYS_S[:2]))

    def test_download_raises_a_client_error_without_retrying(self):
        sleeps = []
        with patch.object(self.installer.urllib.request, 'urlopen',
                          side_effect=[self.http_error(404)]) as urlopen:
            with self.assertRaises(self.installer.urllib.error.HTTPError):
                self.installer.download('https://example.test', sleep=sleeps.append)
        self.assertEqual(urlopen.call_count, 1)
        self.assertEqual(sleeps, [])

    def test_download_gives_up_after_the_last_attempt(self):
        sleeps = []
        errors = [self.http_error(503) for _ in range(self.installer.ATTEMPTS)]
        with patch.object(self.installer.urllib.request, 'urlopen', side_effect=errors) as urlopen:
            with self.assertRaises(self.installer.urllib.error.HTTPError):
                self.installer.download('https://example.test', sleep=sleeps.append)
        self.assertEqual(urlopen.call_count, self.installer.ATTEMPTS)
        self.assertEqual(len(sleeps), self.installer.ATTEMPTS - 1)

    def test_fetch_uses_a_verified_cached_archive_without_network(self):
        cache = Path(self.tmp.name) / 'cache'
        cache.mkdir()
        (cache / 'a.tar.gz').write_bytes(b'cached')
        checksum = hashlib.sha256(b'cached').hexdigest()
        with patch.object(self.installer.urllib.request, 'urlopen') as urlopen:
            data = self.installer.fetch('https://example.test/a.tar.gz', checksum, cache)
        self.assertEqual(data, b'cached')
        urlopen.assert_not_called()

    def test_fetch_replaces_a_cached_archive_with_the_wrong_checksum(self):
        cache = Path(self.tmp.name) / 'cache'
        cache.mkdir()
        (cache / 'a.tar.gz').write_bytes(b'stale')
        checksum = hashlib.sha256(b'fresh').hexdigest()
        with patch.object(self.installer.urllib.request, 'urlopen',
                          return_value=io.BytesIO(b'fresh')) as urlopen:
            data = self.installer.fetch('https://example.test/a.tar.gz', checksum, cache)
        self.assertEqual(data, b'fresh')
        self.assertEqual(urlopen.call_count, 1)
        self.assertEqual((cache / 'a.tar.gz').read_bytes(), b'fresh')

    def test_fetch_never_caches_an_archive_that_fails_its_checksum(self):
        cache = Path(self.tmp.name) / 'cache'
        with patch.object(self.installer.urllib.request, 'urlopen',
                          return_value=io.BytesIO(b'tampered')):
            data = self.installer.fetch('https://example.test/a.tar.gz', '0' * 64, cache)
        self.assertEqual(data, b'tampered')
        self.assertFalse((cache / 'a.tar.gz').exists())

    def test_refuses_an_unpinned_platform_before_downloading(self):
        with patch.object(self.installer.urllib.request, 'urlopen') as download:
            with self.assertRaisesRegex(RuntimeError, 'no pinned NATS archive'):
                self.installer.install(self.destination, 'Linux', 'aarch64')
        download.assert_not_called()

    def test_windows_staged_archive_is_verified_without_network(self):
        archive = self.archive('Windows')
        source = Path(self.tmp.name) / 'staged.tar.gz'
        source.write_bytes(archive)
        target = self.installer.ARCHIVES['Windows', 'x64'][0]
        with patch.dict(self.installer.ARCHIVES, {
            ('Windows', 'x64'): (target, hashlib.sha256(archive).hexdigest())
        }), patch.object(self.installer.urllib.request, 'urlopen') as download, \
                patch.object(self.installer.subprocess, 'run', return_value=
                             subprocess.CompletedProcess([], 0, 'nats-server: v2.10.26\n')):
            binary = self.installer.install(self.destination, 'Windows', 'AMD64', source)
        self.assertEqual(binary.read_bytes(), b'broker fixture')
        download.assert_not_called()

    def test_corrupt_staged_archive_refuses_without_network_or_execution(self):
        source = Path(self.tmp.name) / 'corrupt.tar.gz'
        source.write_bytes(b'corrupt')
        with patch.object(self.installer.urllib.request, 'urlopen') as download, \
                patch.object(self.installer.subprocess, 'run') as run:
            with self.assertRaisesRegex(RuntimeError, 'checksum mismatch'):
                self.installer.install(self.destination, 'Windows', 'AMD64', source)
        download.assert_not_called()
        run.assert_not_called()


class WindowsOfflineInputs(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location('prepush_inputs', ROOT / 'scripts/prepare-prepush-windows.py')
        assert spec is not None and spec.loader is not None
        self.inputs = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.inputs)
        self.tmp = tempfile.TemporaryDirectory(prefix='broca-offline-inputs-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_input_cache_is_verified_before_use_without_downloading_again(self):
        cache = self.root / 'cache'
        cache.mkdir()
        (cache / 'asset').write_bytes(b'fixture')
        with patch.object(self.inputs.urllib.request, 'urlopen') as download:
            self.inputs.download('https://example.invalid/asset', self.root / 'output/asset',
                                 'sha256', hashlib.sha256(b'fixture').digest(), cache)
        self.assertEqual((self.root / 'output/asset').read_bytes(), b'fixture')
        download.assert_not_called()

    def test_corrupt_offline_input_is_not_silently_replaced(self):
        cache = self.root / 'cache'
        cache.mkdir()
        (cache / 'asset').write_bytes(b'bad')
        with patch.object(self.inputs.urllib.request, 'urlopen') as download:
            with self.assertRaisesRegex(ValueError, 'mismatch for offline input'):
                self.inputs.download('https://example.invalid/asset', self.root / 'output/asset',
                                     'sha256', hashlib.sha256(b'fixture').digest(), cache)
        self.assertFalse((self.root / 'output/asset').exists())
        download.assert_not_called()

    def test_runtime_pins_are_literal_and_complete(self):
        assets = self.inputs.settings(ROOT / 'scripts/lib/prepush-assets.conf')
        prefixes = ('NODE_LINUX', 'NODE_WINDOWS', 'CMAKE_WINDOWS', 'NINJA_WINDOWS')
        self.assertEqual(set(assets), {p + suffix for p in prefixes for suffix in ('_URL', '_SHA256')})
        for prefix in prefixes:
            self.assertTrue(assets[prefix + '_URL'].startswith('https://'))
            self.assertRegex(assets[prefix + '_SHA256'], r'^[a-f0-9]{64}$')

    def test_windows_runtime_download_helper_is_not_available(self):
        result = subprocess.run(['bash', str(ROOT / 'scripts/lib/prepush-tools.sh'),
                                 'windows', str(self.root)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn('runtime downloads are Linux-only', result.stderr)

    def test_snapshot_visibility_rejects_ignored_inputs(self):
        repository = self.root / 'repo'
        subprocess.run(['git', 'init', '-q', str(repository)], check=True, capture_output=True)
        (repository / '.gitignore').write_text('/target/\n')
        inputs = repository / 'prepush-inputs'
        inputs.mkdir()
        (inputs / 'manifest.json').write_text('{}')
        self.inputs.require_snapshot_visibility(inputs)
        (repository / '.gitignore').write_text('/prepush-inputs/\n')
        with self.assertRaisesRegex(ValueError, 'directory is ignored'):
            self.inputs.require_snapshot_visibility(inputs)

    def test_snapshot_visibility_rejects_motor_excluded_target_without_gitignore(self):
        repository = self.root / 'repo'
        subprocess.run(['git', 'init', '-q', str(repository)], check=True, capture_output=True)
        inputs = repository / 'target/prepush-inputs'
        inputs.mkdir(parents=True)
        (inputs / 'manifest.json').write_text('{}')
        with self.assertRaisesRegex(ValueError, 'worktree-root prepush-inputs/'):
            self.inputs.require_snapshot_visibility(inputs)

    def test_snapshot_visibility_checks_individual_files_against_git_excludes_and_index(self):
        repository = self.root / 'repo'
        subprocess.run(['git', 'init', '-q', str(repository)], check=True, capture_output=True)
        inputs = repository / 'prepush-inputs'
        inputs.mkdir()
        (inputs / 'manifest.json').write_text('{}')
        (inputs / 'package.tgz').write_bytes(b'package')
        with (repository / '.git/info/exclude').open('a') as out:
            out.write('\n*.tgz\n')
        with self.assertRaisesRegex(ValueError, 'ignored or tracked.*package.tgz'):
            self.inputs.require_snapshot_visibility(inputs)
        (inputs / 'package.tgz').unlink()
        subprocess.run(['git', '-C', str(repository), 'add', 'prepush-inputs/manifest.json'], check=True)
        with self.assertRaisesRegex(ValueError, 'ignored or tracked.*manifest.json'):
            self.inputs.require_snapshot_visibility(inputs)

    def test_ignored_input_directory_is_refused_before_downloading(self):
        repository = self.root / 'repo'
        subprocess.run(['git', 'init', '-q', str(repository)], check=True, capture_output=True)
        (repository / '.gitignore').write_text('/prepush-inputs/\n')
        with patch.object(self.inputs, 'download') as download:
            with self.assertRaisesRegex(ValueError, 'directory is ignored'):
                self.inputs.prepare(repository / 'prepush-inputs', self.root / 'sources',
                                    self.root / 'cache', snapshot_visible=True)
        download.assert_not_called()

    def test_shallow_bundle_refusal_is_reproduced_then_staged_history_imports(self):
        origin = self.root / 'origin'
        subprocess.run(['git', 'init', '-q', str(origin)], check=True, capture_output=True)
        for text in ('first\n', 'pinned\n'):
            (origin / 'source.txt').write_text(text)
            subprocess.run(['git', '-C', str(origin), 'add', 'source.txt'], check=True, capture_output=True)
            subprocess.run(['git', '-C', str(origin), '-c', 'user.name=Test',
                            '-c', 'user.email=test@example.invalid', '-c', 'core.hooksPath=/dev/null',
                            'commit', '-qm', 'fixture'], check=True, capture_output=True)
        pin = subprocess.check_output(['git', '-C', str(origin), 'rev-parse', 'HEAD'], text=True).strip()
        parent = subprocess.check_output(['git', '-C', str(origin), 'rev-parse', 'HEAD^'], text=True).strip()
        siblings = self.root / 'siblings'
        siblings.mkdir()
        shallow = siblings / 'subconscious'
        subprocess.run(['git', 'clone', '-q', '--depth', '1', origin.as_uri(), str(shallow)],
                       check=True, capture_output=True)
        bad_bundle = self.root / 'shallow.bundle'
        subprocess.run(['git', '-C', str(shallow), 'bundle', 'create', str(bad_bundle), 'HEAD'],
                       check=True, capture_output=True)
        receiver = self.root / 'receiver'
        subprocess.run(['git', 'init', '-q', str(receiver)], check=True, capture_output=True)
        refused = subprocess.run(['git', '-C', str(receiver), 'fetch', str(bad_bundle), 'HEAD'],
                                 capture_output=True, text=True)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn(parent, refused.stderr)
        self.assertIn('Failed to traverse parents of commit ' + pin, refused.stderr)
        self.assertIn('did not send all necessary objects', refused.stderr)
        print('reproduced shallow-input refusal:', refused.stderr.strip())

        output, cache = self.root / 'inputs', self.root / 'cache'
        real_settings, real_checkout = self.inputs.settings, self.inputs.checkout

        def settings(path):
            return {'SUBC_REV': pin, 'CLAUSTRUM_REV': pin} if path.name == 'ci-fixture-revisions.conf' else real_settings(path)

        def checkout(repository, revision, destination, **kwargs):
            return real_checkout(repository, revision, destination, remote_url=origin.as_uri(), **kwargs)

        def download(url, destination, algorithm, expected, cache):
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(b'fixture')
            cache.mkdir(parents=True, exist_ok=True)

        def cargo_vendor(output, sources, source_cache):
            for name in ('fixture-cargo-sources.tar.gz', 'fixture-cargo-subconscious.toml', 'fixture-cargo-claustrum.toml'):
                (output / name).write_bytes(b'fixture')
            return {'file': 'fixture-cargo-sources.tar.gz', 'graphs': {}}

        with patch.object(self.inputs, 'settings', side_effect=settings), \
                patch.object(self.inputs, 'checkout', side_effect=checkout), \
                patch.object(self.inputs, 'download', side_effect=download), \
                patch.object(self.inputs, 'prepare_cargo_vendor', side_effect=cargo_vendor):
            self.inputs.prepare(output, siblings, cache)
        self.assertEqual(subprocess.check_output(['git', '-C', str(shallow), 'rev-parse',
                                                 '--is-shallow-repository'], text=True).strip(), 'false')
        good_bundle = output / 'subconscious-source.bundle'
        fetched = subprocess.run(['git', '-C', str(receiver), 'fetch', str(good_bundle), 'HEAD'],
                                 capture_output=True, text=True)
        self.assertEqual(fetched.returncode, 0, fetched.stderr)
        self.assertEqual(subprocess.check_output(['git', '-C', str(receiver), 'show',
                                                 'FETCH_HEAD:source.txt'], text=True), 'pinned\n')
        extracted = self.root / 'plain-vault'
        self.inputs.extract_source(output, 'claustrum', pin, extracted)
        self.assertEqual((extracted / 'source.txt').read_text(), 'pinned\n')
        self.assertFalse((extracted / '.git').exists())
        transport = json.loads((output / 'transport-manifest.json').read_text())
        listed = {entry['name']: entry for entry in transport['files']}
        self.assertEqual(set(listed), {path.name for path in output.iterdir()} - {'transport-manifest.json'})
        self.assertTrue(set(listed) - {'manifest.json', 'subconscious-source.bundle',
                                     'claustrum-source.tar'})
        tool_archives = {'node-v24.11.1-win-x64.zip', 'cmake-4.4.5-windows-x86_64.zip', 'ninja-win.zip'}
        cargo_files = {'fixture-cargo-sources.tar.gz', 'fixture-cargo-subconscious.toml', 'fixture-cargo-claustrum.toml'}
        self.assertTrue(tool_archives <= set(listed))
        self.assertTrue(cargo_files <= set(listed))
        self.assertTrue(all(name in {'manifest.json', 'subconscious-source.bundle', 'claustrum-source.tar'} | tool_archives | cargo_files
                            or name.endswith('.tgz') for name in listed))
        self.assertIn('manifest.json', listed)
        self.assertIn('subconscious-source.bundle', listed)
        self.assertIn('claustrum-source.tar', listed)
        for name, entry in listed.items():
            data = (output / name).read_bytes()
            self.assertEqual(entry['size'], len(data))
            self.assertEqual(entry['sha256'], hashlib.sha256(data).hexdigest())

    def test_source_archive_checksum_and_pin_are_required_before_extracting(self):
        inputs = self.root / 'inputs'
        inputs.mkdir()
        (inputs / 'source.tar').write_bytes(b'corrupt')
        manifest = {'source_archives': {'claustrum': {
            'revision': 'a' * 40, 'file': 'source.tar',
            'sha256': hashlib.sha256(b'approved').hexdigest(),
        }}}
        (inputs / 'manifest.json').write_text(json.dumps(manifest))
        destination = self.root / 'extracted'
        with self.assertRaisesRegex(ValueError, 'checksum mismatch'):
            self.inputs.extract_source(inputs, 'claustrum', 'a' * 40, destination)
        with self.assertRaisesRegex(ValueError, 'pinned revision'):
            self.inputs.extract_source(inputs, 'claustrum', 'b' * 40, destination)
        self.assertFalse(destination.exists())


class CargoVendorInputs(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location('vendor_inputs', ROOT / 'scripts/prepare-prepush-windows.py')
        assert spec is not None and spec.loader is not None
        self.helper = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.helper)
        self.tmp = tempfile.TemporaryDirectory(prefix='broca-vendor-inputs-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.vendor = self.root / 'vendor'
        self.vendor.mkdir()
        self.lock = self.root / 'Cargo.lock'
        self.lock.write_text('''version = 4
[[package]]
name = "fixture"
version = "0.1.0"
[[package]]
name = "registry-dependency"
version = "1.0.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "''' + '1' * 64 + '''"
[[package]]
name = "tryhard"
version = "0.5.0"
source = "git+https://example.invalid/commons?rev=012345#012345"
[[package]]
name = "windows-sys"
version = "0.61.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "''' + '2' * 64 + '''"
''')
        for name, version, checksum in (('registry-dependency', '1.0.0', '1' * 64),
                                         ('tryhard', '0.5.0', None), ('windows-sys', '0.61.0', '2' * 64)):
            directory = self.vendor / f'{name}-{version}'
            directory.mkdir()
            (directory / 'Cargo.toml').write_text(f'[package]\nname = "{name}"\nversion = "{version}"\n')
            (directory / '.cargo-checksum.json').write_text(json.dumps({'package': checksum, 'files': {}}))

    def test_staged_registry_covers_every_locked_registry_git_and_windows_package(self):
        packages = self.helper.locked_packages(self.lock)
        inventory = self.helper.verify_vendor_coverage(packages, self.vendor)
        self.assertEqual({package['name'] for package in inventory},
                         {'registry-dependency', 'tryhard', 'windows-sys'})
        self.assertTrue(next(package for package in inventory if package['name'] == 'tryhard')['source'].startswith('git+'))

    def test_missing_git_or_target_specific_package_is_not_a_complete_closure(self):
        for name in ('tryhard-0.5.0', 'windows-sys-0.61.0'):
            with self.subTest(name=name):
                path = self.vendor / name
                removed = self.root / name
                path.rename(removed)
                try:
                    with self.assertRaisesRegex(ValueError, 'missing vendored Cargo package'):
                        self.helper.verify_vendor_coverage(self.helper.locked_packages(self.lock), self.vendor)
                finally:
                    removed.rename(path)

    def test_registry_package_checksum_must_match_the_lockfile(self):
        checksum = self.vendor / 'registry-dependency-1.0.0/.cargo-checksum.json'
        checksum.write_text(json.dumps({'package': '9' * 64, 'files': {}}))
        with self.assertRaisesRegex(ValueError, 'registry-dependency 1.0.0'):
            self.helper.verify_vendor_coverage(self.helper.locked_packages(self.lock), self.vendor)

    def stage(self):
        output = self.root / 'inputs'
        output.mkdir()
        sources = {}
        for name in ('subconscious', 'claustrum', 'fake-surface'):
            source = self.root / name
            source.mkdir()
            shutil.copy(self.lock, source / 'Cargo.lock')
            sources[name] = source

        def vendor(command, **kwargs):
            self.assertEqual(command[:4], ['cargo', 'vendor', '--locked', '--versioned-dirs'])
            self.assertEqual(kwargs['env']['CARGO_NET_OFFLINE'], 'false')
            destination = Path(command[-1])
            shutil.copytree(self.vendor, destination)
            return '[source.crates-io]\nreplace-with = "vendored-sources"\n[source.vendored-sources]\ndirectory = ' + json.dumps(str(destination)) + '\n'

        with patch.object(self.helper.subprocess, 'check_output', side_effect=vendor):
            entry = self.helper.prepare_cargo_vendor(output, sources, self.root)
        (output / 'manifest.json').write_text(json.dumps({'cargo_vendor': entry}))
        return output, entry, {name: source / 'Cargo.lock' for name, source in sources.items()}

    def test_each_fixture_gets_an_independent_verified_offline_source_config(self):
        output, entry, locks = self.stage()
        destination = self.root / 'extracted'
        self.helper.extract_cargo_vendor(output, destination, locks)
        for name in ('subconscious', 'claustrum', 'fake-surface'):
            config = tomllib.loads((destination / '.configs' / f'{name}.toml').read_text())
            self.assertEqual(config['source']['vendored-sources']['directory'], (destination / name).as_posix())
            self.assertEqual(len(entry['graphs'][name]['packages']), 3)
            self.assertTrue((destination / name / 'tryhard-0.5.0/Cargo.toml').exists())

    def test_changed_lockfile_cannot_use_a_different_staged_closure(self):
        output, _, locks = self.stage()
        locks['subconscious'].write_text(self.lock.read_text() + '\n# different lock\n')
        with self.assertRaisesRegex(ValueError, 'pinned lockfile'):
            self.helper.extract_cargo_vendor(output, self.root / 'extracted', locks)

    def test_verified_source_cache_reuse_preserves_cargo_input_mtimes(self):
        output, _, locks = self.stage()
        destination = self.root / 'extracted'
        self.helper.extract_cargo_vendor(output, destination, locks)
        paths = [destination / 'subconscious/tryhard-0.5.0/Cargo.toml',
                 destination / '.configs/subconscious.toml']
        for path in paths:
            os.utime(path, ns=(100_000_000, 100_000_000))
        self.helper.extract_cargo_vendor(output, destination, locks)
        self.assertEqual([path.stat().st_mtime_ns for path in paths], [100_000_000, 100_000_000])

    def test_cargo_archive_checksum_is_checked_before_extraction(self):
        output, entry, locks = self.stage()
        (output / entry['file']).write_bytes(b'bad archive')
        destination = self.root / 'extracted'
        with self.assertRaisesRegex(ValueError, 'checksum/name mismatch'):
            self.helper.extract_cargo_vendor(output, destination, locks)
        self.assertFalse(destination.exists())


class WindowsInputVerification(unittest.TestCase):
    def setUp(self):
        self.powershell = shutil.which('powershell.exe') or shutil.which('pwsh')
        if self.powershell is None:
            self.skipTest('PowerShell is required to execute the native Windows input verifier')
        self.tmp = tempfile.TemporaryDirectory(prefix='broca-input-verification-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.inputs = self.root / 'inputs'
        self.inputs.mkdir()
        self.files = []
        for name in ('manifest.json', 'subconscious-source.bundle', 'claustrum-source.tar', 'package.tgz',
                     'fixture-cargo-sources.tar.gz', 'fixture-cargo-subconscious.toml', 'fixture-cargo-claustrum.toml'):
            data = ('verified fixture ' + name).encode()
            (self.inputs / name).write_bytes(data)
            self.files.append({'name': name, 'size': len(data), 'sha256': hashlib.sha256(data).hexdigest()})
        archives = {
            'node-v24.11.1-win-x64.zip': ('node-v24.11.1-win-x64/node.exe', 'node-v24.11.1-win-x64/npm.cmd'),
            'cmake-4.4.5-windows-x86_64.zip': ('cmake-4.4.5-windows-x86_64/bin/cmake.exe',),
            'ninja-win.zip': ('ninja.exe',),
        }
        for name, members in archives.items():
            data = io.BytesIO()
            with zipfile.ZipFile(data, 'w') as archive:
                for member in members:
                    archive.writestr(member, b'fixture executable')
            content = data.getvalue()
            (self.inputs / name).write_bytes(content)
            self.files.append({'name': name, 'size': len(content), 'sha256': hashlib.sha256(content).hexdigest()})
        self.write_manifest()
        self.tools = {
            'python.exe': 'Python 3.14.0', 'node.exe': 'v24.11.1', 'npm.cmd': '11.6.0',
            'nats-server.exe': 'nats-server: v2.15.0',
            'cmake.exe': 'cmake version 4.4.5\n\nCMake suite maintained and supported by Kitware',
            'ninja.exe': '1.13.2', 'bun.exe': '1.4.4',
        }

    def write_manifest(self):
        (self.inputs / 'transport-manifest.json').write_text(json.dumps({'version': 1, 'files': self.files}))

    def verify(self, *, missing=None, bad_exit=None, usable_fallback=False):
        def quote(value):
            return "'" + str(value).replace("'", "''") + "'"
        functions = []
        offline = {'node.exe': 'v24.11.1', 'npm.cmd': '11.6.0',
                   'cmake.exe': 'cmake version 4.4.5', 'ninja.exe': '1.13.2'}
        for name, version in self.tools.items():
            body = "throw 'fixture tool is missing'" if name == missing else (
                f"Write-Host 'TOOL-CALLED {name}'; Write-Output {quote(version)}; "
                f"$global:LASTEXITCODE = {9 if name == bad_exit else 0}")
            if usable_fallback and name in ('node.exe', 'npm.cmd', 'cmake.exe', 'ninja.exe'):
                body = (f"if (Test-Path {quote(self.root / 'tools')}) {{ "
                        f"if (Get-ChildItem -LiteralPath {quote(self.root / 'tools')} -Recurse -Filter {quote(name)}) {{ "
                        f"Write-Output {quote(offline[name])}; $global:LASTEXITCODE = 0; return }} }}; " + body)
            functions.append(f'function global:{name} {{ {body} }}')
        command = '\n'.join(functions) + (
            f"\n& {quote(ROOT / 'scripts/lib/verify-prepush-inputs.ps1')} -InputsDirectory {quote(self.inputs)} "
            f"-ToolsDirectory {quote(self.root / 'tools')} -PathFile {quote(self.root / 'paths')}; "
            'exit $LASTEXITCODE')
        assert self.powershell is not None
        return subprocess.run([self.powershell, '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass',
                               '-Command', command], capture_output=True, text=True)

    def assert_refused(self, result, name):
        self.assertEqual(result.returncode, 200, result.stdout + result.stderr)
        self.assertIn('NOT-RUN windows:', result.stderr)
        self.assertIn(name.lower(), result.stderr.lower())

    def test_valid_inputs_check_every_image_tool(self):
        result = self.verify()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('verified 10 offline input files', result.stdout)
        self.assertEqual(result.stdout.count('TOOL-CALLED'), 7)
        for name in self.tools:
            self.assertIn('TOOL-CALLED ' + name, result.stdout)
        self.assertFalse((self.root / 'tools').exists())
        self.assertEqual((self.root / 'paths').read_text(), '')

    def test_bun_1_4_patch_versions_are_accepted(self):
        for version in ('1.4.0', '1.4.2', '1.4.4', '1.4.99'):
            with self.subTest(version=version):
                self.tools['bun.exe'] = version
                result = self.verify()
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn('prepush: tool Bun ' + version, result.stdout)

    def test_missing_manifest_refuses_before_tools(self):
        (self.inputs / 'transport-manifest.json').unlink()
        result = self.verify()
        self.assert_refused(result, 'transport-manifest.json')
        self.assertNotIn('TOOL-CALLED', result.stdout)

    def test_missing_size_or_digest_mismatch_refuses_before_tools(self):
        path = self.inputs / 'package.tgz'
        original = path.read_bytes()
        for label, data in (('missing', None), ('size', b'truncated'), ('SHA256', b'x' * len(original))):
            with self.subTest(label=label):
                path.unlink(missing_ok=True)
                if data is not None:
                    path.write_bytes(data)
                result = self.verify()
                self.assert_refused(result, 'package.tgz')
                self.assertIn(label, result.stderr)
                self.assertNotIn('TOOL-CALLED', result.stdout)

    def test_invalid_manifest_metadata_is_not_run(self):
        self.files[0]['size'] = 'not a size'
        self.write_manifest()
        result = self.verify()
        self.assert_refused(result, 'manifest.json')
        self.assertNotIn('TOOL-CALLED', result.stdout)

    def test_incomplete_or_duplicate_inventory_refuses(self):
        self.files.pop(0)
        self.write_manifest()
        result = self.verify()
        self.assert_refused(result, 'manifest.json')
        self.files.append(dict(self.files[0], name=self.files[0]['name'].upper()))
        self.write_manifest()
        self.assert_refused(self.verify(), self.files[0]['name'].upper())

    def test_unlisted_file_refuses(self):
        (self.inputs / 'unlisted.zip').write_bytes(b'not inventoried')
        result = self.verify()
        self.assert_refused(result, 'unlisted.zip')
        self.assertNotIn('TOOL-CALLED', result.stdout)

    def test_each_missing_or_wrong_tool_refuses_when_no_usable_fallback(self):
        for name in self.tools:
            with self.subTest(missing=name):
                self.assert_refused(self.verify(missing=name), name.split('.')[0])
            with self.subTest(wrong=name):
                version = self.tools[name]
                self.tools[name] = 'unsupported version'
                try:
                    self.assert_refused(self.verify(), name.split('.')[0])
                finally:
                    self.tools[name] = version

    def test_supported_format_but_wrong_pinned_tool_version_refuses(self):
        for name, wrong in (('python.exe', 'Python 3.13.5'), ('node.exe', 'v20.20.2'),
                            ('nats-server.exe', 'nats-server: v2.10.26'), ('bun.exe', '1.3.9'),
                            ('bun.exe', '1.5.0'), ('bun.exe', '1.4.4-canary')):
            with self.subTest(name=name):
                version = self.tools[name]
                self.tools[name] = wrong
                try:
                    self.assert_refused(self.verify(), name.split('.')[0])
                finally:
                    self.tools[name] = version

    def test_tool_failure_is_not_hidden_by_valid_version_output(self):
        self.assert_refused(self.verify(bad_exit='node.exe'), 'Node')

    def test_missing_node_and_wrong_cmake_ninja_use_verified_offline_tools(self):
        self.tools['cmake.exe'] = 'cmake version 3.31.0'
        self.tools['ninja.exe'] = '1.12.1'
        result = self.verify(missing='node.exe', usable_fallback=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for archive in ('node-v24.11.1-win-x64.zip', 'cmake-4.4.5-windows-x86_64.zip', 'ninja-win.zip'):
            self.assertIn('from ' + archive, result.stdout)
        paths = (self.root / 'paths').read_text().splitlines()
        self.assertEqual(len(paths), 3)
        self.assertTrue(all(Path(path).is_dir() for path in paths))

    def test_missing_npm_replaces_node_and_npm_together(self):
        result = self.verify(missing='npm.cmd', usable_fallback=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('using verified offline Node/npm', result.stdout)
        self.assertNotIn('using verified offline CMake', result.stdout)
        self.assertNotIn('using verified offline Ninja', result.stdout)
        self.assertEqual(len((self.root / 'paths').read_text().splitlines()), 1)

    def test_runtime_archive_bytes_are_checked_even_when_image_tools_match(self):
        for name in ('node-v24.11.1-win-x64.zip', 'cmake-4.4.5-windows-x86_64.zip', 'ninja-win.zip'):
            path = self.inputs / name
            data = path.read_bytes()
            for broken in (None, b'x' * len(data)):
                with self.subTest(name=name, missing=broken is None):
                    path.unlink()
                    if broken is not None:
                        path.write_bytes(broken)
                    result = self.verify(usable_fallback=True)
                    self.assert_refused(result, name)
                    self.assertNotIn('TOOL-CALLED', result.stdout)
                    path.write_bytes(data)


class FixtureUnpack(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='broca-fixture-unpack-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.archive = self.root / 'archive with spaces.tar.gz'
        self.destination = self.root / 'destination with spaces'
        self.destination.mkdir()
        content = b'#!/bin/sh\nexit 0\n'
        with tarfile.open(self.archive, 'w:gz') as tar:
            member = tarfile.TarInfo('fixtures/bin/ck')
            member.mode = 0o755
            member.size = len(content)
            tar.addfile(member, io.BytesIO(content))
        bins = self.root / 'bin'
        bins.mkdir()
        cygpath = bins / 'cygpath'
        cygpath.write_text(r'''#!/usr/bin/env python3
import os, sys
assert sys.argv[1] == '-u'
assert sys.argv[2].startswith('D:'), 'must translate the original native drive path'
if os.environ.get('CYGPATH_EXIT'): sys.exit(int(os.environ['CYGPATH_EXIT']))
print(os.environ['TEST_ARCHIVE'] if sys.argv[2].endswith('.tar.gz') else os.environ['TEST_DESTINATION'])
''')
        cygpath.chmod(0o755)
        self.env = {**os.environ, 'PATH': f'{bins}:{os.environ["PATH"]}',
                    'TEST_ARCHIVE': str(self.archive), 'TEST_DESTINATION': str(self.destination)}

    def run_unpack(self, os_name, **env):
        archive, destination = ((r'D:\temp\fixtures.tar.gz', r'D:\workspace') if os_name == 'Windows'
                                else (str(self.archive), str(self.destination)))
        return subprocess.run(['bash', str(ROOT / 'scripts/unpack-fixtures.sh'), archive, destination],
                              env={**self.env, 'RUNNER_OS': os_name, **env}, text=True, capture_output=True, timeout=10)

    def test_linux_archive_extracts_with_executable_permissions(self):
        result = self.run_unpack('Linux')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        binary = self.destination / 'fixtures/bin/ck'
        self.assertEqual(binary.read_bytes(), b'#!/bin/sh\nexit 0\n')
        self.assertTrue(os.access(binary, os.X_OK))

    def test_windows_drive_paths_are_converted_before_tar(self):
        result = self.run_unpack('Windows')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue((self.destination / 'fixtures/bin/ck').exists())

    def test_truncated_gzip_is_rejected_before_extraction(self):
        self.archive.write_bytes(self.archive.read_bytes()[:-8])
        result = self.run_unpack('Linux')
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertEqual(result.stdout, '')
        self.assertEqual(result.stderr, f'unpack-fixtures: invalid gzip archive: {self.archive}\n')
        self.assertEqual(list(self.destination.iterdir()), [])

    def test_path_conversion_failure_refuses_without_extraction(self):
        result = self.run_unpack('Windows', CYGPATH_EXIT='17')
        self.assertEqual(result.returncode, 17, result.stdout + result.stderr)
        self.assertFalse((self.destination / 'fixtures/bin/ck').exists())


if __name__ == '__main__':
    unittest.main(verbosity=2)
