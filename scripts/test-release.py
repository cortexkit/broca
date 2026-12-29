#!/usr/bin/env python3
"""Exercise the public operator preflight against a scratch bare origin and offline tools."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[1]
VERSION = '1.2.3'
TAG = f'v{VERSION}'
FLOOR = '2.3.4'
NOTES = f'.cortexkit/release-notes/{TAG}.md'


class Release(unittest.TestCase):
    def setUp(self):
        scratch = ROOT / 'target/scratch'
        scratch.mkdir(parents=True, exist_ok=True)
        tmp = tempfile.TemporaryDirectory(prefix='release-preflight-', dir=scratch)
        self.addCleanup(tmp.cleanup)
        parent = Path(tmp.name)
        self.repo = parent / 'broca'
        self.repo.mkdir()
        self.git('init', '-q', '-b', 'master')
        self.git('config', 'user.email', 'test@example.invalid')
        self.git('config', 'user.name', 'Release test')
        for name in ('scripts/release.sh', 'scripts/ci-status.sh', 'scripts/release-ci-gate.sh',
                     'scripts/lib/exit-guard.sh', 'scripts/lib/operator-gh.sh', 'scripts/release/release.py',
                     'docs/module/broca.md'):
            self.repo.joinpath(name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / name, self.repo / name)
        self.repo.joinpath('.gitignore').write_text('/target/\n')
        self.repo.joinpath('Cargo.toml').write_text(f'[workspace.package]\nversion = "{VERSION}"\n')
        package = self.repo / 'crates/broca-module-serve/Cargo.toml'
        package.parent.mkdir(parents=True)
        package.write_text('[package]\nversion.workspace = true\n')
        self.repo.joinpath(NOTES).parent.mkdir(parents=True)
        self.repo.joinpath(NOTES).write_text('Release notes.\n')
        self.manifest = json.loads((ROOT / 'release-manifest.json').read_text())
        self.write_floor(FLOOR)
        origin = parent / 'origin.git'
        subprocess.run(['git', 'init', '-q', '--bare', str(origin)], check=True)
        self.git('remote', 'add', 'origin', str(origin))
        self.land()
        core = parent / 'fixture.zip'
        with zipfile.ZipFile(core, 'w') as archive:
            archive.writestr('ck-subc', b'fixture-daemon')
        self.packages = parent / 'packages'
        self.packages.mkdir()
        self.packages.joinpath('build-run.txt').write_text('77\n')
        for binary in ('ck-broca', 'broca-session'):
            for platform in ('darwin-arm64', 'darwin-x64', 'linux-x64', 'linux-arm64', 'windows-x64', 'windows-arm64'):
                package = self.packages / f'{binary}-{platform}.zip'
                package.write_bytes(package.name.encode())
                digest = hashlib.sha256(package.read_bytes()).hexdigest()
                package.with_name(package.name + '.sha256').write_text(f'{digest}  {package.name}\n')
        self.events = parent / 'events'
        bins = parent / 'bin'
        bins.mkdir()
        self.stub(bins / 'gh', '''
if args[:4] == ['api', '--paginate', '--slurp', 'repos/cortexkit/broca/releases?per_page=100']:
    print(os.environ.get('RELEASES', '[[]]'))
elif args == ['api', '--paginate', '--slurp', 'repos/cortexkit/subconscious/releases?per_page=100']:
    print(os.environ['CORES'])
elif args == ['api', 'repos/cortexkit/broca/actions/runs/77']:
    print(json.dumps({'id': 77, 'head_sha': os.environ.get('BUILD_SHA', os.environ['EXPECT_SHA']),
                      'event': 'workflow_dispatch', 'status': 'completed', 'conclusion': 'success',
                      'path': '.github/workflows/release-rehearsal.yml'}))
elif args[:2] == ['run', 'list']:
    assert os.environ['GH_REPO'] == 'cortexkit/broca'
    assert args[args.index('--commit') + 1] == os.environ['EXPECT_SHA']
    assert 'event' in args[args.index('--json') + 1].split(',')
    run = {'name': 'CI', 'databaseId': 1, 'headSha': os.environ['EXPECT_SHA'],
           'status': 'completed', 'conclusion': os.environ.get('CI_CONCLUSION', 'success'), 'event': 'push'}
    runs = [run, dict(run, event='schedule', conclusion='failure'),
            dict(run, name='Oldest macOS', databaseId=4, conclusion='success'),
            dict(run, name='Unrelated workflow', databaseId=3, conclusion='failure')]
    if not os.getenv('WINDOWS_MISSING'):
        runs.append(dict(run, name='Windows native release suites', databaseId=2,
                         status=os.getenv('WINDOWS_STATUS', 'completed'),
                         conclusion=os.getenv('WINDOWS_CONCLUSION', 'success'),
                         event=os.getenv('WINDOWS_EVENT', 'push')))
    print(json.dumps(runs))
elif args[:2] == ['run', 'view']:
    assert os.environ['GH_REPO'] == 'cortexkit/broca'
    if args[2:] == ['4', '--json', 'jobs']:
        print(json.dumps({'jobs': [
            {'name': f'{system} ({suite})', 'status': 'completed', 'conclusion': 'success'}
            for system in ['macOS 15', 'macOS 15 Intel'] for suite in ['libraries', 'real service']
        ]}))
        sys.exit(0)
    assert args[2:] == ['2', '--json', 'jobs'], args
    jobs = [{'name': f'Native release suites ({arch})', 'status': 'completed', 'conclusion': 'success'}
            for arch in ['x64', 'arm64'] if arch != os.getenv('WINDOWS_MISSING_JOB')]
    for job in jobs:
        if job['name'] == 'Native release suites (arm64)':
            job['conclusion'] = os.getenv('WINDOWS_ARM64_CONCLUSION', 'success')
    print(json.dumps({'jobs': jobs}))
else:
    sys.exit(f'unexpected GitHub command during dry run: {args}')
''')
        self.stub(bins / 'curl', '''
source, output = args[-3], pathlib.Path(args[-1])
assert args[-2] == '-o', args
assert re.fullmatch(r'https://github.com/cortexkit/subconscious/releases/download/subc-core-v2\\.4\\.0/'
                    r'ck-subc-(darwin|linux)-(arm64|x64)\\.zip(\\.sha256)?', source), source
payload = pathlib.Path(os.environ['CORE_ZIP']).read_bytes()
if source.endswith('.sha256'):
    digest = '0' * 64 if os.environ.get('BAD_CORE') else hashlib.sha256(payload).hexdigest()
    output.write_text(f'{digest}  {output.name.removesuffix(".sha256")}\\n')
else:
    output.write_bytes(payload)
''')
        self.stub(bins / 'cargo', '''
if args[0] == 'check':
    assert args[1:-1] == ['--locked', '-p', 'broca-module-serve', '--bin'], args
    assert args[-1] in ['ck-broca', 'broca-session']
else:
    assert args == ['nextest', 'run', '--locked', '-p', 'broca-module-serve', '--no-tests=fail',
                    '-E', 'binary(it) & test(seal_line_is_filterable_e2e::)'], args
    binary = pathlib.Path(os.environ['SUBC_CORE_BIN'])
    assert binary.read_bytes() == b'fixture-daemon' and os.access(binary, os.X_OK)
    assert os.environ['BROCA_REQUIRE_SUBC'] == '1'
    sys.exit(int(os.environ.get('NEXT_EXIT', '0')))
''')
        self.env = {**os.environ, 'PATH': f'{bins}:{os.environ["PATH"]}', 'EVENTS': str(self.events),
                    'CORE_ZIP': str(core), 'OPERATOR_GH_FALLBACK_PATHS': '',
                    # The minimum itself, 2.3.4, never became a public release.
                    'CORES': json.dumps([[{'tag_name': f'subc-core-v{version}', 'draft': draft, 'prerelease': early}
                                          for version, draft, early in (
                                              ('2.10.0', False, False), ('2.3.9', True, False), ('2.3.8', False, True),
                                              ('2.3.3', False, False))],
                                         [{'tag_name': 'subc-core-v2.4.0', 'draft': False, 'prerelease': False},
                                          {'tag_name': 'v2.3.5', 'draft': False, 'prerelease': False}]]),
                    # Later-release case by default: one earlier public release exists.
                    'RELEASES': json.dumps([[{'tag_name': 'v1.2.2', 'draft': False, 'prerelease': False}]])}

    def stub(self, path, body):
        path.write_text('''#!/usr/bin/env python3
import hashlib, json, os, pathlib, re, sys
args = sys.argv[1:]
with open(os.environ['EVENTS'], 'a') as log:
    log.write(json.dumps([pathlib.Path(sys.argv[0]).name, args]) + '\\n')
''' + body)
        path.chmod(0o755)

    def git(self, *args):
        return subprocess.run(['git', *args], cwd=self.repo, text=True, capture_output=True, check=True).stdout.strip()

    def land(self, *, tag=True):
        self.git('add', '-A')
        self.git('commit', '-qm', 'landed version')
        self.git('push', '-q', 'origin', 'master')
        if tag:
            self.git('tag', '-fa', TAG, '-m', 'deploy tag')
            self.git('push', '-qf', 'origin', f'refs/tags/{TAG}')
        self.sha = self.git('rev-parse', 'HEAD')

    def write_floor(self, floor):
        self.repo.joinpath('release-manifest.json').write_text(json.dumps({**self.manifest, 'requires_core': floor}))

    def release(self, version=VERSION, **env):
        return subprocess.run(['bash', 'scripts/release.sh', version, str(self.packages), '--dry-run'], cwd=self.repo,
                              env={**self.env, 'EXPECT_SHA': self.sha, **env}, text=True, capture_output=True, timeout=15)

    def assert_refused(self, run, reason):
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn(reason, run.stdout + run.stderr)

    def commands(self, name):
        rows = self.events.read_text().splitlines() if self.events.exists() else []
        return [args for executable, args in map(json.loads, rows) if executable == name]

    def test_dry_run_checks_two_separate_bins_and_tests_core_without_changing_refs(self):
        local = self.git('show-ref')
        remote = self.git('ls-remote', 'origin')
        run = self.release()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('dry run passed', run.stdout)
        self.assertEqual([command[-1] for command in self.commands('cargo')[:2]], ['ck-broca', 'broca-session'])
        self.assertEqual(self.commands('cargo')[2][:2], ['nextest', 'run'])
        self.assertEqual(len(self.commands('curl')), 2)
        self.assertEqual(self.git('status', '--porcelain'), '')
        self.assertEqual(self.git('show-ref'), local)
        self.assertEqual(self.git('ls-remote', 'origin'), remote)
        self.assertFalse(list(self.repo.glob('target/scratch/public-release.*')))

    def test_packages_that_are_not_from_a_rehearsal_of_the_commit_refuse_before_download(self):
        self.assert_refused(self.release(BUILD_SHA='b' * 40), 'not a successful rehearsal')
        package = self.packages / 'ck-broca-linux-x64.zip'
        package.write_bytes(b'changed since the build')
        self.assert_refused(self.release(), 'ck-broca-linux-x64.zip checksum mismatch')
        package.unlink()
        self.assert_refused(self.release(), 'ck-broca-linux-x64.zip')
        for text in ('', 'latest\n'):
            self.packages.joinpath('build-run.txt').write_text(text)
            self.assert_refused(self.release(), 'must hold only a run number')
        self.packages.joinpath('build-run.txt').unlink()
        self.assert_refused(self.release(), 'no build-run.txt')
        self.assertEqual(self.commands('curl'), [])

    def test_a_minimum_newer_than_every_public_core_refuses_before_download(self):
        cores = json.dumps([[{'tag_name': 'subc-core-v2.3.3', 'draft': False, 'prerelease': False}]])
        self.assert_refused(self.release(CORES=cores), 'no public core release is 2.3.4 or newer')
        self.assertEqual(self.commands('curl'), [])

    def test_dirty_checkout_refuses_before_download(self):
        self.repo.joinpath(NOTES).write_text('dirty')
        self.assert_refused(self.release(), 'checkout is dirty')
        self.assertEqual(self.commands('curl'), [])

    def test_other_branch_refuses(self):
        self.git('switch', '-qc', 'dev')
        self.assert_refused(self.release(), 'checkout must be on master')

    def test_unlanded_commit_refuses(self):
        self.git('commit', '-qm', 'unmerged', '--allow-empty')
        self.assert_refused(self.release(), 'freshly fetched origin/master')

    def test_wrong_tag_commit_refuses(self):
        self.repo.joinpath(NOTES).write_text(self.repo.joinpath(NOTES).read_text() + '\nMore notes.\n')
        self.land(tag=False)
        self.assert_refused(self.release(), 'does not name master commit')

    def test_local_tag_cannot_stand_in_for_missing_remote_tag(self):
        self.git('push', '-q', 'origin', '--delete', TAG)
        self.assert_refused(self.release(), 'does not exist on origin')

    def test_version_mismatch_refuses(self):
        self.assert_refused(self.release('1.2.4'), 'version is 1.2.3, not 1.2.4')

    def test_placeholder_floor_refuses_before_download(self):
        self.write_floor('SET_PUBLIC_CORE_VERSION_BEFORE_RELEASE')
        self.land()
        self.assert_refused(self.release(), 'requires_core')
        self.assertEqual(self.commands('curl'), [])

    def test_existing_draft_published_or_newer_release_refuses(self):
        for tag, draft, reason in [(TAG, True, 'already exists (draft)'), (TAG, False, 'already exists (published)'),
                                   ('v1.3.0', False, 'must be newer')]:
            with self.subTest(tag=tag, draft=draft):
                releases = [[], [{'tag_name': tag, 'draft': draft}]]
                self.assert_refused(self.release(RELEASES=json.dumps(releases)), reason)
        self.assertEqual(self.commands('curl'), [])

    def test_first_release_with_a_notes_file_is_refused(self):
        self.assert_refused(self.release(RELEASES='[[]]'), 'must not exist for the first public release')
        self.assertEqual(self.commands('curl'), [])

    def test_first_release_without_a_notes_file_passes(self):
        self.repo.joinpath(NOTES).unlink()
        self.land()
        run = self.release(RELEASES='[[]]')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('dry run passed', run.stdout)

    def test_later_release_without_a_notes_file_is_refused(self):
        self.repo.joinpath(NOTES).unlink()
        self.land()
        self.assert_refused(self.release(), 'missing or empty release notes')
        self.assertEqual(self.commands('curl'), [])

    def test_drafts_and_prereleases_do_not_count_as_published(self):
        releases = json.dumps([[
            {'tag_name': 'v1.2.0', 'draft': True, 'prerelease': False},
            {'tag_name': 'v1.2.1', 'draft': False, 'prerelease': True},
        ]])
        self.assert_refused(self.release(RELEASES=releases), 'must not exist for the first public release')
        self.repo.joinpath(NOTES).unlink()
        self.land()
        run = self.release(RELEASES=releases)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('dry run passed', run.stdout)

    def test_later_release_uncommitted_notes_are_refused_even_when_ignored(self):
        self.git('rm', '-q', '--cached', NOTES)
        self.repo.joinpath('.gitignore').write_text('/target/\n.cortexkit/release-notes/\n')
        self.repo.joinpath(NOTES).write_text('Uncommitted notes.\n')
        self.land()
        self.assert_refused(self.release(), f'{NOTES} must be committed')
        self.assertEqual(self.commands('curl'), [])

    def test_failed_ci_refuses_before_download(self):
        self.assert_refused(self.release(CI_CONCLUSION='failure'), 'not concluded success')
        self.assertEqual(self.commands('curl'), [])

    def assert_windows_refused(self, reason, **env):
        run = self.release(**env)
        self.assert_refused(run, 'Windows native release suites')
        self.assertIn(reason, run.stdout + run.stderr)
        self.assertEqual(self.commands('curl'), [])

    def test_failed_windows_native_workflow_refuses_before_download(self):
        self.assert_windows_refused('failure', WINDOWS_CONCLUSION='failure')

    def test_cancelled_windows_native_workflow_refuses_before_download(self):
        self.assert_windows_refused('cancelled', WINDOWS_CONCLUSION='cancelled')

    def test_running_windows_native_workflow_refuses_before_download(self):
        self.assert_windows_refused('in_progress', WINDOWS_STATUS='in_progress', WINDOWS_CONCLUSION='')

    def test_missing_windows_native_push_workflow_refuses_before_download(self):
        for env in ({'WINDOWS_MISSING': '1'}, {'WINDOWS_EVENT': 'pull_request'}):
            with self.subTest(env=env):
                self.assert_windows_refused('missing required workflows', **env)

    def test_green_workflow_without_both_successful_windows_native_jobs_refuses(self):
        self.assert_windows_refused('Native release suites (x64)', WINDOWS_MISSING_JOB='x64')
        self.assert_windows_refused('Native release suites (arm64)', WINDOWS_ARM64_CONCLUSION='skipped')

    def test_both_successful_windows_native_jobs_pass(self):
        run = self.release()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('dry run passed', run.stdout)
        self.assertIn(['run', 'view', '2', '--json', 'jobs'], self.commands('gh'))
        self.assertIn(['run', 'view', '4', '--json', 'jobs'], self.commands('gh'))

    def test_bad_core_checksum_refuses_before_cargo(self):
        self.assert_refused(self.release(BAD_CORE='1'), 'checksum mismatch')
        self.assertEqual(self.commands('cargo'), [])

    def test_daemon_test_failure_is_not_a_successful_dry_run(self):
        run = self.release(NEXT_EXIT='17')
        self.assertEqual(run.returncode, 17, run.stdout + run.stderr)
        self.assertNotIn('dry run passed', run.stdout)


if __name__ == '__main__':
    unittest.main(verbosity=2)
