#!/usr/bin/env python3
"""Check the workflow gate graph and exercise its helpers with no GitHub or Apple calls."""
import importlib.util
import io
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import unittest
import urllib.request
from unittest import mock
import zipfile

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / '.github/workflows'
RELEASE_BUILD = './.github/workflows/release-build.yml'
VERSION = '1.2.3'
TAG = f'v{VERSION}'
DOCS_URL = 'https://docs.cortexkit.io/modules/broca/'
# A published (non-draft, non-prerelease) release older than VERSION.
EARLIER_RELEASE = {'tag_name': 'v1.2.2', 'draft': False, 'prerelease': False}
TARGETS = {
    'darwin-arm64': 'aarch64-apple-darwin',
    'darwin-x64': 'x86_64-apple-darwin',
    'linux-x64': 'x86_64-unknown-linux-gnu',
    'linux-arm64': 'aarch64-unknown-linux-gnu',
    'windows-x64': 'x86_64-pc-windows-msvc',
    'windows-arm64': 'aarch64-pc-windows-msvc',
}
TARGET_RUSTFLAGS = {
    'darwin-arm64': 'CARGO_TARGET_AARCH64_APPLE_DARWIN_RUSTFLAGS',
    'darwin-x64': 'CARGO_TARGET_X86_64_APPLE_DARWIN_RUSTFLAGS',
    'linux-x64': 'CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS',
    'linux-arm64': 'CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS',
    'windows-x64': 'CARGO_TARGET_X86_64_PC_WINDOWS_MSVC_RUSTFLAGS',
    'windows-arm64': 'CARGO_TARGET_AARCH64_PC_WINDOWS_MSVC_RUSTFLAGS',
}
STATIC_CRT = '-Ctarget-feature=+crt-static'
SECRETS = {
    'DEVELOPER_ID_APPLICATION_CERTIFICATE_BASE64',
    'DEVELOPER_ID_APPLICATION_CERTIFICATE_PASSWORD',
    'APP_STORE_CONNECT_API_KEY',
    'APP_STORE_CONNECT_API_KEY_ID',
    'APP_STORE_CONNECT_API_ISSUER_ID',
}
SIGNING_SECRETS = {name: '${{ secrets.' + name + ' }}' for name in SECRETS}
MODULE_PAGE = 'module-broca.md'
# The first paragraph of the fixture docs page has two sentences; only the first belongs
# in the release text.
PAGE_FIRST_SENTENCE = 'The Model Runner connects your Fonsos to AI models.'
FIXTURE_PAGE = f'# Model Runner\n\n{PAGE_FIRST_SENTENCE} It keeps a log of each session.\n'
SHARED_TEXT = (
    f'{PAGE_FIRST_SENTENCE}\n'
    '\n'
    "CortexKit installs this for you: run `ck setup`, or `ck upgrade` if you already have it. "
    "You don't need to download the files below.\n"
    '\n'
    'This is an alpha version. It needs CortexKit 2.3.4 or newer.\n'
    '\n'
    f'[What it does and how to set it up]({DOCS_URL})\n'
)
BINARIES = ('ck-broca', 'broca-session')
NOTICES = 'THIRD-PARTY-NOTICES.md'
NOTICES_ACTION = ('cortexkit/commons/.github/actions/third-party-notices'
                  '@2821cae466d14a7bd470215ab79b33406ec1bfd3')
APP_ACTION = 'cortexkit/commons/.github/actions/macos-module-app'
APP_ARCHIVE = 'ck-broca-darwin-arm64.zip'
INTEL_APP = 'ck-broca-darwin-x64.zip'
APP_ARCHIVES = (APP_ARCHIVE, INTEL_APP)
APP_EXECUTABLE = 'Model Runner.app/Contents/MacOS/ck-broca'
APP_NOTICES = 'Model Runner.app/Contents/Resources/THIRD-PARTY-NOTICES.md'
APP_TICKET = 'Model Runner.app/Contents/CodeResources'
RELEASE_TEXT_ACTION = ('cortexkit/commons/.github/actions/release-text'
                       '@fb38d47a94ec9b57926f247efc2aab981f929244')
RELEASE_TEXT_WITH = {
    'module-id': 'broca',
    'module-name': 'Broca',
    'version': '${{ inputs.version }}',
    'page': 'docs/module/broca.md',
    'manifest': 'release-manifest.json',
    'changes': '.cortexkit/release-notes/v${{ inputs.version }}.md',
    'first-version': '${{ steps.check.outputs.first-version }}',
    'check-docs': 'false',
}


def executable_name(binary, platform):
    return binary + ('.exe' if platform.startswith('windows-') else '')


def app_entries(program='signed ck-broca', notices='Fixture notices for ck-broca.\n'):
    # These are ZIP member names, not values imported from the verifier under test.
    return [
        ('Model Runner.app/', ''),
        ('Model Runner.app/Contents/MacOS/', ''),
        (APP_EXECUTABLE, program),
        ('Model Runner.app/Contents/Info.plist', 'bundle metadata'),
        ('Model Runner.app/Contents/Resources/CortexKit.icns', 'icon'),
        (APP_NOTICES, notices),
        ('Model Runner.app/Contents/_CodeSignature/CodeResources', 'signature'),
        (APP_TICKET, 'notarization ticket'),
    ]


def uploads_packages(step):
    """Whether the step hands over the finished packages, not the debug symbols for our own Macs."""
    return (step.get('uses', '').startswith('actions/upload-artifact@')
            and step['with']['name'].startswith('release-'))


class Workflow(unittest.TestCase):
    @staticmethod
    def workflow(name):
        return yaml.load((WORKFLOWS / name).read_text(), Loader=yaml.BaseLoader)

    def assert_version_input(self, workflow, trigger):
        self.assertEqual(set(workflow['on']), {trigger})
        version = workflow['on'][trigger]['inputs']['version']
        self.assertEqual(version['required'], 'true')
        self.assertEqual(version['type'], 'string')

    def assert_build_call(self, job, prerequisite):
        self.assertEqual(job, {
            'needs': prerequisite,
            # The check on macOS 15 downloads the package that the same run has built.
            'permissions': {'contents': 'read', 'actions': 'read'},
            'uses': RELEASE_BUILD,
            'with': {'version': '${{ inputs.version }}'},
            'secrets': SIGNING_SECRETS,
        })

    def test_dispatch_only_and_publish_depends_on_verified_draft(self):
        workflow = self.workflow('release.yml')
        self.assert_version_input(workflow, 'workflow_dispatch')
        jobs = workflow['jobs']
        self.assertEqual(jobs['verify']['needs'], 'gate')
        self.assertEqual(jobs['draft']['needs'], 'verify')
        self.assertEqual(jobs['verify-assets']['needs'], 'draft')
        self.assertEqual(set(jobs['publish']['needs']), {'draft', 'verify-assets'})
        for name, mode, condition in [('draft', 'draft', None), ('verify-assets', 'verify', None),
                                      ('publish', 'publish', '${{ inputs.publish }}'),
                                      ('publish', 'trial', '${{ !inputs.publish }}')]:
            job = jobs[name]
            self.assertNotIn('if', job, 'a failed dependency must block this job')
            steps = [step for step in job['steps'] if f'github-assets.sh {mode}' in step.get('run', '')]
            self.assertEqual(len(steps), 1)
            self.assertNotIn('continue-on-error', steps[0])
            self.assertEqual(steps[0].get('if'), condition)

    def test_a_release_publishes_the_tested_packages_and_builds_none(self):
        workflow = self.workflow('release.yml')
        inputs = workflow['on']['workflow_dispatch']['inputs']
        self.assertEqual({name: row['required'] for name, row in inputs.items()},
                         {'version': 'true', 'build_run': 'true', 'packages': 'true', 'publish': 'false'})
        self.assertEqual((inputs['publish']['type'], inputs['publish']['default']), ('boolean', 'false'))
        jobs = workflow['jobs']
        self.assertEqual(set(jobs), {'gate', 'verify', 'draft', 'verify-assets', 'publish'})
        for job in jobs.values():
            self.assertNotIn('uses', job)
        run, = [step for step in jobs['verify']['steps'] if 'check-build-run' in step.get('run', '')]
        self.assertEqual(run['env']['BUILD_RUN'], '${{ inputs.build_run }}')
        self.assertIn('check-build-run "$GITHUB_SHA"', run['run'])
        steps = jobs['verify-assets']['steps']
        download, = [i for i, step in enumerate(steps) if 'download-ci-artifact.py' in step.get('run', '')]
        self.assertIn('--run "$BUILD_RUN"', steps[download]['run'])
        self.assertEqual(steps[download]['env']['BUILD_RUN'], '${{ inputs.build_run }}')
        check, = [i for i, step in enumerate(steps) if 'check-packages' in step.get('run', '')]
        upload, = [i for i, step in enumerate(steps) if 'github-assets.sh verify' in step.get('run', '')]
        self.assertLess(download, check)
        self.assertLess(check, upload)
        self.assertEqual(steps[check]['run'],
                         'python3 scripts/release/release.py check-packages assets "$PACKAGES"')
        self.assertEqual(steps[check]['env'], {'PACKAGES': '${{ inputs.packages }}'})
        for step in (run, steps[download], steps[check]):
            self.assertNotIn('if', step)
            self.assertNotIn('continue-on-error', step)

    def test_shared_build_targets_and_macos_signing(self):
        workflow = self.workflow(Path(RELEASE_BUILD).name)
        self.assert_version_input(workflow, 'workflow_call')
        self.assertEqual(workflow['on']['workflow_call']['secrets'], {
            name: {'required': 'true'} for name in SECRETS
        })
        self.assertEqual(set(workflow['jobs']), {'build', 'starts-on-macos-15'})
        build = workflow['jobs']['build']
        self.assertNotIn('needs', build)
        matrix = build['strategy']['matrix']
        self.assertEqual(set(matrix), {'include'})
        self.assertCountEqual([(row['platform'], row['target']) for row in matrix['include']], TARGETS.items())
        self.assertCountEqual([(row['platform'], row['runner'], row['symbols'])
                               for row in matrix['include'] if row['platform'].startswith('darwin-')],
                              [('darwin-arm64', 'macos-latest', 'mac-release-pack'),
                               ('darwin-x64', 'macos-latest', 'mac-release-pack-x64')])

    def test_a_release_needs_its_package_to_start_on_the_oldest_macos(self):
        job = self.workflow(Path(RELEASE_BUILD).name)['jobs']['starts-on-macos-15']
        self.assertEqual((job['needs'], job['runs-on']), ('build', '${{ matrix.runner }}'))
        self.assertEqual(job['strategy']['matrix'], {'include': [
            {'platform': 'darwin-arm64', 'runner': 'macos-15'},
            {'platform': 'darwin-x64', 'runner': 'macos-15-intel'},
        ]})
        self.assertNotIn('if', job)
        self.assertNotIn('continue-on-error', job)
        download, start = job['steps'][-2:]
        self.assertIn('download-ci-artifact.py "release-${{ matrix.platform }}" "$RUNNER_TEMP/package"', download['run'])
        self.assertEqual(start['run'],
                         'bash scripts/release/start-macos-package.sh "$RUNNER_TEMP/package" "$VERSION" "$PLATFORM"')
        self.assertEqual(start['env'], {'VERSION': '${{ inputs.version }}', 'PLATFORM': '${{ matrix.platform }}'})
        for step in (download, start):
            self.assertNotIn('if', step)
            self.assertNotIn('continue-on-error', step)

    def test_macos_programs_are_stripped_before_they_are_signed_and_their_symbols_kept(self):
        steps = self.workflow(Path(RELEASE_BUILD).name)['jobs']['build']['steps']
        runs = [step.get('run', '') for step in steps]
        built = runs.index('bash scripts/release/build-binaries.sh')
        packed = runs.index('bash scripts/lib/mac-pack.sh "target/$TARGET/release" target/mac-release.tar.xz')
        kept, = [i for i, step in enumerate(steps) if step.get('with', {}).get('name') == '${{ matrix.symbols }}']
        signed = [i for i, step in enumerate(steps) if 'macos-module-app' in step.get('uses', '')][0]
        self.assertEqual(sorted([built, packed, kept, signed]), [built, packed, kept, signed])
        for i in (packed, kept):
            self.assertEqual(steps[i]['if'], "runner.os == 'macOS'")
        self.assertEqual(steps[kept]['with']['path'], 'target/mac-release.tar.xz')

    def test_macos_packages_and_checks_the_app_and_signs_the_helper_separately(self):
        steps = self.workflow(Path(RELEASE_BUILD).name)['jobs']['build']['steps']
        prepare, session, cleanup = [i for i, step in enumerate(steps)
                                     if 'macos-sign-notarize.sh' in step.get('run', '')]
        make, check = [i for i, step in enumerate(steps) if 'macos-module-app' in step.get('uses', '')]
        upload, = [i for i, step in enumerate(steps) if uploads_packages(step)]
        self.assertEqual(sorted([prepare, make, check, session, cleanup, upload]),
                         [prepare, make, check, session, cleanup, upload])
        for i in (prepare, make, check, session):
            self.assertEqual(steps[i]['if'], "runner.os == 'macOS'")
            self.assertNotIn('continue-on-error', steps[i])
        credentials = '${{ steps.macos_credentials.outputs.directory }}'
        identity = '${{ steps.macos_credentials.outputs.identity }}'
        self.assertEqual(steps[prepare]['id'], 'macos_credentials')
        self.assertEqual(steps[prepare]['env'], SIGNING_SECRETS)
        self.assertEqual(steps[prepare]['run'], 'bash scripts/release/macos-sign-notarize.sh prepare')
        self.assertEqual(steps[make]['id'], 'macos_app')
        shared = {'module-id': 'broca', 'version': '${{ inputs.version }}',
                  'notices': f'target/notices/ck-broca/{NOTICES}'}
        action, pin = steps[make]['uses'].split('@')
        self.assertEqual(action, APP_ACTION)
        self.assertRegex(pin, r'^[0-9a-f]{40}$')
        self.assertEqual(steps[make]['with'], {
            **shared, 'program': 'target/${{ matrix.target }}/release/ck-broca', 'output': 'dist',
            'identity': identity, 'api-key-path': credentials + '/notary.p8',
            'api-key-id': SIGNING_SECRETS['APP_STORE_CONNECT_API_KEY_ID'],
            'api-issuer-id': SIGNING_SECRETS['APP_STORE_CONNECT_API_ISSUER_ID'],
        })
        self.assertEqual(steps[check]['uses'], steps[make]['uses'])
        self.assertEqual(steps[check]['with'], {
            **shared, 'mode': 'check', 'archive': '${{ steps.macos_app.outputs.archive }}',
            'team-id': '5R5846NBPW', 'notarized': 'true',
        })
        self.assertEqual(steps[session]['run'], 'bash scripts/release/macos-sign-notarize.sh session '
                         '"target/$TARGET/release" dist "$PLATFORM" "$VERSION" '
                         f'target/notices/broca-session/{NOTICES}')
        self.assertEqual(steps[session]['env'], {
            'CREDENTIALS_DIR': credentials, 'SIGNING_IDENTITY': identity,
            **{name: SIGNING_SECRETS[name] for name in ('APP_STORE_CONNECT_API_KEY_ID',
                                                       'APP_STORE_CONNECT_API_ISSUER_ID')},
        })
        self.assertEqual(steps[cleanup]['if'],
                         "always() && runner.os == 'macOS' && steps.macos_credentials.outputs.directory != ''")
        self.assertEqual(steps[cleanup]['env'], {'CREDENTIALS_DIR': credentials})
        self.assertEqual(steps[cleanup]['run'], 'bash scripts/release/macos-sign-notarize.sh cleanup')
        self.assertEqual(steps[upload]['with']['path'].splitlines(), ['dist/*.zip', 'dist/*.zip.sha256'])

    def test_notices_are_generated_before_packaging_and_checked_before_upload(self):
        steps = self.workflow(Path(RELEASE_BUILD).name)['jobs']['build']['steps']

        def position(match):
            found, = [i for i, step in enumerate(steps) if match(step)]
            return found

        compiled = position(lambda step: 'build-binaries.sh' in step.get('run', ''))
        packaging = [position(lambda step: step.get('id') == 'macos_app'),
                     position(lambda step: 'macos-sign-notarize.sh session' in step.get('run', '')),
                     position(lambda step: '7z a -tzip' in step.get('run', ''))]
        upload = position(uploads_packages)
        notices = [i for i, step in enumerate(steps) if 'third-party-notices' in step.get('uses', '')]
        generate = [i for i in notices if compiled < i < min(packaging)]
        check = [i for i in notices if max(packaging) < i < upload]
        self.assertEqual(notices, generate + check)
        for positions, inputs in (
                (generate, lambda binary: {'output': f'target/notices/{binary}/{NOTICES}'}),
                (check, lambda binary: {'mode': 'check',
                                        'archive': 'dist/' + binary + '-${{ matrix.platform }}.zip'})):
            self.assertEqual([steps[i]['with'] for i in positions], [{
                'manifest-paths': 'crates/broca-module-serve/Cargo.toml',
                'target': "${{ matrix.target }}${{ runner.os == 'Linux' && '.2.28' || '' }}",
                'linker': "${{ runner.os == 'Linux' && 'zig' || '' }}",
                'repository': 'https://github.com/cortexkit/broca',
                'program-name': binary,
                **inputs(binary),
            } for binary in BINARIES])
        for i in notices:
            self.assertEqual(steps[i]['uses'], NOTICES_ACTION)
        self.assertEqual(steps[check[0]]['if'], "runner.os != 'macOS'")
        for i in (*generate, check[1]):
            self.assertNotIn('if', steps[i])

    def test_notices_components_are_tracked_at_the_exact_path_the_action_reads(self):
        # A case-insensitive disk finds the file under any spelling of the folder, so ask Git
        # which spelling a Linux checkout will have.
        tracked = subprocess.run(['git', 'ls-files', '-z'], cwd=ROOT, text=True, capture_output=True,
                                 check=True, timeout=20).stdout.split('\0')
        self.assertIn('licenses/components.json', tracked)
        self.assertEqual({name.split('/')[0] for name in tracked if name.lower().startswith('licenses/')},
                         {'licenses'})
        self.assertIsInstance(json.loads((ROOT / 'licenses/components.json').read_text()), list)

    def test_windows_gets_a_short_cargo_home_after_the_toolchain_and_before_the_build(self):
        steps = self.workflow(Path(RELEASE_BUILD).name)['jobs']['build']['steps']
        home, = [i for i, step in enumerate(steps) if 'CARGO_HOME' in step.get('run', '')]
        self.assertEqual(steps[home]['if'], "runner.os == 'Windows'")
        self.assertEqual(steps[home]['run'], 'echo \'CARGO_HOME=C:\\ckhome\' >> "$GITHUB_ENV"')
        # The toolchain step writes CARGO_HOME too, and the later value wins.
        toolchain, = [i for i, step in enumerate(steps)
                      if step.get('uses', '').startswith('dtolnay/rust-toolchain@')]
        compiled, = [i for i, step in enumerate(steps) if 'build-binaries.sh' in step.get('run', '')]
        self.assertLess(toolchain, home)
        self.assertLess(home, compiled)

    def test_every_platform_checks_its_finished_zips_for_folder_names_before_upload(self):
        steps = self.workflow(Path(RELEASE_BUILD).name)['jobs']['build']['steps']
        check, = [i for i, step in enumerate(steps) if 'check-paths' in step.get('run', '')]
        # No condition: a skipped platform would publish unchecked programs.
        self.assertEqual(set(steps[check]), {'name', 'run'})
        self.assertEqual(steps[check]['run'], 'python scripts/release/release.py check-paths '
                         '"dist/ck-broca-$PLATFORM.zip" "dist/broca-session-$PLATFORM.zip"')
        packaging = [i for i, step in enumerate(steps)
                     if step.get('id') == 'macos_app' or 'macos-sign-notarize.sh session' in step.get('run', '')
                     or '7z a -tzip' in step.get('run', '')]
        upload, = [i for i, step in enumerate(steps)
                   if uploads_packages(step)]
        self.assertLess(max(packaging), check)
        self.assertLess(check, upload)

    def test_every_platform_checks_that_the_finished_program_names_its_commit(self):
        steps = self.workflow(Path(RELEASE_BUILD).name)['jobs']['build']['steps']
        check, = [i for i, step in enumerate(steps) if 'check-commit' in step.get('run', '')]
        self.assertEqual(set(steps[check]), {'name', 'run'})
        self.assertEqual(steps[check]['run'], 'python scripts/release/release.py check-commit '
                         '"dist/ck-broca-$PLATFORM.zip" "$(git rev-parse HEAD)"')
        upload, = [i for i, step in enumerate(steps)
                   if uploads_packages(step)]
        self.assertLess(check, upload)

    def test_linux_uses_pinned_zigbuild_before_checking_glibc(self):
        build = self.workflow(Path(RELEASE_BUILD).name)['jobs']['build']
        linux = {row['platform']: row for row in build['strategy']['matrix']['include']
                 if row['platform'].startswith('linux-')}
        self.assertEqual({platform: (row['zig_sha256'], row['zigbuild_sha256'])
                          for platform, row in linux.items()}, {
            'linux-x64': ('02aa270f183da276e5b5920b1dac44a63f1a49e55050ebde3aecc9eb82f93239',
                          'c636e4f72b6f40a40ddf0414c8c6056f78b87eea3be0edf01f08d65fa028a373'),
            'linux-arm64': ('958ed7d1e00d0ea76590d27666efbf7a932281b3d7ba0c6b01b0ff26498f667f',
                            '5917d5416884cba0f23c2653016f7f2df2ec04e74eb6b259598fecc066f8c429'),
        })
        steps = build['steps']
        toolchain, = [step for step in steps if step.get('uses', '').startswith('dtolnay/rust-toolchain@')]
        self.assertNotIn('if', toolchain)
        self.assertEqual(toolchain['with']['targets'], '${{ matrix.target }}')
        install, = [step for step in steps if step.get('name') == 'Install Zig and cargo-zigbuild']
        self.assertEqual(install['if'], "runner.os == 'Linux'")
        self.assertEqual(install['env'], {
            'ZIG_VERSION': '0.15.2', 'CARGO_ZIGBUILD_VERSION': '0.23.0',
            'ZIG_SHA256': '${{ matrix.zig_sha256 }}',
            'CARGO_ZIGBUILD_SHA256': '${{ matrix.zigbuild_sha256 }}',
        })
        self.assertIn('$ZIG_SHA256  $zig.tar.xz', install['run'])
        self.assertIn('$CARGO_ZIGBUILD_SHA256  $zigbuild.tar.xz', install['run'])
        self.assertLess(install['run'].index('sha256sum --check'), install['run'].index('tar -xJf'))
        compile_step, = [step for step in steps if 'build-binaries.sh' in step.get('run', '')]
        self.assertEqual(compile_step['run'], 'bash scripts/release/build-binaries.sh')
        self.assertNotIn('if', compile_step)
        floor, = [step for step in steps if 'check-glibc-floor.sh' in step.get('run', '')]
        self.assertEqual(floor['if'], "runner.os == 'Linux'")
        self.assertEqual(floor['run'], 'bash scripts/release/check-glibc-floor.sh '
                         '"target/$TARGET/release/ck-broca" "target/$TARGET/release/broca-session"')
        package, = [step for step in steps if step.get('name') == 'Smoke-test and package Linux and Windows binaries']
        self.assertLess(steps.index(install), steps.index(compile_step))
        self.assertLess(steps.index(compile_step), steps.index(floor))
        self.assertLess(steps.index(floor), steps.index(package))

    def assert_release_text_steps(self, steps):
        shared = [i for i, step in enumerate(steps) if 'release-text' in step.get('uses', '')]
        self.assertEqual(len(shared), 1)
        index = shared[0]
        step = steps[index]
        self.assertEqual(step['uses'], RELEASE_TEXT_ACTION)
        # A branch or tag ref would float; only a full commit SHA pins the wording.
        self.assertRegex(step['uses'].split('@', 1)[1], r'^[0-9a-f]{40}$')
        self.assertEqual(step['id'], 'release-text')
        self.assertNotIn('if', step)
        self.assertNotIn('continue-on-error', step)
        self.assertEqual(step['with'], RELEASE_TEXT_WITH)

        check, = [i for i, s in enumerate(steps) if s.get('id') == 'check']
        self.assertLess(check, index)
        self.assertNotIn('if', steps[check])
        self.assertNotIn('continue-on-error', steps[check])
        self.assertEqual(steps[check]['env']['GH_TOKEN'], '${{ github.token }}')

        upload, = [i for i, s in enumerate(steps)
                   if s.get('uses', '').startswith('actions/upload-artifact@')
                   and s['with'].get('name') == 'release-text']
        self.assertLess(index, upload)
        self.assertEqual(steps[upload]['with'],
                         {'name': 'release-text', 'path': 'release-text/', 'if-no-files-found': 'error'})

    def test_release_text_uses_pinned_shared_step_and_its_outputs(self):
        jobs = self.workflow('release.yml')['jobs']
        draft_steps = jobs['draft']['steps']
        self.assert_release_text_steps(draft_steps)
        check, = [i for i, step in enumerate(draft_steps) if step.get('id') == 'check']
        self.assertEqual(draft_steps[check]['run'], 'bash scripts/release/github-assets.sh check')
        create, = [i for i, step in enumerate(draft_steps)
                   if 'github-assets.sh draft' in step.get('run', '')]
        shared_index, = [i for i, step in enumerate(draft_steps) if step.get('id') == 'release-text']
        self.assertLess(check, shared_index)
        self.assertLess(shared_index, create)
        self.assertEqual(draft_steps[create]['env']['TITLE'], '${{ steps.release-text.outputs.title }}')
        self.assertEqual(draft_steps[create]['env']['TEXT_FILE'],
                         '${{ steps.release-text.outputs.text-file }}')
        self.assertNotIn('if', draft_steps[create])
        self.assertNotIn('continue-on-error', draft_steps[create])

        publish_steps = jobs['publish']['steps']
        download, = [i for i, step in enumerate(publish_steps)
                     if 'download-ci-artifact.py release-text' in step.get('run', '')]
        publish, = [i for i, step in enumerate(publish_steps)
                    if 'github-assets.sh publish' in step.get('run', '')]
        self.assertLess(download, publish)
        self.assertEqual(publish_steps[download]['run'],
                         'python3 -B scripts/download-ci-artifact.py release-text release-text')

        rehearsal = self.workflow('release-rehearsal.yml')
        rehearsal_steps = rehearsal['jobs']['release-text']['steps']
        self.assertEqual(rehearsal['jobs']['release-text']['needs'], 'verify-version')
        self.assert_release_text_steps(rehearsal_steps)
        for job in rehearsal['jobs'].values():
            for step in job.get('steps', []):
                self.assertNotIn('gh release', step.get('run', ''))
                self.assertNotIn('docs.cortexkit.io', step.get('run', ''))
        script = (ROOT / 'scripts/release/github-assets.sh').read_text(encoding='utf-8')
        self.assertNotIn('--generate-notes', script)
        self.assertNotIn('release_text.py', script)

    def test_rehearsal_checks_version_and_uses_the_release_build(self):
        workflow = self.workflow('release-rehearsal.yml')
        self.assert_version_input(workflow, 'workflow_dispatch')
        jobs = workflow['jobs']
        self.assertEqual(set(jobs), {'verify-version', 'build', 'release-text'})
        self.assert_build_call(jobs['build'], 'verify-version')
        verify = jobs['verify-version']
        self.assertNotIn('needs', verify)
        self.assertNotIn('if', verify)
        version_step, = [step for step in verify['steps'] if 'run' in step]
        self.assertNotIn('if', version_step)
        self.assertEqual(version_step['env'], {'VERSION': '${{ inputs.version }}'})
        self.assertEqual(version_step['run'], 'python3 scripts/release/release.py version "$VERSION"')

    def test_rehearsal_and_shared_build_cannot_publish(self):
        for name in ('release-rehearsal.yml', Path(RELEASE_BUILD).name):
            with self.subTest(workflow=name):
                workflow = self.workflow(name)
                self.assertEqual(workflow['permissions'], {'contents': 'read'})
                for job in workflow['jobs'].values():
                    self.assertIn(job.get('permissions', {}), (
                        {}, {'contents': 'read'}, {'contents': 'read', 'actions': 'read'}))
                    for step in job.get('steps', []):
                        self.assertNotIn('github-assets.sh', step.get('run', ''))


class ReleaseSteps(unittest.TestCase):
    def setUp(self):
        scratch = ROOT / 'target/scratch'
        scratch.mkdir(parents=True, exist_ok=True)
        tmp = tempfile.TemporaryDirectory(prefix='public-release-jobs-', dir=scratch)
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for name in ('scripts/release/github-assets.sh', 'scripts/release/macos-sign-notarize.sh',
                     'scripts/release/start-macos-package.sh',
                     'scripts/release/wait-workflow.sh', 'scripts/release/release.py',
                     'scripts/nonshipping-markers.sh', 'scripts/release/build-binaries.sh', 'scripts/release/check-glibc-floor.sh',
                     'scripts/lib/exit-guard.sh'):
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / name, self.root / name)
        self.notes = self.root / '.cortexkit/release-notes' / (TAG + '.md')
        self.notes.parent.mkdir(parents=True)
        self.notes.write_text('- Fixed a crash.\n- Added a tool.\n')
        # Stands in for the release-text folder produced by the shared step (or its artifact).
        self.fixture_title = f'Model Runner (Broca) {VERSION}'
        (self.root / 'release-text').mkdir()
        (self.root / 'release-text/title.txt').write_text(self.fixture_title + '\n', encoding='utf-8')
        (self.root / 'release-text/text.md').write_text(SHARED_TEXT, encoding='utf-8')
        self.page = self.root / 'docs/module/broca.md'
        self.page.parent.mkdir(parents=True)
        self.page.write_text(FIXTURE_PAGE)
        manifest = json.loads((ROOT / 'release-manifest.json').read_text())
        (self.root / 'release-manifest.json').write_text(json.dumps({**manifest, 'requires_core': '2.3.4'}))
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        # Keep `python3` calls inside the shell scripts on this test's interpreter even when
        # the suite is started directly with python3.11 on a Mac whose python3 is older.
        python_shim = self.bin / 'python3'
        python_shim.write_text(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} "$@"\n')
        python_shim.chmod(0o755)

        # Child Python processes must never open a real socket or sleep through retries.
        # urllib is answered from DOCS_STATUS and every URL it asks for is logged.
        guard_dir = self.root / 'py-guard'
        guard_dir.mkdir()
        (guard_dir / 'sitecustomize.py').write_text('''
import io
import os
import socket
import time
import urllib.error
import urllib.request

def _no_network(*args, **kwargs):
    raise OSError('network access is forbidden in release tests')

socket.create_connection = _no_network
socket.socket.connect = _no_network
socket.socket.connect_ex = _no_network
time.sleep = lambda *args, **kwargs: None

def _fake_urlopen(request, *args, **kwargs):
    url = request.full_url if isinstance(request, urllib.request.Request) else request
    with open(os.environ['DOCS_LOG'], 'a', encoding='utf-8') as log:
        log.write(url + '\\n')
    status = int(os.environ.get('DOCS_STATUS', '200'))
    if status == 200:
        class Reply:
            status = 200
            def __enter__(self):
                return self
            def __exit__(self, *exc):
                return False
        return Reply()
    raise urllib.error.HTTPError(url, status, 'fixture', {}, io.BytesIO())

urllib.request.urlopen = _fake_urlopen
''')
        self.docs_log = self.root / 'docs-log'
        pythonpath = str(guard_dir) + (os.pathsep + os.environ['PYTHONPATH'] if os.environ.get('PYTHONPATH') else '')
        self.calls = self.root / 'calls'
        self.env = {name: value for name, value in os.environ.items() if name not in SECRETS}
        self.env.update(PATH=f'{self.bin}:{os.environ["PATH"]}', PYTHONPATH=pythonpath,
                        PYTHONDONTWRITEBYTECODE='1', DOCS_LOG=str(self.docs_log), DOCS_STATUS='200',
                        RELEASES=json.dumps([[EARLIER_RELEASE]]),
                        CALLS=str(self.calls), TAG=TAG,
                        TITLE=self.fixture_title, TEXT_FILE='release-text/text.md',
                        GITHUB_REPOSITORY='cortexkit/broca', GITHUB_OUTPUT=str(self.root / 'output'), RELEASE_ID='42',
                        RUNNER_TEMP=str(self.root))

        # This process opens no sockets either.
        def forbid_network(*args, **kwargs):
            raise AssertionError('test opened the network')
        for owner, attr in ((socket, 'create_connection'), (socket.socket, 'connect'),
                            (socket.socket, 'connect_ex'), (urllib.request, 'urlopen')):
            patcher = mock.patch.object(owner, attr, forbid_network)
            patcher.start()
            self.addCleanup(patcher.stop)

        self.stub('gh', '''
if args[:3] == ['api', '--paginate', '--slurp']:
    print(os.environ['RELEASES'])
elif args[:2] == ['release', 'create']:
    assert args[2] == os.environ['TAG'] and '--verify-tag' in args and '--draft' in args
    assert '--generate-notes' not in args
    assert args[args.index('--title') + 1] == os.environ['TITLE']
    assert args[args.index('--notes-file') + 1] == os.environ['TEXT_FILE']
    pathlib.Path(args[args.index('--notes-file') + 1]).read_text()
elif args[:2] == ['release', 'view']:
    print(42)
elif args[:2] == ['release', 'upload']:
    assert len([arg for arg in args if arg.startswith('assets/')]) == 27
elif args == ['api', 'repos/cortexkit/broca/releases/42']:
    assets = json.loads(pathlib.Path('fixture-inventory.json').read_text())
    if os.getenv('REPLACE_ASSET'):
        assets[0]['id'] += 100
    name = os.getenv('DRAFT_NAME')
    if name is None:
        name = pathlib.Path('release-text/title.txt').read_text(encoding='utf-8').strip()
    body = os.getenv('DRAFT_BODY')
    if body is None:
        body = pathlib.Path('release-text/text.md').read_text(encoding='utf-8')
    # Mirrors GET /repos/{owner}/{repo}/releases/{id} (REST calls the title `name`, not `title`).
    print(json.dumps({
        'id': 4201, 'node_id': 'RE_fixture', 'tag_name': os.environ['TAG'], 'name': name,
        'body': body, 'draft': True, 'prerelease': False, 'immutable': False,
        'target_commitish': 'master', 'mentions_count': 0, 'assets': assets,
        'html_url': f"https://github.com/cortexkit/broca/releases/tag/{os.environ['TAG']}",
        'url': 'https://api.github.com/repos/cortexkit/broca/releases/4201',
        'assets_url': 'https://api.github.com/repos/cortexkit/broca/releases/4201/assets',
        'upload_url': 'https://uploads.github.com/repos/cortexkit/broca/releases/4201/assets{?name,label}',
        'tarball_url': None, 'zipball_url': None,
        'created_at': '2026-12-23T00:00:00Z', 'published_at': None,
        'updated_at': '2026-12-23T00:00:00Z', 'author': {'login': 'octocat', 'id': 1},
        'reactions': {},
    }))
elif args[:3] == ['api', '-H', 'Accept: application/octet-stream']:
    asset_id = int(args[-1].split('/')[-1])
    asset = next(a for a in json.loads(pathlib.Path('fixture-inventory.json').read_text()) if a['id'] == asset_id)
    payload = (pathlib.Path('assets') / asset['name']).read_bytes()
    sys.stdout.buffer.write(b'tampered' if os.getenv('CORRUPT') == asset['name'] else payload)
elif args == ['api', '--method', 'DELETE', 'repos/cortexkit/broca/releases/42']:
    pass
elif args[:3] == ['api', '--method', 'PATCH']:
    assert args[3:6] == ['repos/cortexkit/broca/releases/42', '-F', 'draft=false']
    print('published')
else:
    sys.exit(f'unexpected gh call: {args}')
''')

    def stub(self, name, body):
        path = self.bin / name
        path.write_text('''#!/usr/bin/env python3
import json, os, pathlib, sys
args = sys.argv[1:]
with open(os.environ['CALLS'], 'a') as log:
    log.write(json.dumps([pathlib.Path(sys.argv[0]).name, args]) + '\\n')
''' + body)
        path.chmod(0o755)

    def run_step(self, script, *args, **env):
        return subprocess.run(['bash', f'scripts/release/{script}.sh', *args], cwd=self.root,
                              env={**self.env, **env}, text=True, capture_output=True, timeout=20)

    def events(self, name):
        rows = self.calls.read_text().splitlines() if self.calls.exists() else []
        return [args for executable, args in map(json.loads, rows) if executable == name]

    @staticmethod
    def write_archive(path, entries):
        with zipfile.ZipFile(path, 'w') as bundle:
            for name, data in entries:
                bundle.writestr(name, data)
        path.with_name(path.name + '.sha256').write_text(
            f'{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n')

    def prepare_notices(self):
        for binary in BINARIES:
            notices = self.root / 'target/notices' / binary / NOTICES
            notices.parent.mkdir(parents=True)
            notices.write_text(f'Fixture notices for {binary}.\n')

    def assert_packaged(self, archive, binary, platform):
        with zipfile.ZipFile(archive) as bundle:
            self.assertEqual(bundle.namelist(), [executable_name(binary, platform), NOTICES])
            self.assertEqual(bundle.read(NOTICES).decode(), f'Fixture notices for {binary}.\n')
        run = subprocess.run([sys.executable, 'scripts/release/release.py', 'check-archive', str(archive)],
                             cwd=self.root, text=True, capture_output=True, timeout=20)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)

    def prepare_assets(self, platforms=TARGETS):
        assets = self.root / 'assets'
        assets.mkdir()
        for binary in ('ck-broca', 'broca-session'):
            for platform in platforms:
                name = f'{binary}-{platform}.zip'
                entries = app_entries() if name in APP_ARCHIVES else [
                    (executable_name(binary, platform), f'fixture bytes for {name}'),
                    (NOTICES, f'Fixture notices for {binary}.\n'),
                ]
                self.write_archive(assets / name, entries)
        # The verify step adds the manifest, the module page and the page's sidecar itself.
        names = sorted([asset.name for asset in assets.iterdir()]
                       + ['release-manifest.json', MODULE_PAGE, MODULE_PAGE + '.sha256'])
        inventory = [{'id': idx, 'name': name, 'state': 'uploaded'} for idx, name in enumerate(names, 100)]
        (self.root / 'fixture-inventory.json').write_text(json.dumps(inventory))

    def assert_no_draft_created(self):
        self.assertNotIn(['release', 'create'], [call[:2] for call in self.events('gh')])
        self.assertFalse((self.root / 'output').exists())

    def test_draft_refuses_missing_or_blank_notes_before_github(self):
        # Default RELEASES has an earlier published release, so notes are required here.
        for content in (None, ' \n'):
            with self.subTest(content=content):
                if content is None:
                    self.notes.unlink()
                else:
                    self.notes.write_text(content)
                run = self.run_step('github-assets', 'check')
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn('missing or empty release notes', run.stderr)
                self.assert_no_draft_created()

    def test_check_refuses_unreadable_release_list(self):
        run = self.run_step('github-assets', 'check', RELEASES='{"message": "Bad credentials"}')
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('cannot read the GitHub release list', run.stderr)
        self.assert_no_draft_created()

    def test_draft_refuses_a_windows_manifest_other_than_complete_before_github(self):
        for windows in ({'status': 'release incomplete', 'native_suite_passed': False},
                        {'status': 'complete', 'native_suite_passed': False},
                        {'status': 'complete', 'native_suite_passed': 1},
                        {'status': 'complete', 'native_suite_passed': True, 'extra': None}):
            with self.subTest(windows=windows):
                manifest = {'requires_core': '2.3.4', 'windows': windows}
                (self.root / 'release-manifest.json').write_text(json.dumps(manifest))
                for mode in ('check', 'draft'):
                    run = self.run_step('github-assets', mode)
                    self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                    self.assertIn('release-manifest.json must set windows to', run.stderr)
        self.assertEqual(self.events('gh'), [])

    def test_draft_refuses_malformed_stores_and_formats_before_github(self):
        path = self.root / 'release-manifest.json'
        good = json.loads(path.read_text())
        for member, value, error in (
                *((member, value, f'{member} must be a non-empty JSON object')
                  for member in ('stores', 'formats') for value in (None, {}, [1])),
                *((member, {'name': number}, f"{member}: 'name' must be an integer from 1")
                  for member in ('stores', 'formats') for number in (0, -1, 1.0, '1', True, None)),
                *(('stores', {key: 1}, f'stores: {key!r} must be a path relative')
                  for key in ('', '/a.db', 'a//b.db', '../a.db', './a.db', 'a/', 'a\\b.db', 'C:a.db')),
                *(('formats', {key: 1}, f'formats: {key!r} must be 1 to 64')
                  for key in ('', 'Sessions', 'a/b', 'a b', 'a\n', 'é', 'a' * 65)),
                ('formats', {'grants.db': 1}, "formats: 'grants.db' is also in stores")):
            with self.subTest(member=member, value=value):
                path.write_text(json.dumps({**good, member: value}))
                run = self.run_step('github-assets', 'draft')
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn(f'release-manifest.json {error}', run.stderr)
        for member in ('stores', 'formats'):
            with self.subTest(missing=member):
                path.write_text(json.dumps({key: value for key, value in good.items() if key != member}))
                run = self.run_step('github-assets', 'draft')
                self.assertIn(f'release-manifest.json {member} must be', run.stderr)
        self.assertEqual(self.events('gh'), [])
        path.write_text(json.dumps({**good, 'stores': {'db/index.sqlite': 2}, 'formats': {'a' * 64: 3}}))
        run = self.run_step('github-assets', 'draft')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)

    def test_draft_creates_unpublished_release_and_emits_id(self):
        check = self.run_step('github-assets', 'check')
        self.assertEqual(check.returncode, 0, check.stdout + check.stderr)
        self.assertEqual((self.root / 'output').read_text(), 'first-version=\n')
        # Each workflow step gets its own output file.
        (self.root / 'output').unlink()
        run = self.run_step('github-assets', 'draft')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual((self.root / 'output').read_text(), 'release_id=42\n')
        self.assertEqual([cmd[:2] for cmd in self.events('gh')],
                         [['api', '--paginate'], ['release', 'create'], ['release', 'view']])
        title, text, create = self.draft_create_call()
        self.assertEqual(title, self.fixture_title)
        self.assertEqual(text, SHARED_TEXT)
        self.assertNotIn('--generate-notes', create)
        self.assertFalse(self.docs_log.exists())

    def draft_create_call(self):
        create, = [call for call in self.events('gh') if call[:2] == ['release', 'create']]
        title = create[create.index('--title') + 1]
        notes_file = create[create.index('--notes-file') + 1]
        self.assertEqual(notes_file, 'release-text/text.md')
        return title, (self.root / notes_file).read_text(encoding='utf-8'), create

    def test_first_public_release_check_outputs_first_version_without_whats_new(self):
        for releases in (
                '[[]]',
                json.dumps([[{'tag_name': 'v1.2.0', 'draft': True, 'prerelease': False}]]),
                json.dumps([[{'tag_name': 'v1.2.1', 'draft': False, 'prerelease': True}]])):
            with self.subTest(releases=releases):
                self.notes.unlink(missing_ok=True)
                (self.root / 'output').unlink(missing_ok=True)
                run = self.run_step('github-assets', 'check', RELEASES=releases)
                self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertEqual((self.root / 'output').read_text(), f'first-version={VERSION}\n')
                self.assertFalse(self.docs_log.exists())
        (self.root / 'output').unlink()
        run = self.run_step('github-assets', 'draft')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        _, text, _ = self.draft_create_call()
        self.assertEqual(text, SHARED_TEXT)
        self.assertNotIn("What's new", text)
        self.assertFalse(self.docs_log.exists())

    def test_later_release_check_outputs_empty_first_version_and_uses_notes(self):
        run = self.run_step('github-assets', 'check')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual((self.root / 'output').read_text(), 'first-version=\n')
        (self.root / 'output').unlink()
        expected = SHARED_TEXT + "\n## What's new\n\n- Fixed a crash.\n- Added a tool.\n"
        (self.root / 'release-text/text.md').write_text(expected, encoding='utf-8')
        run = self.run_step('github-assets', 'draft')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        title, text, _ = self.draft_create_call()
        self.assertEqual(title, 'Model Runner (Broca) 1.2.3')
        self.assertEqual(text, expected)

    def test_draft_refuses_missing_title_or_text_file_from_release_text(self):
        for env in ({'TITLE': ''}, {'TEXT_FILE': 'release-text/missing.md'}):
            with self.subTest(env=env):
                run = self.run_step('github-assets', 'draft', **env)
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertNotIn(['release', 'create'], [call[:2] for call in self.events('gh')])

    def test_later_release_missing_notes_file_is_refused(self):
        self.notes.unlink()
        run = self.run_step('github-assets', 'check')
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('missing or empty release notes', run.stderr)
        self.assert_no_draft_created()

    def test_first_release_with_a_notes_file_is_refused(self):
        for releases in (
                '[[]]',
                json.dumps([[{'tag_name': 'v1.2.2', 'draft': True, 'prerelease': False}]]),
                json.dumps([[{'tag_name': 'v1.2.2', 'draft': False, 'prerelease': True}]])):
            with self.subTest(releases=releases):
                run = self.run_step('github-assets', 'check', RELEASES=releases)
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn('must not exist for the first public release', run.stderr)
                self.assert_no_draft_created()

    def test_draft_refuses_a_missing_or_blank_module_page_before_github(self):
        for content in (None, ' \n'):
            with self.subTest(content=content):
                if content is None:
                    self.page.unlink()
                else:
                    self.page.write_text(content)
                for mode in ('check', 'draft'):
                    run = self.run_step('github-assets', mode)
                    self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                    self.assertIn('missing or empty module page: docs/module/broca.md', run.stderr)
        self.assertEqual(self.events('gh'), [])

    def test_verify_attaches_the_module_page_with_a_sha256_sidecar(self):
        self.prepare_assets()
        run = self.run_step('github-assets', 'verify')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        page = self.page.read_bytes()
        sidecar = f'{hashlib.sha256(page).hexdigest()}  {MODULE_PAGE}\n'
        for directory in ('assets', 'verified-assets/downloads'):
            with self.subTest(directory=directory):
                self.assertEqual((self.root / directory / MODULE_PAGE).read_bytes(), page)
                self.assertEqual((self.root / directory / (MODULE_PAGE + '.sha256')).read_text(), sidecar)
        upload, = [call for call in self.events('gh') if call[:2] == ['release', 'upload']]
        self.assertIn(f'assets/{MODULE_PAGE}', upload)
        self.assertIn(f'assets/{MODULE_PAGE}.sha256', upload)
        inventory = (self.root / 'verified-assets/inventory.txt').read_text().split()
        self.assertIn(MODULE_PAGE, inventory)
        self.assertIn(MODULE_PAGE + '.sha256', inventory)

    def test_a_module_page_among_the_build_artifacts_refuses_before_upload(self):
        self.prepare_assets()
        (self.root / 'assets' / MODULE_PAGE).write_text('# Not from the tagged commit\n')
        run = self.run_step('github-assets', 'verify')
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn(MODULE_PAGE, run.stderr)
        self.assertEqual(self.events('gh'), [])

    def test_asset_check_refuses_a_module_page_that_does_not_match_its_sidecar(self):
        self.prepare_assets()
        assets = self.root / 'assets'
        shutil.copy2(self.root / 'release-manifest.json', assets)
        helper = [sys.executable, 'scripts/release/release.py']
        page = subprocess.run([*helper, 'module-page', 'docs/module/broca.md', 'assets'], cwd=self.root,
                              env=self.env, text=True, capture_output=True, timeout=20)
        self.assertEqual(page.returncode, 0, page.stdout + page.stderr)
        (assets / MODULE_PAGE).write_text('# Model Runner\n\nEdited after hashing.\n')
        run = subprocess.run([*helper, 'check-assets', 'assets'], cwd=self.root, text=True,
                             capture_output=True, timeout=20)
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn(f'{MODULE_PAGE} checksum mismatch', run.stderr)

    def stub_publish_git(self):
        self.stub('git', '''
if args[0] == 'rev-parse':
    print('verified-commit')
elif args[:4] != ['fetch', '--quiet', '--no-tags', 'origin']:
    sys.exit(f'unexpected git call: {args}')
''')

    def test_all_27_assets_are_downloaded_before_publish(self):
        self.prepare_assets()
        run = self.run_step('github-assets', 'verify')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        calls = self.events('gh')
        self.assertEqual(calls[0][:2], ['release', 'upload'])
        self.assertEqual(len([call for call in calls if call[:2] == ['api', '-H']]), 27)
        self.assertNotIn('PATCH', [arg for call in calls for arg in call])
        self.stub_publish_git()
        run = self.run_step('github-assets', 'publish')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(self.events('gh')[-1][:3], ['api', '--method', 'PATCH'])

    def test_missing_asset_refuses_before_upload(self):
        self.prepare_assets()
        (self.root / 'assets/broca-session-windows-arm64.zip').unlink()
        run = self.run_step('github-assets', 'verify')
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('wrong release asset set', run.stderr)
        self.assertEqual(self.events('gh'), [])

    def test_missing_intel_macos_assets_refuse_before_upload(self):
        self.prepare_assets([platform for platform in TARGETS if platform != 'darwin-x64'])
        run = self.run_step('github-assets', 'verify')
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn("missing ['broca-session-darwin-x64.zip'", run.stderr)
        self.assertIn(INTEL_APP, run.stderr)
        self.assertEqual(self.events('gh'), [])

    def test_unexpected_macos_assets_refuse_before_upload(self):
        self.prepare_assets((*TARGETS, 'darwin-x86'))
        run = self.run_step('github-assets', 'verify')
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn("unexpected ['broca-session-darwin-x86.zip'", run.stderr)
        self.assertEqual(self.events('gh'), [])

    def test_archive_without_exactly_its_executable_and_notices_refuses_before_upload(self):
        self.prepare_assets()
        linux, windows = 'ck-broca-linux-x64.zip', 'ck-broca-windows-x64.zip'
        executable, notices = ('ck-broca', 'binary'), (NOTICES, 'notices')
        for name, entries, error in (
                (linux, [executable], 'must contain exactly'),
                (linux, [notices], 'must contain exactly'),
                (linux, [executable, notices, ('README.md', 'extra')], 'must contain exactly'),
                (linux, [executable, ('docs/' + NOTICES, 'notices')], 'must contain exactly'),
                (linux, [('broca-session', 'binary'), notices], 'must contain exactly'),
                (windows, [executable, notices], 'must contain exactly'),
                (windows, [('ck-broca.exe', 'binary'), notices, ('vcruntime140.dll', 'extra')], 'must contain exactly'),
                (APP_ARCHIVE, [executable, notices], 'must contain exactly'),
                (APP_ARCHIVE, [entry for entry in app_entries() if entry[0] != APP_TICKET], 'must contain exactly'),
                (INTEL_APP, [executable, notices], 'must contain exactly'),
                (INTEL_APP, [entry for entry in app_entries() if entry[0] != APP_TICKET], 'must contain exactly'),
                (linux, [executable, (NOTICES, '')], f"has empty files: ['{NOTICES}']"),
                (linux, [('ck-broca', ''), notices], "has empty files: ['ck-broca']")):
            with self.subTest(name=name, entries=entries):
                archive = self.root / 'assets' / name
                original = archive.read_bytes(), archive.with_name(name + '.sha256').read_bytes()
                self.write_archive(archive, entries)
                run = self.run_step('github-assets', 'verify')
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn(f'{name} {error}', run.stderr)
                self.assertEqual(self.events('gh'), [])
                archive.write_bytes(original[0])
                archive.with_name(name + '.sha256').write_bytes(original[1])
                # The verify step creates these itself and refuses to replace them.
                for added in ('release-manifest.json', MODULE_PAGE, MODULE_PAGE + '.sha256'):
                    (self.root / 'assets' / added).unlink()
        run = self.run_step('github-assets', 'verify')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)

    def test_check_archive_refuses_unexpected_bundle_entries(self):
        link = zipfile.ZipInfo(APP_NOTICES)
        link.create_system = 3
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        extra, bad_dir = ('README.md', 'extra'), ('Model Runner.app/Contents/Unexpected/', '')
        for entries, error in (
                (app_entries() + [extra], 'must contain exactly'),
                (app_entries() + [bad_dir], 'has an unexpected directory'),
                (app_entries(notices=''), 'has empty files'),
                ([(link if name == APP_NOTICES else name, data) for name, data in app_entries()],
                 'has a duplicate or non-regular entry')):
            with self.subTest(error=error):
                self.write_archive(self.root / APP_ARCHIVE, entries)
                run = subprocess.run([sys.executable, 'scripts/release/release.py', 'check-archive', APP_ARCHIVE],
                                     cwd=self.root, text=True, capture_output=True, timeout=20)
                self.assertEqual(run.returncode, 2, run.stdout + run.stderr)
                self.assertIn(f'{APP_ARCHIVE} {error}', run.stderr)

    def check_paths(self, *archives, **env):
        return subprocess.run([sys.executable, 'scripts/release/release.py', 'check-paths', *archives],
                              cwd=self.root, env={**self.env, **env}, text=True, capture_output=True, timeout=20)

    def test_a_program_that_names_a_build_folder_is_refused(self):
        folders = {'HOME': '/fixture/home', 'CARGO_HOME': '/fixture/cargo'}
        checkout = str(self.root.resolve())
        renamed = b'/broca/crates/x.rs /cargo\\registry\\src /rust/library /rustc/0123/library '
        for platform in TARGETS:
            paths = [f'{binary}-{platform}.zip' for binary in BINARIES]
            for binary, path in zip(BINARIES, paths):
                # Only the program is searched, not its notices.
                entries = app_entries(renamed.decode('ascii'), '/fixture/home') if path in APP_ARCHIVES else [
                    (executable_name(binary, platform), renamed), (NOTICES, '/fixture/home'),
                ]
                self.write_archive(self.root / path, entries)
            run = self.check_paths(*paths, **folders)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            program = executable_name(BINARIES[1], platform)
            for text, name, count in (
                    (f'{checkout}/target/a.rs {checkout}/b.rs', checkout, 2),
                    ('/fixture/cargo/registry/a.rs', '/fixture/cargo', 1),
                    ('/fixture/home/.rustup/a.rs', '/fixture/home', 1),
                    (r'C:\Users\RUNNER~1\registry', 'RUNNER~1', 1),
                    (r'D:\CARGO~1\a D:\cargo~1\b D:/CARGO~1/c', 'CARGO~1', 3)):
                with self.subTest(platform=platform, name=name):
                    self.write_archive(self.root / paths[1], [(program, renamed + text.encode()),
                                                              (NOTICES, 'notices')])
                    run = self.check_paths(*paths, **folders)
                    self.assertEqual(run.returncode, 2, run.stdout + run.stderr)
                    self.assertIn(f'{program} in {paths[1]} contains {name} {count} times', run.stderr)
                    self.assertNotIn(paths[0], run.stderr)

    def test_build_machine_path_inside_the_app_executable_is_refused(self):
        self.write_archive(self.root / APP_ARCHIVE, app_entries(program='/fixture/cargo/registry/src/lib.rs'))
        run = self.check_paths(APP_ARCHIVE, CARGO_HOME='/fixture/cargo')
        self.assertEqual(run.returncode, 2, run.stdout + run.stderr)
        self.assertIn(f'{APP_EXECUTABLE} in {APP_ARCHIVE} contains /fixture/cargo 1 times', run.stderr)

    def test_a_program_with_test_only_code_is_refused(self):
        path = 'ck-broca-linux-x64.zip'
        marker = 'BROCA_TEST_CLOCK_RETENTION_CLOCK_OVERRIDE_V1'
        for contents, notices, status in ((marker, 'notices', 2), ('binary', marker, 0)):
            with self.subTest(contents=contents):
                self.write_archive(self.root / path, [('ck-broca', contents), (NOTICES, notices)])
                run = self.check_paths(path)
                self.assertEqual(run.returncode, status, run.stdout + run.stderr)
                if status:
                    self.assertIn(f'ck-broca in {path} contains {marker}', run.stderr)

    def test_a_program_that_does_not_name_its_commit_is_refused(self):
        commit = 'c' * 40
        for path in ('ck-broca-windows-x64.zip', *APP_ARCHIVES):
            for contents, notices, named, status in (
                    (f'binary {commit}', 'notices', commit, 0),
                    ('binary', commit, commit, 2),
                    (f'binary {commit}', 'notices', 'd' * 40, 2),
                    (f'binary {commit}', 'notices', commit[:12], 2)):
                with self.subTest(path=path, contents=contents, named=named):
                    entries = app_entries(contents, notices) if path in APP_ARCHIVES else [
                        ('ck-broca.exe', contents), (NOTICES, notices),
                    ]
                    self.write_archive(self.root / path, entries)
                    run = subprocess.run([sys.executable, 'scripts/release/release.py', 'check-commit', path, named],
                                         cwd=self.root, env=self.env, text=True, capture_output=True, timeout=20)
                    self.assertEqual(run.returncode, status, run.stdout + run.stderr)

    def test_a_windows_cargo_home_is_found_with_either_separator_and_any_case(self):
        path = 'ck-broca-windows-x64.zip'
        self.write_archive(self.root / path, [
            ('ck-broca.exe', rb'C:\cargo\registry\a.c C:/cargo/registry/b.c c:\Cargo/registry\c.c'),
            (NOTICES, 'notices')])
        run = self.check_paths(path, CARGO_HOME=r'C:\cargo')
        self.assertEqual(run.returncode, 2, run.stdout + run.stderr)
        self.assertIn(rf'ck-broca.exe in {path} contains C:\cargo 3 times', run.stderr)

    def test_path_check_refuses_missing_and_unknown_archives(self):
        for archives in ((), ('ck-broca-linux-x64.zip',), ('other.zip',)):
            with self.subTest(archives=archives):
                self.assertEqual(self.check_paths(*archives).returncode, 2)

    def prepare_package_step(self, platform):
        build = Workflow.workflow(Path(RELEASE_BUILD).name)['jobs']['build']
        step, = [step for step in build['steps'] if '7z a -tzip' in step.get('run', '')]
        release = self.root / 'target' / TARGETS[platform] / 'release'
        release.mkdir(parents=True)
        for binary in BINARIES:
            executable = release / executable_name(binary, platform)
            executable.write_text(f'#!/bin/sh\necho "{binary} {VERSION}"\n')
            executable.chmod(0o755)
        self.stub('7z', '''
import zipfile
assert args[:2] == ['a', '-tzip'] and len(args) == 4 and '/' not in args[3], args
with zipfile.ZipFile(args[2], 'a') as bundle:
    bundle.write(args[3])
''')
        self.stub('sha256sum', '''
import hashlib
print(hashlib.sha256(pathlib.Path(args[0]).read_bytes()).hexdigest() + '  ' + args[0])
''')
        env = {**self.env, 'TARGET': TARGETS[platform], 'PLATFORM': platform, 'VERSION': VERSION,
               'RUNNER_OS': 'Windows' if platform.startswith('windows-') else 'Linux'}
        return lambda: subprocess.run(['bash', '--noprofile', '--norc', '-eo', 'pipefail', '-c', step['run']],
                                      cwd=self.root, env=env, text=True, capture_output=True, timeout=20)

    @contextmanager
    def package_case(self, platform):
        with self.subTest(platform=platform):
            try:
                yield
            finally:
                if (self.root / 'dist').exists():
                    shutil.rmtree(self.root / 'dist')

    def test_linux_and_windows_zips_hold_each_executable_with_its_own_notices(self):
        self.prepare_notices()
        for platform in TARGETS:
            if platform.startswith('darwin-'):
                continue
            with self.package_case(platform):
                run = self.prepare_package_step(platform)()
                self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
                for binary in BINARIES:
                    archive = self.root / 'dist' / f'{binary}-{platform}.zip'
                    self.assert_packaged(archive, binary, platform)
                    self.assertEqual(archive.with_suffix('.zip.sha256').read_text(),
                                     f'{hashlib.sha256(archive.read_bytes()).hexdigest()}  {archive.name}\n')

    def test_linux_and_windows_packaging_refuses_missing_or_empty_notices(self):
        self.prepare_notices()
        notices = self.root / 'target/notices/broca-session' / NOTICES
        for platform, damage in (('linux-x64', notices.unlink), ('windows-x64', notices.touch)):
            with self.package_case(platform):
                damage()
                run = self.prepare_package_step(platform)()
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn(f'missing or empty target/notices/broca-session/{NOTICES}', run.stdout)
                self.assertFalse((self.root / 'dist' / f'broca-session-{platform}.zip').exists())

    def test_corrupt_download_does_not_produce_publish_inventory(self):
        self.prepare_assets()
        run = self.run_step('github-assets', 'verify', CORRUPT='release-manifest.json')
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('downloaded release-manifest.json differs', run.stderr)
        self.assertFalse((self.root / 'verified-assets/inventory.txt').exists())

    def test_a_trial_checks_all_that_publishing_does_and_deletes_the_draft(self):
        self.prepare_assets()
        verify = self.run_step('github-assets', 'verify')
        self.assertEqual(verify.returncode, 0, verify.stdout + verify.stderr)
        self.stub_publish_git()
        for env, reason in (({'REPLACE_ASSET': 'yes'}, 'assets changed after verification'),
                            ({'DRAFT_NAME': 'Changed title'}, 'draft title or text differs')):
            with self.subTest(env=env):
                run = self.run_step('github-assets', 'trial', **env)
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn(reason, run.stderr)
                self.assertNotIn('DELETE', [arg for call in self.events('gh') for arg in call])
        # The docs page may not be public yet: that is said, and doesn't end the trial.
        for status in ('200', '404'):
            with self.subTest(status=status):
                run = self.run_step('github-assets', 'trial', DOCS_STATUS=status)
                self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertEqual('a real release would stop here' in run.stderr, status == '404')
                self.assertEqual(self.events('gh')[-1],
                                 ['api', '--method', 'DELETE', 'repos/cortexkit/broca/releases/42'])
        self.assertNotIn('PATCH', [arg for call in self.events('gh') for arg in call])

    def test_only_a_successful_rehearsal_of_the_same_commit_can_supply_packages(self):
        release = self.release_module()
        commit = 'a' * 40
        run = {'id': 7, 'head_sha': commit, 'event': 'workflow_dispatch', 'status': 'completed',
               'conclusion': 'success', 'path': '.github/workflows/release-rehearsal.yml'}
        release.check_build_run(commit, run)
        release.check_build_run(commit, {**run, 'path': run['path'] + '@refs/heads/train/deploy'})
        for change in ({'head_sha': 'b' * 40}, {'event': 'push'}, {'status': 'in_progress', 'conclusion': None},
                       {'conclusion': 'failure'}, {'path': '.github/workflows/ci.yml'}, {'path': None}):
            with self.subTest(change=change):
                with self.assertRaisesRegex(ValueError, 'not a successful rehearsal'):
                    release.check_build_run(commit, {**run, **change})
        with self.assertRaisesRegex(ValueError, 'not a full commit'):
            release.check_build_run('a' * 7, {**run, 'head_sha': 'a' * 7})

    def test_the_digest_of_the_packages_tells_the_tested_ones_from_any_others(self):
        self.prepare_assets()
        assets = self.root / 'assets'
        release = self.release_module()
        tested = release.packages(assets)
        lines = ''.join(f'{hashlib.sha256((assets / name).read_bytes()).hexdigest()}  {name}\n'
                        for name in sorted(release.ARCHIVES))
        self.assertEqual(tested, hashlib.sha256(lines.encode()).hexdigest())
        release.check_packages(assets, tested)
        # Another build of the same commit: a good package with its own good checksum.
        self.write_archive(assets / 'ck-broca-linux-x64.zip', [('ck-broca', 'another build'), (NOTICES, 'x')])
        with self.assertRaisesRegex(ValueError, 'not the packages that were tested'):
            release.check_packages(assets, tested)

    def test_publish_refuses_changed_inventory(self):
        self.prepare_assets()
        verify = self.run_step('github-assets', 'verify')
        self.assertEqual(verify.returncode, 0, verify.stdout + verify.stderr)
        run = self.run_step('github-assets', 'publish', REPLACE_ASSET='yes')
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('assets changed after verification', run.stderr)
        self.assertNotIn('PATCH', [arg for call in self.events('gh') for arg in call])

    def release_module(self):
        spec = importlib.util.spec_from_file_location(
            'release_helper', ROOT / 'scripts/release/release.py')
        release = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(release)
        return release

    def test_check_draft_text_reads_rest_name_and_normalizes_body(self):
        release = self.release_module()
        title_file = self.root / 'release-text/title.txt'
        text_file = self.root / 'release-text/text.md'
        title = title_file.read_text(encoding='utf-8').strip()
        body = text_file.read_text(encoding='utf-8')
        # A real GET /repos/{owner}/{repo}/releases/{id} answer has `name`, never `title`.
        rest = {'id': 42, 'tag_name': TAG, 'name': title, 'body': body,
                'draft': True, 'prerelease': False, 'assets': []}
        self.assertNotIn('title', rest)
        for stored in (body, body.rstrip('\n'), body.replace('\n', '\r\n'),
                       body.replace('\n', '\r'), f'\n  {body}  \n'):
            with self.subTest(body=stored[:30]):
                release.check_draft_text(TAG, title_file, text_file, {**rest, 'body': stored})
        for change in ({'name': title + '!'}, {'body': body.replace('CortexKit', 'OtherKit')},
                       {'name': None}, {'body': None}, {'draft': False}, {'tag_name': 'v9.9.9'}):
            with self.subTest(change=change):
                with self.assertRaises(ValueError):
                    release.check_draft_text(TAG, title_file, text_file, {**rest, **change})

    def test_check_docs_retries_a_transient_failure_and_stops_after_three_dead_answers(self):
        release = self.release_module()

        def reply(status):
            response = mock.MagicMock()
            response.__enter__.return_value.status = status
            return response

        with mock.patch.object(release.time, 'sleep') as sleep:
            answers = [urllib.error.HTTPError(DOCS_URL, 503, '', {}, io.BytesIO()), reply(200)]
            with mock.patch.object(release.urllib.request, 'urlopen', side_effect=answers) as opened:
                release.check_docs(DOCS_URL)
            self.assertEqual(opened.call_count, 2)
            sleep.assert_called_once_with(5)

            with mock.patch.object(release.urllib.request, 'urlopen',
                                   side_effect=lambda *a, **k: reply(404)) as opened:
                with self.assertRaisesRegex(ValueError, 'answers 404, not 200'):
                    release.check_docs(DOCS_URL)
            self.assertEqual(opened.call_count, 3)

    def test_publish_refuses_a_draft_whose_text_changed(self):
        self.prepare_assets()
        verify = self.run_step('github-assets', 'verify')
        self.assertEqual(verify.returncode, 0, verify.stdout + verify.stderr)
        self.stub_publish_git()
        for env in ({'DRAFT_NAME': 'Changed title'},
                    {'DRAFT_BODY': 'Changed body'},
                    {'DRAFT_BODY': SHARED_TEXT.replace('It needs', 'It requires')}):
            with self.subTest(env=env):
                run = self.run_step('github-assets', 'publish', **env)
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn('draft title or text differs from release-text', run.stderr)
                self.assertNotIn('PATCH', [arg for call in self.events('gh') for arg in call])
        # Control: the unchanged draft publishes.
        run = self.run_step('github-assets', 'publish')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(self.events('gh')[-1][:3], ['api', '--method', 'PATCH'])

    def test_publish_accepts_github_line_end_and_outer_whitespace_changes(self):
        self.prepare_assets()
        verify = self.run_step('github-assets', 'verify')
        self.assertEqual(verify.returncode, 0, verify.stdout + verify.stderr)
        self.stub_publish_git()
        for stored in (SHARED_TEXT.replace('\n', '\r\n'), SHARED_TEXT.rstrip('\n'),
                       SHARED_TEXT.replace('\n', '\r'), f'\n\n{SHARED_TEXT.rstrip()}  \n'):
            with self.subTest(stored=stored[:20]):
                run = self.run_step('github-assets', 'publish', DRAFT_BODY=stored)
                self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        patches = [call for call in self.events('gh') if call[:3] == ['api', '--method', 'PATCH']]
        self.assertEqual(len(patches), 4)

    def test_publish_refuses_missing_release_text_files(self):
        self.prepare_assets()
        verify = self.run_step('github-assets', 'verify')
        self.assertEqual(verify.returncode, 0, verify.stdout + verify.stderr)
        self.stub_publish_git()
        (self.root / 'release-text/text.md').unlink()
        run = self.run_step('github-assets', 'publish')
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertNotIn('PATCH', [arg for call in self.events('gh') for arg in call])
        self.assertFalse(self.docs_log.exists())

    def test_publish_refuses_a_docs_address_that_does_not_answer_200(self):
        self.prepare_assets()
        verify = self.run_step('github-assets', 'verify')
        self.assertEqual(verify.returncode, 0, verify.stdout + verify.stderr)
        self.stub_publish_git()
        for status in ('404', '503'):
            with self.subTest(status=status):
                run = self.run_step('github-assets', 'publish', DOCS_STATUS=status)
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn(f'answers {status}, not 200', run.stderr)
                self.assertNotIn('PATCH', [arg for call in self.events('gh') for arg in call])
        self.assertEqual(set(self.docs_log.read_text().splitlines()), {DOCS_URL})
        # Control: once the same address answers 200, the verified draft publishes.
        run = self.run_step('github-assets', 'publish', DOCS_STATUS='200')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(self.events('gh')[-1][:3], ['api', '--method', 'PATCH'])

    def test_no_test_opens_the_network(self):
        # In this process, sockets and urllib fail before any syscall.
        with self.assertRaisesRegex(AssertionError, 'test opened the network'):
            socket.create_connection(('docs.cortexkit.io', 443), timeout=1)
        with socket.socket() as sock, self.assertRaisesRegex(AssertionError, 'test opened the network'):
            sock.connect(('127.0.0.1', 9))
        with self.assertRaisesRegex(AssertionError, 'test opened the network'):
            urllib.request.urlopen(DOCS_URL, timeout=1)
        # In every child Python process (sitecustomize on PYTHONPATH), sockets fail too.
        child = subprocess.run(
            [sys.executable, '-c', "import socket; socket.create_connection(('127.0.0.1', 9), timeout=1)"],
            env=self.env, text=True, capture_output=True, timeout=20)
        self.assertNotEqual(child.returncode, 0)
        self.assertIn('network access is forbidden in release tests', child.stderr)
        # Full draft + verify + publish flow completes against the local mocks alone.
        self.notes.unlink()
        check = self.run_step('github-assets', 'check', RELEASES='[[]]')
        self.assertEqual(check.returncode, 0, check.stdout + check.stderr)
        (self.root / 'output').unlink()
        draft = self.run_step('github-assets', 'draft', RELEASES='[[]]')
        self.assertEqual(draft.returncode, 0, draft.stdout + draft.stderr)
        self.assertFalse(self.docs_log.exists())
        self.prepare_assets()
        verify = self.run_step('github-assets', 'verify')
        self.assertEqual(verify.returncode, 0, verify.stdout + verify.stderr)
        self.stub_publish_git()
        publish = self.run_step('github-assets', 'publish')
        self.assertEqual(publish.returncode, 0, publish.stdout + publish.stderr)
        self.assertEqual(self.docs_log.read_text().splitlines(), [DOCS_URL])
        self.assertEqual(self.events('gh')[-1][:3], ['api', '--method', 'PATCH'])

    def test_each_missing_macos_credential_is_a_hard_failure(self):
        self.stub('security', 'sys.exit("must not touch a keychain without credentials")\n')
        for missing in sorted(SECRETS):
            with self.subTest(secret=missing):
                run = self.run_step('macos-sign-notarize', 'prepare',
                                    **{name: 'unused fixture' for name in SECRETS - {missing}})
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn(f'missing Actions secret: {missing}', run.stderr)
        self.assertEqual(self.events('security'), [])

    def prepare_macos(self):
        self.stub('lipo', '''
assert args == ['-archs', 'source/broca-session']
print(os.getenv('HELPER_ARCH', 'arm64'))
''')
        self.stub('security', '''
if args[0] == 'create-keychain':
    pathlib.Path(args[-1]).touch()
elif args[0] == 'list-keychains' and '-s' not in args:
    print('    "/fixture/login.keychain-db"')
    print('    "/fixture/another keychain.keychain-db"')
    for keychain in pathlib.Path(os.environ['RUNNER_TEMP']).glob('broca-sign.*/developer-id.keychain-db'):
        print(f'    "{keychain}"')
elif args[0] == 'find-identity' and not os.getenv('MISSING_IDENTITY'):
    print('1) ' + 'A' * 40 + ' "Developer ID Application: Fixture (5R5846NBPW)"')
''')
        self.stub('codesign', '''
if args[0] == '--force':
    assert args[1:4] == ['--options', 'runtime', '--timestamp']
elif args[0] == '--verify':
    assert '--strict' in args
    # A requirement given without "=" is read as a file path and fails on a real Mac.
    assert any(arg.startswith('-R=anchor apple generic') for arg in args), args
elif args[0] == '--display':
    print('CodeDirectory flags=0x10000(runtime)', file=sys.stderr)
else:
    sys.exit(f'unexpected codesign call: {args}')
''')
        self.stub('xcrun', '''
assert args[:2] == ['notarytool', 'submit']
archive = pathlib.Path(args[2])
platform = 'darwin-x64' if os.getenv('HELPER_ARCH') == 'x86_64' else 'darwin-arm64'
assert archive.name == f'broca-session-{platform}.zip'
assert archive.is_file() and not archive.with_suffix('.zip.sha256').exists()
assert pathlib.Path(args[args.index('--key') + 1]).read_text() == 'secret fixture key'
# Apple must see the final contents: nothing may be added after notarization.
import zipfile
assert zipfile.ZipFile(archive).namelist()[1:] == ['THIRD-PARTY-NOTICES.md']
print(json.dumps({'id': 'fixture', 'status': os.getenv('NOTARY_RESULT', 'Accepted')}))
''')
        source = self.root / 'source'
        source.mkdir()
        for binary in ('ck-broca', 'broca-session'):
            executable = source / binary
            executable.write_text(f'#!/bin/sh\necho "{binary} {VERSION}"\n')
            executable.chmod(0o755)
        self.prepare_notices()
        return {name: 'Zml4dHVyZQ==' if name.endswith('BASE64') else f'secret fixture {name}' for name in SECRETS} | {
            'APP_STORE_CONNECT_API_KEY': 'secret fixture key',
        }

    def prepare_signing_step(self, credentials):
        run = self.run_step('macos-sign-notarize', 'prepare', **credentials)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        outputs = dict(line.split('=', 1) for line in (self.root / 'output').read_text().splitlines())
        self.assertEqual(set(outputs), {'directory', 'identity'})
        self.assertEqual(outputs['identity'], 'A' * 40)
        directory = Path(outputs['directory'])
        self.assertEqual(directory.parent, self.root)
        self.assertFalse((directory / 'developer-id.p12').exists())
        key = directory / 'notary.p8'
        self.assertEqual(key.read_text(), credentials['APP_STORE_CONNECT_API_KEY'])
        self.assertEqual(stat.S_IMODE(key.stat().st_mode), 0o600)
        for secret in credentials.values():
            self.assertNotIn(secret, run.stdout + run.stderr)
            self.assertNotIn(secret, (self.root / 'output').read_text())
        return {'CREDENTIALS_DIR': str(directory), 'SIGNING_IDENTITY': outputs['identity'],
                **{name: credentials[name] for name in ('APP_STORE_CONNECT_API_KEY_ID',
                                                       'APP_STORE_CONNECT_API_ISSUER_ID')}}

    def assert_signing_cleanup(self):
        searches = [args[3:] for args in self.events('security')
                    if args[:4] == ['list-keychains', '-d', 'user', '-s']]
        original = ['/fixture/login.keychain-db', '/fixture/another keychain.keychain-db']
        self.assertEqual(len(searches), 2, searches)
        self.assertTrue(searches[0][1].endswith('developer-id.keychain-db'), searches)
        self.assertEqual(searches[0][2:], original)
        self.assertEqual(searches[1], ['-s', *original])
        self.assertEqual(self.events('security')[-1], ['delete-keychain', searches[0][1]])
        self.assertEqual(list(self.root.glob('broca-sign.*')), [])

    def test_standalone_checks_precede_linux_zigbuild_or_native_release_build(self):
        self.stub('cargo', 'pass\n')
        self.stub_toolchain()
        for platform, target in TARGETS.items():
            with self.subTest(platform=platform):
                self.calls.unlink(missing_ok=True)
                run = self.run_step('build-binaries', TARGET=target)
                self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
                linux = platform.startswith('linux-')
                release_command = ['zigbuild', '--target', f'{target}.2.28'] if linux else ['build', '--target', target]
                package = ['-p', 'broca-module-serve']
                self.assertEqual(self.events('cargo'), [
                    ['check', '--locked', *package, '--bin', binary, '--target', target]
                    for binary in ('ck-broca', 'broca-session')
                ] + [[*release_command, '--locked', '--release', *package,
                      '--bin', 'ck-broca', '--bin', 'broca-session']])

    def test_only_a_mac_build_keeps_its_line_tables_for_the_symbols(self):
        self.stub('cargo', '''
if 'build' in args or 'zigbuild' in args:
    print('profile', *(os.environ.get('CARGO_PROFILE_RELEASE_' + name, '-') for name in ('DEBUG', 'STRIP')))
''')
        self.stub_toolchain()
        for platform, target in TARGETS.items():
            with self.subTest(platform=platform):
                run = self.run_step('build-binaries', TARGET=target)
                self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
                wanted = 'line-tables-only none' if platform.startswith('darwin-') else '- -'
                self.assertIn(f'profile {wanted}\n', run.stdout)

    def stub_toolchain(self):
        self.stub('rustc', '''
assert args == ['--print', 'sysroot']
print(os.environ.get('SYSROOT', '/fixture/toolchain'))
''')
        self.stub('git', '''
if args == ['rev-parse', 'HEAD']:
    print('c' * 40)
elif args == ['show', 'HEAD:Cargo.lock']:
    print('fixture lock')
else:
    sys.exit(f'unexpected git call: {args}')
''')
        # Git Bash's converter: `/d/a/broca` becomes `D:\a\broca`, a Windows name stays as it is.
        self.stub('cygpath', r'''
assert args[0] == '-w' and len(args) == 2
path = args[1]
if path.startswith('/'):
    drive, _, rest = path[1:].partition('/')
    path = drive.upper() + ':\\' + rest.replace('/', '\\')
print(path)
''')

    def test_the_build_is_told_its_commit_and_lock_file(self):
        self.stub_toolchain()
        self.stub('cargo', '''
stamp = {name: value for name, value in os.environ.items() if name.startswith('CK_BUILD_')}
with open(os.environ['CALLS'], 'a') as log:
    log.write(json.dumps(['cargo-stamp', stamp]) + '\\n')
''')
        run = self.run_step('build-binaries', TARGET=TARGETS['linux-x64'], CK_BUILD_REV='another')
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(self.events('cargo-stamp')[-1], {
            'CK_BUILD_STAMPED': '1', 'CK_BUILD_REV': 'c' * 40,
            'CK_BUILD_LOCK_DIGEST': hashlib.sha256(b'fixture lock\n').hexdigest()})

    def build_flags(self, platform, before):
        """Return the flag variables that every Cargo call of the build saw."""
        for name in tuple(self.env):
            if name in ('CARGO_ENCODED_RUSTFLAGS', 'RUSTFLAGS', 'CFLAGS') or (
                    name.startswith('CARGO_TARGET_') and name.endswith('_RUSTFLAGS')):
                del self.env[name]
        self.calls.unlink(missing_ok=True)
        self.stub_toolchain()
        self.stub('cargo', '''
flags = {name: value for name, value in os.environ.items()
         if name in ('CARGO_ENCODED_RUSTFLAGS', 'RUSTFLAGS', 'CFLAGS')
         or (name.startswith('CARGO_TARGET_') and name.endswith('_RUSTFLAGS'))}
with open(os.environ['CALLS'], 'a') as log:
    log.write(json.dumps(['cargo-flags', flags]) + '\\n')
''')
        windows = platform.startswith('windows-')
        folders = {'HOME': '/fixture/home',
                   'CARGO_HOME': r'C:\cargo' if windows else '/fixture/cargo',
                   'SYSROOT': r'C:\rustup\stable' if windows else '/fixture/toolchain'}
        run = self.run_step('build-binaries', TARGET=TARGETS[platform], **{**folders, **before})
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        seen = self.events('cargo-flags')
        self.assertEqual(seen, seen[:1] * 3)
        return seen[0]

    def release_rustflags(self, platform):
        checkout = str(self.root.resolve())
        if not platform.startswith('windows-'):
            return [f'--remap-path-prefix={checkout}=/broca',
                    '--remap-path-prefix=/fixture/cargo=/cargo',
                    '--remap-path-prefix=/fixture/toolchain=/rust']
        drive, _, rest = checkout[1:].partition('/')
        checkout = drive.upper() + ':\\' + rest.replace('/', '\\')
        return [f'--remap-path-prefix={checkout}=/broca',
                r'--remap-path-prefix=C:\cargo=/cargo',
                r'--remap-path-prefix=C:\rustup\stable=/rust',
                STATIC_CRT]

    def test_build_adds_its_rustflags_for_the_selected_target(self):
        for platform, name in TARGET_RUSTFLAGS.items():
            other = TARGET_RUSTFLAGS['windows-arm64' if platform == 'windows-x64' else 'windows-x64']
            for existing in (None, '-C debuginfo=1 -C target-feature=-crt-static'):
                with self.subTest(platform=platform, existing=existing):
                    before = {other: '--cfg other_target'}
                    if existing is not None:
                        before[name] = existing
                    added = ' '.join(self.release_rustflags(platform))
                    seen = self.build_flags(platform, before)
                    seen.pop('CFLAGS', None)
                    self.assertEqual(seen, {**before, name: f'{existing} {added}' if existing else added})

    def test_build_preserves_cargo_rustflag_precedence(self):
        plain = '-C debuginfo=1 --cfg plain_fixture'
        encoded = '-Clink-arg=fixture path\x1f--cfg\x1fencoded_fixture'
        for platform in ('linux-x64', 'windows-x64'):
            target_name = TARGET_RUSTFLAGS[platform]
            for name, separator, value, shadowed in (
                    ('RUSTFLAGS', ' ', plain, {}),
                    ('RUSTFLAGS', ' ', '', {}),
                    ('CARGO_ENCODED_RUSTFLAGS', '\x1f', encoded, {}),
                    ('CARGO_ENCODED_RUSTFLAGS', '\x1f', encoded, {'RUSTFLAGS': plain}),
                    ('CARGO_ENCODED_RUSTFLAGS', '\x1f', '', {'RUSTFLAGS': plain})):
                with self.subTest(platform=platform, name=name, value=value, shadowed=shadowed):
                    before = {target_name: '--cfg target_fixture', **shadowed, name: value}
                    added = separator.join(self.release_rustflags(platform))
                    seen = self.build_flags(platform, before)
                    seen.pop('CFLAGS', None)
                    self.assertEqual(seen, {**before, name: f'{value}{separator}{added}' if value else added})

    def test_build_renames_the_default_cargo_home_when_none_is_set(self):
        flags = self.build_flags('linux-x64', {'CARGO_HOME': ''})[TARGET_RUSTFLAGS['linux-x64']]
        self.assertIn('--remap-path-prefix=/fixture/home/.cargo=/cargo', flags.split())

    def test_only_windows_builds_get_c_flags(self):
        added = {'windows-x64': r'-d1trimfile:C:\cargo',
                 'windows-arm64': r'-Xclang -fmacro-prefix-map=C:\cargo='}
        for platform in TARGETS:
            for existing in (None, '-DFIXTURE'):
                with self.subTest(platform=platform, existing=existing):
                    before = {'CFLAGS': existing} if existing else {}
                    expected = ' '.join(filter(None, (existing, added.get(platform)))) or None
                    self.assertEqual(self.build_flags(platform, before).get('CFLAGS'), expected)

    def test_glibc_floor_admits_2_28_and_refuses_2_29(self):
        executable = self.root / 'ck-broca'
        executable.write_bytes(b'fixture')
        for needed, accepted in [('GLIBC_2.28', True), ('GLIBC_2.29', False)]:
            with self.subTest(needed=needed):
                versions = f'Version needs section:\n  Name: {needed}\n  Name: GLIBC_2.4'
                self.stub('readelf', f"assert args == ['-V', {str(executable)!r}]\nprint({versions!r})\n")
                run = self.run_step('check-glibc-floor', str(executable))
                if accepted:
                    self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
                    self.assertIn(f'needs {needed} (floor GLIBC_2.28)', run.stdout)
                else:
                    self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                    self.assertIn(f'::error::{executable} needs {needed}; the release floor is GLIBC_2.28',
                                  run.stderr)

    def test_glibc_floor_refuses_missing_or_failed_readelf_output(self):
        executable = self.root / 'ck-broca'
        executable.write_bytes(b'fixture')
        for body, error in [('pass', 'lists no glibc symbol versions'),
                            ("print('Name: GLIBC_2.28'); sys.exit(1)", 'readelf failed')]:
            with self.subTest(error=error):
                self.stub('readelf', body + '\n')
                run = self.run_step('check-glibc-floor', str(executable))
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn('::error::', run.stderr)
                self.assertIn(error, run.stderr)
                self.assertIn(str(executable), run.stderr)

    def test_mac_startup_needs_native_hardware_and_both_matching_executables(self):
        self.stub('uname', "assert args == ['-m']\nprint(os.environ['CPU'])\n")
        self.stub('sysctl', "assert args == ['-in', 'sysctl.proc_translated']\nprint(os.getenv('TRANSLATED', ''))\n")
        self.stub('sw_vers', "print('macOS 15')\n")
        self.stub('codesign', "assert '--check-notarization' in args and '--test-requirement==notarized' in args\n")
        self.stub('lipo', '''
assert args[0] == '-archs'
print('arm64' if pathlib.Path(args[1]).name == os.getenv('WRONG') else os.environ['CPU'])
''')
        self.stub('otool', r'''
assert args[0] == '-L'
print(args[1] + ':')
if os.getenv('EMPTY'):
    sys.exit(0)
print('\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0, current version 1.0.0)')
print('\t/System/Library/Frameworks/CoreFoundation.framework/Versions/A/CoreFoundation (compatibility version 1.0.0, current version 1.0.0)')
if pathlib.Path(args[1]).name == os.getenv('EXTERNAL'):
    print('\t/usr/local/opt/openssl/lib/libssl.dylib (compatibility version 3.0.0, current version 3.0.0)')
if os.getenv('OTOOL_FAIL'):
    sys.exit(2)
''')
        self.stub('ditto', r'''
assert args[:2] == ['-x', '-k']
binary = pathlib.Path(args[2]).name.removesuffix('-' + os.environ['PLATFORM'] + '.zip')
assert binary in ('ck-broca', 'broca-session')
target = pathlib.Path(args[3])
if binary == 'ck-broca':
    target /= 'Model Runner.app/Contents/MacOS'
    target.mkdir(parents=True)
program = target / binary
program.write_text('#!/bin/sh\ncase "$1" in\n--version) echo "' + binary + ' 1.2.3";;\n--manifest) echo "{}";;\nesac\n')
program.chmod(0o755)
''')
        def start(platform, cpu, **environment):
            return self.run_step('start-macos-package', 'packages', VERSION, platform,
                                 PLATFORM=platform, CPU=cpu, **environment)

        for platform, cpu in [('darwin-arm64', 'arm64'), ('darwin-x64', 'x86_64')]:
            with self.subTest(platform=platform):
                result = start(platform, cpu)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                for program in BINARIES:
                    self.assertIn(f'{program} {VERSION} starts', result.stdout)
                self.assertIn('ck-broca describes itself', result.stdout)
        for program in BINARIES:
            result = start('darwin-x64', 'x86_64', WRONG=program)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(f'{program} in darwin-x64', result.stderr)
            result = start('darwin-x64', 'x86_64', EXTERNAL=program)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('Unexpected library:', result.stderr)
        for error in ('EMPTY', 'OTOOL_FAIL'):
            self.assertNotEqual(start('darwin-arm64', 'arm64', **{error: '1'}).returncode, 0)
        for result in (start('darwin-x64', 'arm64'), start('darwin-x64', 'x86_64', TRANSLATED='1')):
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('needs a native x86_64 Mac', result.stderr)

    def test_macos_notarizes_the_standalone_helper_before_writing_its_checksum(self):
        self.check_notarized_helper('darwin-arm64', 'arm64')

    def test_macos_notarizes_the_intel_helper_before_writing_its_checksum(self):
        self.check_notarized_helper('darwin-x64', 'x86_64')

    def check_notarized_helper(self, platform, arch):
        credentials = self.prepare_macos()
        signing_env = self.prepare_signing_step(credentials)
        # The app action has already put its ZIP and its checksum in dist. Neither may change.
        (self.root / 'dist').mkdir()
        app_zip = self.root / 'dist' / f'ck-broca-{platform}.zip'
        self.write_archive(app_zip, app_entries())
        app_checksum = app_zip.with_suffix('.zip.sha256')
        original = app_zip.read_bytes(), app_checksum.read_bytes()
        run = self.run_step('macos-sign-notarize', 'session', 'source', 'dist', platform, VERSION,
                            f'target/notices/broca-session/{NOTICES}', HELPER_ARCH=arch, **signing_env)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(len(self.events('xcrun')), 1)
        self.assertEqual([args[0] for args in self.events('codesign')],
                         ['--force', '--verify', '--display'])
        self.assertEqual([args[-1] for args in self.events('codesign')], ['source/broca-session'] * 3)
        archive = self.root / 'dist' / f'broca-session-{platform}.zip'
        self.assertEqual(archive.with_suffix('.zip.sha256').read_text(),
                         f'{hashlib.sha256(archive.read_bytes()).hexdigest()}  {archive.name}\n')
        self.assert_packaged(archive, 'broca-session', platform)
        self.assertEqual((app_zip.read_bytes(), app_checksum.read_bytes()), original)
        run = self.run_step('macos-sign-notarize', 'cleanup', CREDENTIALS_DIR=signing_env['CREDENTIALS_DIR'])
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assert_signing_cleanup()

    def test_macos_refuses_a_mislabeled_helper_before_signing(self):
        signing_env = self.prepare_signing_step(self.prepare_macos())
        for platform, arch in [('darwin-x64', 'arm64'), ('darwin-arm64', 'x86_64'), ('darwin-x64', 'arm64 x86_64')]:
            run = self.run_step('macos-sign-notarize', 'session', 'source', 'dist', platform, VERSION,
                                f'target/notices/broca-session/{NOTICES}', HELPER_ARCH=arch, **signing_env)
            self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertIn(f'broca-session does not match {platform}', run.stderr)
        self.assertEqual(self.events('codesign'), [])
        self.assertEqual(self.events('xcrun'), [])
        self.assertEqual(list((self.root / 'dist').iterdir()), [])

    def test_macos_refuses_unknown_target_without_touching_a_keychain(self):
        self.prepare_macos()
        run = self.run_step('macos-sign-notarize', 'session', 'source', 'dist', 'darwin-x86', VERSION,
                            f'target/notices/broca-session/{NOTICES}')
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('invalid macOS release platform: darwin-x86', run.stderr)
        self.assertEqual(self.events('security'), [])
        self.assertEqual(self.events('codesign'), [])

    def test_macos_refuses_missing_or_empty_helper_notices_before_signing(self):
        self.prepare_macos()
        notices = self.root / 'target/notices/broca-session' / NOTICES
        for damage in (notices.unlink, notices.touch):
            with self.subTest(damage=damage.__name__):
                damage()
                run = self.run_step('macos-sign-notarize', 'session', 'source', 'dist', 'darwin-arm64', VERSION,
                                    f'target/notices/broca-session/{NOTICES}')
                self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
                self.assertIn(f'missing or empty third-party notices: target/notices/broca-session/{NOTICES}',
                              run.stderr)
        self.assertEqual(self.events('security'), [])
        self.assertEqual(self.events('codesign'), [])

    def test_macos_refuses_an_invalid_notary_result_even_when_notarytool_exits_zero(self):
        credentials = self.prepare_macos()
        signing_env = self.prepare_signing_step(credentials)
        run = self.run_step('macos-sign-notarize', 'session', 'source', 'dist', 'darwin-arm64', VERSION,
                            f'target/notices/broca-session/{NOTICES}', NOTARY_RESULT='Invalid', **signing_env)
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('was not accepted', run.stderr)
        self.assertEqual(list((self.root / 'dist').glob('*.sha256')), [])
        run = self.run_step('macos-sign-notarize', 'cleanup', CREDENTIALS_DIR=signing_env['CREDENTIALS_DIR'])
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assert_signing_cleanup()

    def test_macos_preparation_failure_restores_search_list_and_removes_credentials(self):
        credentials = self.prepare_macos()
        run = self.run_step('macos-sign-notarize', 'prepare', MISSING_IDENTITY='1', **credentials)
        self.assertEqual(run.returncode, 2, run.stdout + run.stderr)
        self.assertIn('keychain must contain exactly one Developer ID Application identity', run.stderr)
        self.assertFalse((self.root / 'output').exists())
        self.assert_signing_cleanup()

    def test_wait_recovers_from_a_cli_error_then_awaits_completion(self):
        self.stub('gh', '''
assert args[:3] == ['run', 'view', '123']
call = pathlib.Path(os.environ['CALLS']).read_text().count('"gh"')
if call == 1:
    sys.exit(17)
print('in_progress/' if call == 2 else 'completed/success')
''')
        self.stub('sleep', 'assert args == ["15"]\n')
        run = self.run_step('wait-workflow', 'cortexkit/broca', '123', OPERATOR_GH=str(self.bin / 'gh'))
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(len(self.events('gh')), 3)
        self.assertEqual(len(self.events('sleep')), 2)


if __name__ == '__main__':
    unittest.main(verbosity=2)
