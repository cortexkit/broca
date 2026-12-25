#!/usr/bin/env python3
"""Exercise artifact verification and retries against a local Actions API."""

import hashlib
import http.server
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
import zipfile


SCRIPT = Path(__file__).resolve().parents[1] / 'download-ci-artifact.py'
LIST_PATH = '/repos/example/broca/actions/runs/42/artifacts?per_page=100&page=1'
DOWNLOAD_PATH = '/repos/example/broca/actions/artifacts/17/zip'
TOKEN = 'test-token'
CONTENTS = b'fixture archive payload'


class ArtifactDownload(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='broca-artifact-download-')
        self.addCleanup(directory.cleanup)
        self.destination = Path(directory.name) / 'downloaded fixtures'
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, 'w') as archive:
            archive.writestr('first.txt', b'first ZIP member')
            archive.writestr('fixtures.tar.gz', CONTENTS)
        self.archive = buffer.getvalue()
        self.metadata = {
            'id': 17,
            'name': 'fixtures-Linux',
            'expired': False,
            'digest': 'sha256:' + hashlib.sha256(self.archive).hexdigest(),
            'size_in_bytes': len(self.archive),
        }

    def run_download(self, *bodies, rate_limited_lists=0, rate_limit_headers=None, own_run='42', options=()):
        downloads = []
        requests = []
        lists = []
        metadata = json.dumps({'artifacts': [self.metadata]}).encode()

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def respond(self, body, size):
                self.send_response(200)
                self.send_header('Content-Length', str(size))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                requests.append((self.path, self.headers.get('Authorization')))
                if self.path == LIST_PATH and len(lists) < rate_limited_lists:
                    lists.append(self.path)
                    self.send_response(403)
                    for name, value in (rate_limit_headers or {}).items():
                        self.send_header(name, value)
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                elif self.path == LIST_PATH:
                    self.respond(metadata, len(metadata))
                elif self.path == DOWNLOAD_PATH:
                    self.send_response(302)
                    self.send_header('Location', '/storage/signed-zip')
                    self.end_headers()
                elif self.path == '/storage/signed-zip':
                    index = min(len(downloads), len(bodies) - 1)
                    downloads.append(index)
                    if bodies[index] is None:
                        self.send_error(502)
                    else:
                        self.respond(*bodies[index])
                else:
                    self.send_error(404)

        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        thread.start()
        env = {**os.environ, 'GITHUB_API_URL': f'http://127.0.0.1:{server.server_port}',
               'GITHUB_REPOSITORY': 'example/broca', 'GITHUB_RUN_ID': own_run, 'GH_TOKEN': TOKEN,
               'no_proxy': '127.0.0.1'}
        result = subprocess.run(
            [sys.executable, '-B', str(SCRIPT), *options, 'fixtures-Linux', str(self.destination)],
            env=env, text=True, capture_output=True, timeout=15,
        )
        self.assertEqual(requests, [(LIST_PATH, f'Bearer {TOKEN}')] * len(lists) + [
            (LIST_PATH, f'Bearer {TOKEN}'),
            (DOWNLOAD_PATH, f'Bearer {TOKEN}'),
            ('/storage/signed-zip', None),
        ] * len(downloads))
        return result, len(downloads)

    def test_truncated_download_retries_then_extracts_verified_bytes(self):
        result, count = self.run_download((self.archive[:32], len(self.archive)),
                                          (self.archive, len(self.archive)))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(count, 2)
        self.assertIn('short download', result.stderr)
        self.assertEqual((self.destination / 'fixtures.tar.gz').read_bytes(), CONTENTS)

    def test_an_artifact_of_another_run_is_downloaded_by_its_number(self):
        result, count = self.run_download((self.archive, len(self.archive)), own_run='7',
                                          options=('--run', '42'))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(count, 1)
        self.assertEqual((self.destination / 'fixtures.tar.gz').read_bytes(), CONTENTS)

    def test_persistent_digest_mismatch_exhausts_attempts_without_extraction(self):
        self.metadata['digest'] = 'sha256:' + '0' * 64
        result, count = self.run_download((self.archive, len(self.archive)))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(count, 3)
        self.assertIn('failed after 3 attempts: SHA-256 digest mismatch', result.stderr)
        self.assertFalse(self.destination.exists())

    def test_missing_digest_rejects_a_zip_with_bad_crc_even_at_the_expected_size(self):
        del self.metadata['digest']
        broken = self.archive.replace(CONTENTS, b'x' * len(CONTENTS))
        self.assertNotEqual(broken, self.archive)
        result, _ = self.run_download((broken, len(broken)))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("ZIP integrity check failed at 'fixtures.tar.gz'", result.stderr)
        self.assertFalse(self.destination.exists())

    def test_http_error_retries_and_a_valid_zip_without_a_digest_can_succeed(self):
        self.metadata['digest'] = None
        result, count = self.run_download(None, (self.archive, len(self.archive)))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(count, 2)
        self.assertIn('HTTP Error 502', result.stderr)
        self.assertEqual((self.destination / 'fixtures.tar.gz').read_bytes(), CONTENTS)

    def test_a_rate_limited_listing_waits_without_using_up_an_attempt(self):
        # Three rate-limited answers, then success: with the limit counted as an attempt, the
        # third answer would end the download.
        result, count = self.run_download(
            (self.archive, len(self.archive)), rate_limited_lists=3,
            rate_limit_headers={'X-RateLimit-Remaining': '0', 'Retry-After': '0'})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(count, 1)
        self.assertEqual(result.stderr.count('rate limited'), 3, result.stderr)
        self.assertEqual((self.destination / 'fixtures.tar.gz').read_bytes(), CONTENTS)

    def test_a_plain_forbidden_answer_is_an_ordinary_failed_attempt(self):
        result, count = self.run_download((self.archive, len(self.archive)), rate_limited_lists=3)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(count, 0)
        self.assertIn('failed after 3 attempts: HTTP Error 403', result.stderr)
        self.assertNotIn('rate limited', result.stderr)


if __name__ == '__main__':
    unittest.main()
