#!/usr/bin/env python3
"""Install the checksum-pinned private broker used by CI's real-bus tests."""
import hashlib
import io
import os
from pathlib import Path
import platform
import subprocess
import tarfile
import time
import urllib.error
import urllib.request


VERSION = '2.10.26'
# From https://github.com/nats-io/nats-server/releases/download/v2.10.26/SHA256SUMS.
ARCHIVES = {
    ('Linux', 'x64'): ('linux-amd64', '6cbac67107e69c9e5a352d6f1555027f9da6a6b3fa81cceafefa9598b4451512'),
    ('Darwin', 'arm64'): ('darwin-arm64', 'b1e2fd61507703ee81b0b2c1c35894beeebf908ddc7a4a5b7928aca438f716e6'),
    ('Darwin', 'x64'): ('darwin-amd64', 'c90e94a1a9537304ab59f9056baca6a3138d17c13d7fe218ccbbd24ca08ee8e9'),
    ('Windows', 'x64'): ('windows-amd64', 'fa5f29094dd2d25d42060e5c9df7d86a8b8c0820b319e9c6566a0bffa923f35f'),
    ('Windows', 'arm64'): ('windows-arm64', 'c6c010ebd95826fec4df54f27c4a04f3ed683bd134be3e251301f319de1684ff'),
}
# GitHub's release download answers 5xx or drops the connection now and then; one such answer
# used to fail every integration shard of a CI run. The archive is checksum-pinned, so a retry
# can't install anything but the pinned bytes. A 4xx is a wrong URL or a removed release and is
# raised at once.
ATTEMPTS = 4
RETRY_DELAYS_S = (5, 15, 30)
REQUEST_TIMEOUT_S = 60


def download(url, sleep=time.sleep):
    for attempt in range(1, ATTEMPTS + 1):
        try:
            with urllib.request.urlopen(url, timeout=REQUEST_TIMEOUT_S) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            if error.code < 500 or attempt == ATTEMPTS:
                raise
            reason = f'HTTP {error.code}'
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            if attempt == ATTEMPTS:
                raise
            reason = str(error)
        delay = RETRY_DELAYS_S[attempt - 1]
        print(f'NATS download attempt {attempt} failed ({reason}); retrying in {delay} s')
        sleep(delay)


def fetch(url, checksum, cache_dir, sleep=time.sleep):
    """The pinned archive, from `cache_dir` when it holds a copy with the pinned checksum.

    CI keeps that folder in the Actions cache, so most runs never reach GitHub's release
    download at all. A cached copy with any other checksum is ignored and replaced.
    """
    cached = Path(cache_dir) / url.rsplit('/', 1)[1] if cache_dir else None
    if cached is not None and cached.is_file():
        archive = cached.read_bytes()
        if hashlib.sha256(archive).hexdigest() == checksum:
            print(f'NATS archive from cache {cached}')
            return archive
    archive = download(url, sleep=sleep)
    if cached is not None and hashlib.sha256(archive).hexdigest() == checksum:
        cached.parent.mkdir(parents=True, exist_ok=True)
        partial = cached.with_name(cached.name + '.partial')
        partial.write_bytes(archive)
        partial.replace(cached)
    return archive


def install(destination, os_name, machine, archive_path=None, cache_dir=None):
    arch = machine.lower()
    arch = {'amd64': 'x64', 'x86_64': 'x64', 'aarch64': 'arm64'}.get(arch, arch)
    if (os_name, arch) not in ARCHIVES:
        raise RuntimeError(f'no pinned NATS archive for {os_name}/{machine}')
    target, checksum = ARCHIVES[os_name, arch]
    stem = f'nats-server-v{VERSION}-{target}'
    url = f'https://github.com/nats-io/nats-server/releases/download/v{VERSION}/{stem}.tar.gz'
    if archive_path is None:
        archive = fetch(url, checksum, cache_dir)
    else:
        archive = Path(archive_path).read_bytes()
    if hashlib.sha256(archive).hexdigest() != checksum:
        raise RuntimeError(f'NATS archive checksum mismatch: {url}')
    name = 'nats-server.exe' if os_name == 'Windows' else 'nats-server'
    with tarfile.open(fileobj=io.BytesIO(archive), mode='r:gz') as package:
        member = package.getmember(f'{stem}/{name}')
        if not member.isfile():
            raise RuntimeError('NATS archive executable is not a regular file')
        source = package.extractfile(member)
        destination.mkdir(parents=True, exist_ok=True)
        binary = destination / name
        binary.write_bytes(source.read())
    binary.chmod(0o755)
    version = subprocess.run([str(binary), '--version'], check=True, capture_output=True, text=True)
    if version.stdout.strip() != f'nats-server: v{VERSION}':
        raise RuntimeError(f'unexpected NATS version: {version.stdout!r}')
    print(version.stdout.strip())
    return binary.resolve()


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', help='read a pre-staged archive; still verify checksum and version')
    parser.add_argument('--cache-dir', help='reuse and refresh a checksum-verified archive copy here')
    parser.add_argument('--machine', default=platform.machine(),
                        help='runner architecture if Python is running under emulation')
    args = parser.parse_args()
    binary = install(Path(os.environ['RUNNER_TEMP']) / 'broca-nats',
                     platform.system(), args.machine, args.archive, args.cache_dir)
    with open(os.environ['GITHUB_ENV'], 'a', encoding='utf-8') as env:
        env.write(f'CK_NATS_SERVER_BIN={binary}\n')
    print(f'CK_NATS_SERVER_BIN={binary}')


if __name__ == '__main__':
    main()
