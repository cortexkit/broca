#!/usr/bin/env python3
"""Validate public release inputs and inventory; do not mutate Git or GitHub."""

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import sys
import time
import tomllib
import urllib.error
import urllib.request
import zipfile


VERSION = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
FORMAT_NAME = re.compile(r"[a-z0-9._-]{1,64}")
NOTICES = "THIRD-PARTY-NOTICES.md"
MAC_PLATFORMS = ("darwin-arm64", "darwin-x64")
PLATFORMS = (*MAC_PLATFORMS, "linux-x64", "linux-arm64", "windows-x64", "windows-arm64")
APP_CONTENTS = "Model Runner.app/Contents"
APP_EXECUTABLE = f"{APP_CONTENTS}/MacOS/ck-broca"
# Each release ZIP and the path of its executable inside it.
ARCHIVES = {
    f"{binary}-{platform}.zip": (
        APP_EXECUTABLE if binary == "ck-broca" and platform in MAC_PLATFORMS
        else binary + (".exe" if platform.startswith("windows-") else "")
    )
    for binary in ("ck-broca", "broca-session")
    for platform in PLATFORMS
}
# The signed and stapled bundle produced by the pinned macos-module-app action.
APP_MEMBERS = {
    APP_EXECUTABLE,
    f"{APP_CONTENTS}/Info.plist",
    f"{APP_CONTENTS}/Resources/{NOTICES}",
    f"{APP_CONTENTS}/Resources/CortexKit.icns",
    f"{APP_CONTENTS}/_CodeSignature/CodeResources",
    f"{APP_CONTENTS}/CodeResources",
}
APP_DIRS = {f"{parent}/" for name in APP_MEMBERS for parent in PurePosixPath(name).parents if parent.parts}
# The module's page for the public documentation site ships with every release, so the site
# can show the page that matches the installed version.
MODULE_PAGE_SOURCE = Path("docs/module/broca.md")
MODULE_PAGE = "module-broca.md"
CHECKSUMMED = {*ARCHIVES, MODULE_PAGE}
ASSETS = CHECKSUMMED | {name + ".sha256" for name in CHECKSUMMED} | {"release-manifest.json"}


def version_key(value):
    if not isinstance(value, str) or not VERSION.fullmatch(value):
        raise ValueError(f"expected X.Y.Z without leading zeroes, got {value!r}")
    return tuple(map(int, value.split(".")))


def data_format_numbers(manifest):
    """Check `stores` and `formats`, which `ck upgrade` compares between releases."""
    for member in ("stores", "formats"):
        numbers = manifest.get(member)
        if not isinstance(numbers, dict) or not numbers:
            raise ValueError(f"release-manifest.json {member} must be a non-empty JSON object")
        for name, number in numbers.items():
            if type(number) is not int or number < 1:
                raise ValueError(f"release-manifest.json {member}: {name!r} must be an integer from 1, "
                                 f"got {number!r}")
    for path in manifest["stores"]:
        # A plain path below the data folder, spelled the same on every platform.
        if any(part in ("", ".", "..") for part in path.split("/")) or re.search(r'[\\:\x00-\x1f]', path):
            raise ValueError(f"release-manifest.json stores: {path!r} must be a path relative to the data folder")
    for name in manifest["formats"]:
        if not FORMAT_NAME.fullmatch(name):
            raise ValueError(f"release-manifest.json formats: {name!r} must be 1 to 64 lowercase letters, "
                             "digits, '.', '_' or '-'")
        if name in manifest["stores"]:
            raise ValueError(f"release-manifest.json formats: {name!r} is also in stores")


def inputs(version):
    version_key(version)
    manifest = json.loads(Path("release-manifest.json").read_text())
    if not isinstance(manifest, dict):
        raise ValueError("release-manifest.json must be a JSON object")
    floor = manifest.get("requires_core")
    try:
        version_key(floor)
    except ValueError as error:
        raise ValueError(f"release-manifest.json requires_core: {error}") from error
    windows = manifest.get("windows")
    if (not isinstance(windows, dict) or set(windows) != {"status", "native_suite_passed"}
            or windows["status"] != "complete" or windows["native_suite_passed"] is not True):
        raise ValueError('release-manifest.json must set windows to {"status": "complete", "native_suite_passed": true}')
    data_format_numbers(manifest)
    page = MODULE_PAGE_SOURCE.read_text() if MODULE_PAGE_SOURCE.is_file() else ""
    if not page.strip():
        raise ValueError(f"missing or empty module page: {MODULE_PAGE_SOURCE}")
    print(floor)


def workspace_version(version):
    version_key(version)
    package = tomllib.loads(Path("crates/broca-module-serve/Cargo.toml").read_text())["package"]
    resolved = package["version"]
    if resolved == {"workspace": True}:
        resolved = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]["package"]["version"]
    if resolved != version:
        raise ValueError(f"broca-module-serve version is {resolved}, not {version}")


def release_pages(pages):
    if not isinstance(pages, list) or not pages or not all(isinstance(page, list) for page in pages):
        raise ValueError("cannot read the GitHub release list")
    return pages


def oldest_core(floor, pages):
    """The oldest public core that a release with the minimum `floor` can meet.

    Not every core version becomes a public release, so the minimum itself may never be one.
    """
    tag = "subc-core-v"
    versions = [release["tag_name"][len(tag):] for page in release_pages(pages) for release in page
                if release["tag_name"].startswith(tag)
                and not release.get("draft") and not release.get("prerelease", False)]
    allowed = [version for version in versions
               if VERSION.fullmatch(version) and version_key(version) >= version_key(floor)]
    if not allowed:
        raise ValueError(f"no public core release is {floor} or newer; publish the core first")
    return min(allowed, key=version_key)


def has_public_release(pages):
    """Drafts and prereleases don't count as public releases."""
    return any(not release.get("draft") and not release.get("prerelease", False)
               for page in release_pages(pages) for release in page)


def first_version(version, pages):
    """The `first-version` input that gives this version no `What's new` only on the first public release.

    The shared release-text step omits `What's new` only when `version == first-version`;
    once a public release exists, an empty `first-version` makes it require the notes file.
    """
    version_key(version)
    return version if not has_public_release(pages) else ""


def release_available(version, pages):
    proposed = version_key(version)
    for page in release_pages(pages):
        for release in page:
            tag = release["tag_name"]
            if tag == "v" + version:
                state = "draft" if release["draft"] else "published"
                raise ValueError(f"GitHub release v{version} already exists ({state}); inspect it before retrying")
            if not release["draft"] and tag.startswith("v") and VERSION.fullmatch(tag[1:]):
                if proposed <= version_key(tag[1:]):
                    raise ValueError(f"v{version} must be newer than published release {tag}")


def check_notes(version, pages):
    """`What's new` lines come from .cortexkit/release-notes, only once a public release exists.

    Drafts and prereleases are not public releases. The first public release has no
    `What's new` section, so its notes file must not exist at all.
    """
    published = has_public_release(pages)
    notes = Path(f".cortexkit/release-notes/v{version}.md")
    if published:
        body = notes.read_text(encoding="utf-8") if notes.is_file() else ""
        if not body.strip():
            raise ValueError(f"missing or empty release notes: {notes} "
                             "(required for What's new once a public release exists)")
    elif notes.exists():
        raise ValueError(f"{notes} must not exist for the first public release (it holds only What's new lines)")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def check_sidecar(asset):
    sidecar = asset.with_name(asset.name + ".sha256")
    match = re.fullmatch(r"([a-fA-F0-9]{64}) [ *](.+)\n?", sidecar.read_text())
    if not match or match[2] != asset.name:
        raise ValueError(f"{sidecar.name} must name exactly {asset.name}")
    if digest(asset) != match[1].lower():
        raise ValueError(f"{asset.name} checksum mismatch")


def check_archive(archive):
    """Require the released app bundle on macOS, or the two root files of a plain program."""
    if archive.name not in ARCHIVES:
        raise ValueError(f"not a release archive: {archive.name}")
    is_app = ARCHIVES[archive.name] == APP_EXECUTABLE
    expected = sorted(APP_MEMBERS if is_app else {ARCHIVES[archive.name], NOTICES})
    with zipfile.ZipFile(archive) as bundle:
        entries = bundle.infolist()
    if is_app:
        # ditto can include directory entries; only parents of the expected files belong here.
        seen = set()
        for entry in entries:
            name = entry.filename
            kind = stat.S_IFMT(entry.external_attr >> 16)
            if name in seen or kind not in (0, stat.S_IFDIR if entry.is_dir() else stat.S_IFREG):
                raise ValueError(f"{archive.name} has a duplicate or non-regular entry: {name}")
            if entry.is_dir() and (name not in APP_DIRS or entry.file_size):
                raise ValueError(f"{archive.name} has an unexpected directory: {name}")
            seen.add(name)
        entries = [entry for entry in entries if not entry.is_dir()]
    names = sorted(entry.filename for entry in entries)
    if names != expected:
        raise ValueError(f"{archive.name} must contain exactly {expected}, found {names}")
    if empty := sorted(entry.filename for entry in entries if not entry.file_size):
        raise ValueError(f"{archive.name} has empty files: {empty}")


def folder_names():
    """The build machine's folders as a program could name them on any supported platform."""
    home = Path.home()
    cargo_home = os.environ.get("CARGO_HOME") or str(home / ".cargo")
    # aws-lc's C code on Windows uses the short forms of `runneradmin` and `.cargo`.
    return list(dict.fromkeys([str(Path.cwd()), cargo_home, str(home), "RUNNER~1", "CARGO~1"]))


def test_only_markers():
    """The texts that only a program with test-only code contains, from the list staging uses."""
    script = Path(__file__).resolve().parents[1] / "nonshipping-markers.sh"
    table = script.read_text(encoding="utf-8").split("<<'MARKERS'\n")[1].split("\nMARKERS")[0]
    return [line.split()[1] for line in table.splitlines()]


def check_paths(archives):
    """Refuse a program that names a folder of this machine, which must be the one that built it,
    or that holds test-only code."""

    def flat(text):
        # Windows ignores case and its compilers write either separator.
        return text.lower().replace(b"\\", b"/")

    found, test_code = [], []
    for archive in map(Path, archives):
        if archive.name not in ARCHIVES:
            raise ValueError(f"not a release archive: {archive.name}")
        program = ARCHIVES[archive.name]
        with zipfile.ZipFile(archive) as bundle:
            raw = bundle.read(program)
        contents = flat(raw)
        for marker in test_only_markers():
            if marker.encode() in raw:
                test_code.append(f"{program} in {archive.name} contains {marker}")
        for name in folder_names():
            if count := contents.count(flat(name.encode())):
                found.append(f"{program} in {archive.name} contains {name} {count} times")
    if test_code:
        raise ValueError("a program holds test-only code:\n  " + "\n  ".join(test_code))
    if found:
        raise ValueError("a program names folders of the build machine:\n  " + "\n  ".join(found))


def check_commit(archive, commit):
    """Refuse a program that doesn't say it was built from `commit`."""
    if not re.fullmatch("[0-9a-f]{40}", commit):
        raise ValueError(f"not a full commit: {commit}")
    archive = Path(archive)
    with zipfile.ZipFile(archive) as bundle:
        program = bundle.read(ARCHIVES[archive.name])
    if commit.encode() not in program:
        raise ValueError(f"{archive.name} doesn't name the commit it was built from, {commit}")


def check_draft_text(tag, title_path, text_path, release):
    """Refuse to publish a draft whose title or text changed since `release-text` wrote it."""
    if release.get("tag_name") != tag or release.get("draft") is not True:
        raise ValueError(f"expected the draft for {tag}")
    # GitHub's REST release names the title `name` (not `title`) and may change line
    # endings or trim whitespace around the stored body.
    title = Path(title_path).read_text(encoding="utf-8").strip()
    body = Path(text_path).read_text(encoding="utf-8").replace("\r\n", "\n").replace("\r", "\n").strip()
    name = (release.get("name") or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    draft_body = (release.get("body") or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    if name != title or draft_body != body:
        raise ValueError("draft title or text differs from release-text; leaving draft unpublished")


def check_docs(address):
    """Refuse a release whose text would carry a dead link."""
    request = urllib.request.Request(address, headers={"User-Agent": "cortexkit-release"})
    for attempt in range(3):
        if attempt:
            time.sleep(5)
        try:
            with urllib.request.urlopen(request, timeout=20) as answer:
                status = answer.status
        except urllib.error.HTTPError as error:
            status = error.code
        except OSError as error:
            status = error
        if status == 200:
            return
    raise ValueError(f"the docs page {address} answers {status}, not 200")


def module_page(source, directory):
    """Copy the module page into the asset directory with a sidecar in `sha256sum` format."""
    source, directory = Path(source), Path(directory)
    data = source.read_bytes()
    if not data.strip():
        raise ValueError(f"missing or empty module page: {source}")
    # Exclusive creation: a page already among the build artifacts is refused, not replaced.
    with (directory / MODULE_PAGE).open("xb") as stream:
        stream.write(data)
    with (directory / (MODULE_PAGE + ".sha256")).open("x") as stream:
        stream.write(f"{hashlib.sha256(data).hexdigest()}  {MODULE_PAGE}\n")


def unpack_core(archive, destination):
    archive = Path(archive)
    check_sidecar(archive)
    binary = Path(destination) / "ck-subc"
    # Do not extract arbitrary archive paths or accept duplicate root executables.
    with zipfile.ZipFile(archive) as bundle:
        if bundle.namelist().count(binary.name) != 1:
            raise ValueError("public core ZIP must contain one root ck-subc")
        with bundle.open(binary.name) as source, binary.open("xb") as stream:
            shutil.copyfileobj(source, stream)
    binary.chmod(0o755)
    print(binary.resolve())


def check_build_run(commit, run):
    """Refuse packages of any run but a successful rehearsal of the release's own commit."""
    if not re.fullmatch("[0-9a-f]{40}", commit):
        raise ValueError(f"not a full commit: {commit}")
    found = {name: run.get(name) for name in ("head_sha", "event", "status", "conclusion")}
    # The API can append the branch to the workflow's path.
    found["path"] = (run.get("path") or "").split("@")[0]
    expected = {"head_sha": commit, "event": "workflow_dispatch", "status": "completed",
                "conclusion": "success", "path": ".github/workflows/release-rehearsal.yml"}
    if found != expected:
        raise ValueError(f"run {run.get('id')} is not a successful rehearsal of {commit}: {found}")


def packages(directory):
    """One digest for the full set of packages, to tell the tested files from any others."""
    lines = []
    for name in sorted(ARCHIVES):
        check_sidecar(directory / name)
        lines.append(f"{digest(directory / name)}  {name}\n")
    return hashlib.sha256("".join(lines).encode()).hexdigest()


def check_packages(directory, tested):
    if (found := packages(directory)) != tested:
        raise ValueError(f"these are not the packages that were tested: {found}, not {tested}")


def assert_names(names):
    if set(names) != ASSETS or len(names) != len(ASSETS):
        raise ValueError(f"wrong release asset set: missing {sorted(ASSETS - set(names))}, "
                         f"unexpected {sorted(set(names) - ASSETS)}, {len(names)} total")


def check_assets(directory):
    assert_names([entry.name for entry in directory.iterdir() if entry.is_file()])
    for name in sorted(CHECKSUMMED):
        check_sidecar(directory / name)
    for name in sorted(ARCHIVES):
        check_archive(directory / name)


def inventory(tag, release):
    if release["tag_name"] != tag or release["draft"] is not True:
        raise ValueError(f"expected the draft for {tag}")
    assets = release["assets"]
    assert_names([asset["name"] for asset in assets])
    for asset in sorted(assets, key=lambda item: item["name"]):
        if asset["state"] != "uploaded" or type(asset["id"]) is not int or asset["id"] <= 0:
            raise ValueError(f"{asset['name']} is not an uploaded release asset")
        print(asset["id"], asset["name"])


def main():
    command, *args = sys.argv[1:]
    if command == "version":
        workspace_version(args[0])
    elif command == "inputs":
        inputs(args[0])
    elif command == "available":
        pages = json.load(sys.stdin)
        release_available(args[0], pages)
        check_notes(args[0], pages)
    elif command == "first-version":
        print(first_version(args[0], json.load(sys.stdin)))
    elif command == "oldest-core":
        print(oldest_core(args[0], json.load(sys.stdin)))
    elif command == "draft-text":
        check_draft_text(args[0], args[1], args[2], json.load(sys.stdin))
    elif command == "check-docs":
        check_docs(args[0])
    elif command == "unpack-core":
        unpack_core(*args)
    elif command == "module-page":
        module_page(*args)
    elif command == "check-archive":
        check_archive(Path(args[0]))
    elif command == "check-paths":
        if not args:
            raise ValueError("check-paths needs at least one archive")
        check_paths(args)
    elif command == "check-commit":
        check_commit(*args)
    elif command == "check-build-run":
        check_build_run(args[0], json.load(sys.stdin))
    elif command == "packages":
        print(packages(Path(args[0])))
    elif command == "check-packages":
        check_packages(Path(args[0]), args[1])
    elif command == "check-assets":
        check_assets(Path(args[0]))
    elif command == "inventory":
        inventory(args[0], json.load(sys.stdin))
    elif command == "index":
        component = json.loads(Path(args[0]).read_text()).get("components", {}).get("broca", {})
        return 0 if (component.get("version"), component.get("requires_core")) == tuple(args[1:]) else 1
    else:
        raise ValueError(f"unknown command: {command}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, KeyError, OSError, zipfile.BadZipFile) as error:
        print(f"release: {error}", file=sys.stderr)
        sys.exit(2)
