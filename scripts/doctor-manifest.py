#!/usr/bin/env python3
"""Regenerate doctor-manifest.json from every crate shipped inside ck-broca and broca-session.

ck-broca and broca-session are both binaries of the broca-module-serve package. Their log
templates can come from any workspace crate in that package's non-optional normal-dependency
closure (dev-dependencies, build-dependencies, optional bench/profiler features and standalone
bench or import crates such as broca-bench, broca-replay, ck-import and broca-test-support are
not part of that closure). Computing the closure from `cargo metadata` in both this script and
the doctor manifest test keeps the generated manifest and the test's crate set in step: adding
a normal dependency adds its crate directory here and makes a stale manifest fail the test.
"""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
ROOT_PACKAGE = "broca-module-serve"
OUT_PATH = "crates/broca-module-serve/doctor-manifest.json"


def closure_crates(metadata: dict) -> list[tuple[str, Path]]:
    workspace_ids = set(metadata["workspace_members"])
    packages = {
        pkg["id"]: pkg
        for pkg in metadata["packages"]
        if pkg["id"] in workspace_ids
    }
    resolve = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    root_ids = [pid for pid, pkg in packages.items() if pkg["name"] == ROOT_PACKAGE]
    if len(root_ids) != 1:
        raise SystemExit(f"{ROOT_PACKAGE} is not a single workspace package: {root_ids}")

    seen: set[str] = set()
    stack = list(root_ids)
    while stack:
        current = stack.pop()
        if current in seen:
            continue
        seen.add(current)
        pkg = packages[current]
        for dep in resolve[current]["deps"]:
            dep_id = dep["pkg"]
            if dep_id not in packages:
                continue
            extern_name = dep["name"]
            normal_decl = any(
                (decl.get("rename") or decl["name"]).replace("-", "_") == extern_name
                and decl.get("kind") in (None, "normal")
                and not decl.get("optional", False)
                for decl in pkg["dependencies"]
            )
            normal_kind = any(
                kind.get("kind") in (None, "normal") for kind in dep["dep_kinds"]
            )
            if normal_decl and normal_kind:
                stack.append(dep_id)

    crates = [
        (pkg["name"], Path(pkg["manifest_path"]).parent)
        for pid, pkg in packages.items()
        if pid in seen
    ]
    return sorted(crates, key=lambda item: item[0])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--check",
        action="store_true",
        help="verify the checked-in manifest matches without writing it",
    )
    parser.add_argument(
        "--print-crates",
        action="store_true",
        help="print the selected crate names and directories and exit",
    )
    args = parser.parse_args()

    cargo = os.environ.get("CARGO", "cargo")
    metadata = json.loads(
        subprocess.check_output(
            [cargo, "metadata", "--format-version", "1", "--locked"],
            cwd=ROOT,
        )
    )
    crates = closure_crates(metadata)
    if args.print_crates:
        for name, directory in crates:
            print(f"{name}\t{directory.relative_to(ROOT).as_posix()}")
        return 0

    generator_args = []
    for _name, directory in crates:
        generator_args.extend(["--crate", directory.relative_to(ROOT).as_posix()])
    generator_args.extend(
        [
            "--out",
            OUT_PATH,
            "--module-id",
            "broca",
            "--repository",
            "https://github.com/cortexkit/broca",
            "--log-glob",
            "logs/broca.*.log",
        ]
    )
    if args.check:
        generator_args.append("--check")

    command = [
        cargo,
        "run",
        "--locked",
        "-p",
        "broca-module-serve",
        "--example",
        "doctor-manifest",
        "--",
        *generator_args,
    ]
    print("crates scanned: " + ", ".join(name for name, _ in crates), file=sys.stderr)
    return subprocess.run(command, cwd=ROOT).returncode


if __name__ == "__main__":
    sys.exit(main())
