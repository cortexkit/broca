#!/usr/bin/env python3
"""Packs a recording of sealed pairs for the tests of broca-module.

A recording has a folder for each harness: a sealed session as Third-Party Harnesses wrote it, the
reference that names it, its key, and what that runner's reader answers from it. The tests need
these alone, and not what the harness's own store answers, so each harness becomes one JSON file:

    scripts/pack-sealed-pairs.py <recording> crates/broca-module/tests/fixtures/sealed-pairs
"""

import hashlib
import json
import pathlib
import sys

STORE = "closed-history/"
ANSWERS = {
    "read": "session-read.sealed.json",
    "display": "session-history-display.sealed.json",
    "entries": "session-entries.sealed.json",
    "media_modes": "session-read-media-modes.sealed.json",
}


def main() -> None:
    recording, target = map(pathlib.Path, sys.argv[1:])
    for line in (recording / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split(maxsplit=1)
        found = hashlib.sha256((recording / name.lstrip("*")).read_bytes()).hexdigest()
        if found != digest:
            sys.exit(f"{name} isn't the recorded file")
    target.mkdir(parents=True, exist_ok=True)
    for part in sorted(recording.glob("*/part.json")):
        harness = part.parent
        files = json.loads((harness / "sealed-files.json").read_text())
        packed = {
            "part": json.loads(part.read_text()),
            "key": json.loads((harness / "test-key.json").read_text()),
            "answers": {
                name: json.loads((harness / file).read_text())
                for name, file in ANSWERS.items()
                if (harness / file).exists()
            },
            "files": {path.removeprefix(STORE): bytes_ for path, bytes_ in files.items()},
        }
        text = json.dumps(packed, indent=1, sort_keys=True, ensure_ascii=False) + "\n"
        (target / f"{harness.name}.json").write_bytes(text.encode())


if __name__ == "__main__":
    main()
