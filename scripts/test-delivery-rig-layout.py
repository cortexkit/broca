#!/usr/bin/env python3
"""Keep the shared delivery rig's own tests out of its consumers' binaries."""

from pathlib import Path
import re
import unittest


TESTS = Path(__file__).resolve().parent.parent / "crates" / "broca-module-serve" / "tests"


class DeliveryRigLayout(unittest.TestCase):
    def test_delivery_rig_self_tests_live_in_one_binary(self):
        owners = []
        for path in sorted(TESTS.rglob("*.rs")):
            source = path.read_text(encoding="utf-8")
            if re.search(r"(?m)^\s*mod\s+delivery_rig_self_tests\s*;", source):
                owners.append(path.relative_to(TESTS).as_posix())
            if "delivery_rig" in path.relative_to(TESTS).parts[:-1]:
                with self.subTest(path=path.relative_to(TESTS).as_posix()):
                    self.assertNotRegex(source, r"#\[\s*(?:\w+::)*test\b")
        self.assertEqual(owners, ["it/main.rs"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
