"""Check both Windows import tables and the gate on the two shipping ZIPs."""
import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[2]
# The import checker is copied from cortexkit/subconscious, scripts/release/check_windows_imports.py at 9e1151f65.
spec = importlib.util.spec_from_file_location('imports', ROOT / 'scripts/release/check_windows_imports.py')
imports = importlib.util.module_from_spec(spec)
spec.loader.exec_module(imports)


class WindowsImports(unittest.TestCase):
    def test_check_runs_after_packaging_before_upload(self):
        workflow = yaml.load((ROOT / '.github/workflows/release-build.yml').read_text(), Loader=yaml.BaseLoader)
        steps = workflow['jobs']['build']['steps']
        package, = [i for i, step in enumerate(steps) if '7z a -tzip' in step.get('run', '')]
        check, = [i for i, step in enumerate(steps) if 'check_windows_imports.py' in step.get('run', '')]
        # The other upload is the Mac programs for our own computers.
        upload, = [i for i, step in enumerate(steps) if step.get('uses', '').startswith('actions/upload-artifact@')
                   and step['with']['name'].startswith('release-')]
        self.assertLess(package, check)
        self.assertLess(check, upload)
        self.assertEqual(steps[check]['if'], "runner.os == 'Windows'")
        self.assertNotIn('continue-on-error', steps[check])
        script = steps[check]['run']
        self.assertIn("foreach ($binary in 'ck-broca', 'broca-session')", script)
        self.assertIn('Expand-Archive -LiteralPath "dist/$binary-$env:PLATFORM.zip"', script)
        # The ZIP must hold only the executable and its notices before that executable is inspected.
        loop = [line.strip() for line in script.split('foreach', 1)[1].splitlines()[1:]]
        stop = 'if ($LASTEXITCODE) { exit $LASTEXITCODE }'
        contents = loop.index('python scripts/release/release.py check-archive "dist/$binary-$env:PLATFORM.zip"')
        inspect = loop.index('python scripts/release/check_windows_imports.py (Join-Path $dest "$binary.exe")')
        self.assertLess(contents, inspect)
        self.assertEqual([loop[contents + 1], loop[inspect + 1]], [stop, stop])

    @patch.object(imports.subprocess, 'run')
    def test_dependency_tables(self, run):
        header = 'File Type: EXECUTABLE IMAGE\nImage has the following dependencies:\nKERNEL32.dll\n'
        delayed = 'Image has the following delay load dependencies:\n'
        for extra, expected in [('msvcrt.dll', 0), (delayed + 'msvcp_win.dll', 0),
                                ('VCRUNTIME140.dll', 1), (delayed + 'MSVCP140.dll', 1),
                                (delayed + 'ucrtbased.dll', 1), (delayed, 1)]:
            with self.subTest(extra=extra):
                run.return_value.stdout = header + extra + '\nSummary\n'
                self.assertEqual(imports.main(['fixture.exe']), expected)
        run.return_value.stdout = header
        self.assertEqual(imports.main(['fixture.exe']), 1)


if __name__ == '__main__':
    unittest.main()
