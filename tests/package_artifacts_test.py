"""Every binary distribution includes the actual license notices."""
import importlib.util
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("package_artifacts", ROOT / "scripts/package_artifacts.py")
package_artifacts = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(package_artifacts)


class PackageArtifacts(unittest.TestCase):
    def test_binary_and_licenses_are_the_only_distribution_files(self):
        for filename in ('Trivium.AppImage', 'trivium.deb', 'Trivium.exe', 'trivium-cli', 'trivium-cli.exe'):
            with self.subTest(filename=filename), tempfile.TemporaryDirectory() as directory:
                directory = Path(directory)
                binary = directory / filename
                binary.write_bytes(b'example binary')
                binary.chmod(0o755)
                output = directory / 'artifact'
                subprocess.run([sys.executable, str(ROOT / 'scripts/package_artifacts.py'),
                                '--output', str(output), str(binary)],
                               check=True, capture_output=True, text=True)
                self.assertEqual({file.name for file in output.iterdir()},
                                 {filename, 'LICENSE', 'THIRD_PARTY_LICENSES.txt'})
                for source in (binary, ROOT / 'LICENSE', ROOT / 'THIRD_PARTY_LICENSES.txt'):
                    self.assertEqual((output / source.name).read_bytes(), source.read_bytes())
                self.assertEqual((output / filename).stat().st_mode, binary.stat().st_mode)

    def test_existing_empty_output_is_replaced(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            binary = directory / 'trivium-cli'
            binary.write_bytes(b'example binary')
            output = directory / 'artifact'
            output.mkdir()
            subprocess.run([sys.executable, str(ROOT / 'scripts/package_artifacts.py'),
                            '--output', str(output), str(binary)],
                           check=True, capture_output=True, text=True)
            self.assertEqual({file.name for file in output.iterdir()},
                             {'trivium-cli', 'LICENSE', 'THIRD_PARTY_LICENSES.txt'})

    def test_missing_binary_does_not_leave_an_incomplete_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            output = directory / 'artifact'
            result = subprocess.run([sys.executable, str(ROOT / 'scripts/package_artifacts.py'),
                                     '--output', str(output), str(directory / 'missing.exe')],
                                    capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(output.exists())

    def test_preexisting_stale_output_is_rejected_without_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            binary = directory / 'trivium-cli'
            binary.write_bytes(b'new binary')
            output = directory / 'artifact'
            output.mkdir()
            stale = output / 'stale-0.6.0.bin'
            stale.write_bytes(b'old release')
            result = subprocess.run([sys.executable, str(ROOT / 'scripts/package_artifacts.py'),
                                     '--output', str(output), str(binary)],
                                    capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('not empty', result.stderr)
            self.assertEqual({file.name for file in output.iterdir()}, {'stale-0.6.0.bin'})
            self.assertEqual(stale.read_bytes(), b'old release')
            self.assertEqual([path.name for path in directory.iterdir() if path.name.startswith('.artifact.')], [])

    def test_mid_copy_failure_cleans_temporary_output(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'trivium-cli'
            source.write_bytes(b'example binary')
            parent = root / 'outputs'
            parent.mkdir()
            output = parent / 'artifact'
            calls = 0

            def failing_copy(from_path, to_path):
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise OSError('simulated mid-copy failure')
                shutil.copy2(from_path, to_path)

            with self.assertRaises(OSError):
                package_artifacts.package_artifacts([source], output, copy=failing_copy)
            self.assertFalse(output.exists())
            self.assertEqual(list(parent.iterdir()), [])


if __name__ == '__main__':
    unittest.main()
