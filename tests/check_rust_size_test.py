"""Rust size gate fails closed on missing source trees, find failures and large files."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / 'scripts/check_rust_size.sh'


class CheckRustSize(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.tmp = self.root / 'tmp'
        self.tmp.mkdir()
        self.env = {**os.environ, 'TMPDIR': str(self.tmp)}
        self.addCleanup(self.assert_no_temp_files)

    def make_directories(self):
        (self.root / 'src-tauri/src').mkdir(parents=True)
        (self.root / 'crates/engine/src').mkdir(parents=True)

    def run_check(self, env=None):
        return subprocess.run(['bash', str(SCRIPT)], cwd=self.root, env=env or self.env,
                              capture_output=True, text=True)

    def assert_no_temp_files(self):
        self.assertEqual(list(self.tmp.iterdir()), [])

    def test_missing_directory_fails(self):
        (self.root / 'src-tauri/src').mkdir(parents=True)
        result = self.run_check()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('crates/engine/src', result.stderr)

    def test_size_limit_fails(self):
        self.make_directories()
        (self.root / 'src-tauri/src/large.rs').write_text('line\n' * 501, encoding='utf-8')
        (self.root / 'crates/engine/src/no newline.rs').write_text('line\n' * 500 + 'last', encoding='utf-8')
        (self.root / 'crates/engine/src/small.rs').write_text('line\n' * 500, encoding='utf-8')
        result = self.run_check()
        self.assertEqual(result.returncode, 1)
        self.assertIn('large.rs: 501 (limit 500)', result.stderr)
        self.assertIn('no newline.rs: 501 (limit 500)', result.stderr)
        self.assertNotIn('small.rs', result.stderr)

    def test_within_limit_passes(self):
        self.make_directories()
        (self.root / 'crates/engine/src/small.rs').write_text('line\n' * 500, encoding='utf-8')
        result = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_source_scan_failures(self):
        self.make_directories()
        (self.root / 'src-tauri/src/lib.rs').touch()
        fake_bin = self.root / 'bin'
        fake_bin.mkdir()
        env = {**self.env, 'PATH': f'{fake_bin}{os.pathsep}{self.env["PATH"]}'}
        for name in ('find', 'awk'):
            with self.subTest(name=name):
                command = fake_bin / name
                command.write_text('#!/bin/sh\nexit 1\n', encoding='utf-8')
                command.chmod(0o755)
                result = self.run_check(env)
                command.unlink()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Failed to enumerate Rust source files', result.stderr)


if __name__ == '__main__':
    unittest.main()
