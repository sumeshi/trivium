"""Reject stale license override entries without flagging shared license keys."""
import importlib.util
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "third_party_licenses", ROOT / "scripts/third_party_licenses.py"
)
licenses = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(licenses)


def write_check_workspace(root, overrides):
    (root / "scripts").mkdir()
    (root / "Cargo.lock").write_text(
        'version = 3\n\n[[package]]\nname = "active-crate"\nversion = "1.0.0"\n',
        encoding="utf-8",
    )
    (root / "package-lock.json").write_text(json.dumps({
        "packages": {
            "": {"name": "app", "version": "1.0.0"},
            "node_modules/@scope/npm-package": {"version": "2.0.0"},
        }
    }), encoding="utf-8")
    (root / "rust-toolchain.toml").write_text('channel = "stable"\n', encoding="utf-8")
    (root / "scripts/license_overrides.json").write_text(json.dumps(overrides), encoding="utf-8")
    output = root / "THIRD_PARTY_LICENSES.txt"
    with mock.patch.object(licenses, "ROOT", root), mock.patch.object(licenses, "OUTPUT", output):
        output.write_text(licenses.dependency_header() + "\n", encoding="utf-8")


class LicenseOverridesTest(unittest.TestCase):
    def run_check(self, root):
        output = root / "THIRD_PARTY_LICENSES.txt"
        stderr = io.StringIO()
        with mock.patch.object(licenses, "ROOT", root), \
                mock.patch.object(licenses, "OUTPUT", output), \
                mock.patch.object(sys, "argv", ["third_party_licenses.py", "--check"]), \
                redirect_stderr(stderr):
            try:
                licenses.main()
            except SystemExit as error:
                return error.code, stderr.getvalue()
        return 0, stderr.getvalue()

    def test_check_rejects_stale_name_version_overrides(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_check_workspace(root, {
                "active-crate@1.0.0": {"source": "https://example.invalid/LICENSE", "text": "t"},
                "stale-crate@0.3.1": {"source": "https://example.invalid/LICENSE", "text": "t"},
                "@scope/stale-package@0.40.0": {"source": "https://example.invalid/LICENSE", "text": "t"},
            })
            code, stderr = self.run_check(root)
            self.assertEqual(code, 2)
            self.assertIn("stale-crate@0.3.1", stderr)
            self.assertIn("@scope/stale-package@0.40.0", stderr)
            self.assertNotIn("active-crate@1.0.0", stderr)

    def test_check_accepts_locked_and_shared_overrides(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_check_workspace(root, {
                "active-crate@1.0.0": {"source": "https://example.invalid/LICENSE", "text": "t"},
                "@scope/npm-package@2.0.0": {"source": "https://example.invalid/LICENSE", "text": "t"},
                "https://github.com/madsmtm/objc2": {
                    "license": "MIT",
                    "source": "https://example.invalid/LICENSE-MIT.txt",
                    "text": "shared license text",
                },
            })
            code, stderr = self.run_check(root)
            self.assertEqual(code, 0, stderr)

    def test_current_overrides_match_current_lockfiles(self):
        overrides = json.loads((ROOT / "scripts/license_overrides.json").read_text(encoding="utf-8"))
        self.assertEqual(licenses.stale_overrides(overrides), [])


if __name__ == "__main__":
    unittest.main()
