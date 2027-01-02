"""Verify license notice fails closed on input drift, body changes and system notices."""
import importlib.util
import io
import json
import sys
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "third_party_licenses", ROOT / "scripts/third_party_licenses.py"
)
licenses = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(licenses)

BODY = licenses.BODY_INTRO + "\n\n=== Rust: example ===\nLicense: MIT\n"


def write_check_workspace(root, overrides, body=BODY):
    (root / "scripts").mkdir()
    (root / "Cargo.lock").write_text(
        'version = 3\n\n[[package]]\nname = "active-crate"\nversion = "1.0.0"\n',
        encoding="utf-8",
    )
    (root / "Cargo.toml").write_text(
        '[package]\nname = "fixture"\nversion = "1.0.0"\n',
        encoding="utf-8",
    )
    (root / "package-lock.json").write_text(json.dumps({
        "packages": {
            "": {"name": "app", "version": "1.0.0"},
            "node_modules/@scope/npm-package": {"version": "2.0.0"},
        }
    }), encoding="utf-8")
    (root / "package.json").write_text(json.dumps({"name": "app", "version": "1.0.0"}), encoding="utf-8")
    (root / "rust-toolchain.toml").write_text('channel = "stable"\n', encoding="utf-8")
    (root / "scripts/license_overrides.json").write_text(json.dumps(overrides), encoding="utf-8")
    output = root / "THIRD_PARTY_LICENSES.txt"
    with mock.patch.object(licenses, "ROOT", root), mock.patch.object(licenses, "OUTPUT", output):
        licenses.write_notices(licenses.output_for_body(body))


class LicenseOverridesTest(unittest.TestCase):
    def run_check(self, root, rendered=None):
        output = root / "THIRD_PARTY_LICENSES.txt"
        stderr = io.StringIO()
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(licenses, "ROOT", root))
            stack.enter_context(mock.patch.object(licenses, "OUTPUT", output))
            if rendered is not None:
                stack.enter_context(mock.patch.object(licenses, "render", return_value=rendered))
            stack.enter_context(mock.patch.object(
                sys, "argv", ["third_party_licenses.py", "--check"]))
            stack.enter_context(redirect_stderr(stderr))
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
            code, stderr = self.run_check(root, (root / "THIRD_PARTY_LICENSES.txt").read_text(encoding="utf-8"))
            self.assertEqual(code, 0, stderr)

    def test_check_rejects_body_tampering(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_check_workspace(root, {})
            output = root / "THIRD_PARTY_LICENSES.txt"
            original = output.read_text(encoding="utf-8")
            output.write_text(original.replace(
                "=== Rust: example ===", "=== Rust: tampered ==="
            ), encoding="utf-8", newline="\n")
            code, stderr = self.run_check(root, original)
            self.assertEqual(code, 2)
            self.assertIn("body is modified", stderr)

    def test_check_rejects_body_and_checksum_rewrite(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_check_workspace(root, {})
            output = root / "THIRD_PARTY_LICENSES.txt"
            original = output.read_text(encoding="utf-8")
            tampered_body = licenses.BODY_INTRO + "\n\n=== Rust: tampered ===\nLicense: MIT\n"
            with mock.patch.object(licenses, "ROOT", root), mock.patch.object(licenses, "OUTPUT", output):
                licenses.write_notices(licenses.output_for_body(tampered_body))
            code, stderr = self.run_check(root, original)
            self.assertEqual(code, 2)
            self.assertIn("does not match generated dependency inputs", stderr)

    def test_refreshed_digest_covers_appended_system_notices(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_check_workspace(root, {})
            output = root / "THIRD_PARTY_LICENSES.txt"
            with mock.patch.object(licenses, "ROOT", root):
                original = output.read_text(encoding="utf-8")
                updated = licenses.refresh_body_digest(original + licenses.SYSTEM_MARKER + "libfoo\n")
            header, remainder = updated.split("Body SHA256: ", 1)
            declared, body = remainder.split("\n", 1)
            self.assertEqual(len(declared), 64)
            self.assertEqual(licenses.hashlib.sha256(body.encode("utf-8")).hexdigest(), declared)
            self.assertNotEqual(declared, original.split("Body SHA256: ", 1)[1].split("\n", 1)[0])
            self.assertEqual(header, original.split("Body SHA256: ", 1)[0])

    def test_check_rejects_newline_conversion_in_shipped_body(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_check_workspace(root, {})
            output = root / "THIRD_PARTY_LICENSES.txt"
            original = output.read_bytes()
            self.assertNotIn(b"\r", original)
            output.write_bytes(original.replace(b"License: MIT\n", b"License: MIT\r\n"))
            code, stderr = self.run_check(root, original.decode())
            self.assertEqual(code, 2)
            self.assertIn("body is modified", stderr)

    def test_linux_notices_include_shared_license_text_once(self):
        with tempfile.TemporaryDirectory() as directory:
            share = Path(directory)
            package = share / "doc/libgtk"
            package.mkdir(parents=True)
            (package / "copyright").write_text("See /usr/share/common-licenses/LGPL-2.1")
            common = share / "common-licenses"
            common.mkdir()
            with self.assertRaisesRegex(RuntimeError, "LGPL-2.1"):
                licenses.distribution_notices(share)
            for name in ("LGPL-2.1", "LGPL"):
                (common / name).write_text("Full license terms")
            notices = licenses.distribution_notices(share)
            self.assertEqual(len(notices), 2)
            self.assertEqual({Path(path).name for path in notices["Full license terms"]}, {"LGPL-2.1", "LGPL"})

    def test_check_rejects_override_content_drift(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_check_workspace(root, {
                "active-crate@1.0.0": {"source": "https://example.invalid/LICENSE", "text": "original"},
            })
            (root / "scripts/license_overrides.json").write_text(json.dumps({
                "active-crate@1.0.0": {"source": "https://example.invalid/LICENSE", "text": "changed"},
            }), encoding="utf-8")
            code, stderr = self.run_check(root)
            self.assertEqual(code, 2)
            self.assertIn("metadata is stale", stderr)

    def test_check_rejects_manifest_drift(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_check_workspace(root, {})
            (root / "Cargo.toml").write_text(
                '[package]\nname = "fixture"\nversion = "1.0.1"\n', encoding="utf-8"
            )
            code, stderr = self.run_check(root)
            self.assertEqual(code, 2)
            self.assertIn("metadata is stale", stderr)

    def test_check_rejects_include_system_contamination(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_check_workspace(root, {})
            output = root / "THIRD_PARTY_LICENSES.txt"
            output.write_text(output.read_text(encoding="utf-8") + licenses.SYSTEM_MARKER + "libfoo\n", encoding="utf-8")
            code, stderr = self.run_check(root)
            self.assertEqual(code, 2)
            self.assertIn("Linux system components", stderr)
            self.assertIn("--include-system", stderr)

    def test_current_overrides_match_current_lockfiles(self):
        overrides = json.loads((ROOT / "scripts/license_overrides.json").read_text(encoding="utf-8"))
        self.assertEqual(licenses.stale_overrides(overrides), [])

    def test_current_committed_notices_are_current(self):
        code, stderr = self.run_check(ROOT)
        self.assertEqual(code, 0, stderr)

    def test_contributing_lists_every_generation_input(self):
        guidance = (ROOT / "CONTRIBUTING.md").read_text(encoding="utf-8")
        inputs = {name for name, _ in licenses.generation_inputs()}
        for name in inputs:
            if name.endswith("Cargo.toml"):
                continue
            self.assertIn(name, guidance, f"CONTRIBUTING.md must mention {name}")
        self.assertIn("Cargo.toml", guidance, "CONTRIBUTING.md must mention every Cargo.toml")


if __name__ == "__main__":
    unittest.main()
