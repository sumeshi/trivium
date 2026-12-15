"""Skipped-preview corruption probes use the owned native case directory."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import uuid

from checks.files.import_refinements import _check_incomplete_skipped_preview
from checks.workspace.storage_responsiveness import _case_database


class SkippedPreviewStorageTests(unittest.TestCase):
    def test_windows_journal_outside_workspace_restores_after_preview_failure(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            workspace, local = base / "workspace", base / "known-folder"
            workspace.mkdir()
            owner = str(uuid.uuid4())
            database = local / "com.trivium.native-tests" / "trivium" / "projects" / owner / "project.sqlite"
            database.parent.mkdir(parents=True)
            database.touch()
            journal = database.with_name("import-issues.jsonl")
            original = b"".join(f'{{"record":{i}}}\n'.encode() for i in range(35))
            journal.write_bytes(original)

            def case_database(root: Path, project_id: str) -> Path:
                return _case_database(root, project_id, platform="nt")

            def failed_preview(_web) -> None:
                self.assertEqual(journal.read_bytes(), b"".join(original.splitlines(keepends=True)[:22]))
                raise RuntimeError("synthetic preview failure")

            with patch("checks.workspace.storage_responsiveness._windows_local_app_data", return_value=local), \
                    patch("checks.files.import_refinements._case_database", case_database), \
                    patch("checks.files.import_refinements._open_report", failed_preview):
                with self.assertRaisesRegex(RuntimeError, "synthetic preview failure"):
                    _check_incomplete_skipped_preview(object(), workspace, {"id": owner})
            self.assertEqual(journal.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
