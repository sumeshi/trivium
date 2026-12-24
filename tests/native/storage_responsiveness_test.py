from pathlib import Path
import tempfile
import unittest
import uuid

from checks.workspace.storage_responsiveness import _case_database
from runtime import mark_native_workspace, native_app_data_root


class StorageDatabaseLocation(unittest.TestCase):
    def test_database_lives_under_the_isolated_native_app_data_root(self):
        with tempfile.TemporaryDirectory() as temporary:
            root, owner = Path(temporary), str(uuid.uuid4())
            mark_native_workspace(root)
            app_data = native_app_data_root(root)
            self.assertTrue(app_data.is_relative_to(root.resolve()))
            path = app_data / "trivium" / "projects" / owner / "project.sqlite"
            path.parent.mkdir(parents=True)
            path.touch()
            self.assertEqual(_case_database(root, owner), path)

    def test_database_outside_the_isolated_root_is_never_selected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root, owner = Path(temporary), str(uuid.uuid4())
            mark_native_workspace(root)
            for base in [root / "overridden-localappdata", root / "known-folder"]:
                decoy = base / "com.trivium.native-tests" / "trivium" / "projects" / owner / "project.sqlite"
                decoy.parent.mkdir(parents=True)
                decoy.touch()
            with self.assertRaisesRegex(AssertionError, "owned automation"):
                _case_database(root, owner)


if __name__ == "__main__":
    unittest.main()
