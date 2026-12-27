"""Public CI annotations must not reveal native assertion payloads or paths."""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import re
import tempfile
import subprocess
import sys
import unittest
from unittest.mock import patch
from urllib.error import URLError

from fixture_cleanup import wait_for_tab_closed
from row_navigation import emit_navigation_failure, wait_for
from runtime import PickerStep, PickerTimeout
from workspace_ui import WorkspaceView, emit_unexpected_ipc_errors, emit_workspace_failure, main


class WorkspaceDiagnosticsTests(unittest.TestCase):
    def capture(self, stage, error, enabled="true"):
        output = io.StringIO()
        with patch.dict(os.environ, {"GITHUB_ACTIONS": enabled}), redirect_stdout(output):
            emit_workspace_failure(stage, error)
        return output.getvalue()

    def test_annotation_is_disabled_outside_github_actions(self):
        self.assertEqual(self.capture("startup", AssertionError("private"), "false"), "")

    def test_transport_error_exposes_only_the_socket_code_or_timeout(self):
        windows = OSError(111, "private endpoint")
        windows.winerror = 10061
        for reason, detail in [(windows, " OS error 10061"), (OSError(104, "private"), " OS error 104"),
                               (TimeoutError("private"), " timeout"), ("private proxy address", "")]:
            with self.subTest(detail=detail):
                self.assertEqual(self.capture("startup", URLError(reason)),
                    f"::error title=Native workspace::Native workspace failed: startup (URLError{detail})\n")
        busy = OSError("private endpoint")
        busy.winerror = 10048
        self.assertEqual(self.capture("startup", busy),
            "::error title=Native workspace::Native workspace failed: startup (OSError OS error 10048)\n")

    def test_restart_menu_observation_recovers_without_repeating_the_click(self):
        view = WorkspaceView(12345)
        reset = URLError(ConnectionResetError())
        with patch.object(view, "script", side_effect=[True, reset, True]) as observe, \
                patch.object(view, "named") as click, patch("row_navigation.time.sleep"):
            view.close_initial_menu()
        self.assertEqual(observe.call_args_list[1], observe.call_args_list[2])
        click.assert_called_once_with("Close workspace menu", ".workspace-drawer")
        self.assertEqual(view.transport_retries, ["ConnectionResetError"])

    def test_restart_menu_propagates_persistent_disconnects_and_command_errors(self):
        for failure, attempts in [(URLError(ConnectionRefusedError()), 3), (TimeoutError(), 1),
                                  (AssertionError("invalid session"), 1)]:
            view = WorkspaceView(12345)
            with self.subTest(failure=failure), patch.object(view, "named") as click, \
                    patch.object(view, "script", side_effect=[True] + [failure] * attempts) as observe, \
                    patch("row_navigation.time.sleep"), self.assertRaises(type(failure)) as raised:
                view.close_initial_menu()
            self.assertIs(raised.exception, failure)
            self.assertEqual(observe.call_count, attempts + 1)
            click.assert_called_once()

    def ipc_annotations(self, entries, enabled="true"):
        output = io.StringIO()
        with patch.dict(os.environ, {"GITHUB_ACTIONS": enabled}), redirect_stdout(output):
            emit_unexpected_ipc_errors(entries)
        return output.getvalue()

    def test_unexpected_ipc_annotations_are_disabled_outside_ci_and_when_empty(self):
        entry = {"name": "query_project_rows", "error": "private error", "request": {"path": "private/path"}}
        self.assertEqual(self.ipc_annotations([entry], "false"), "")
        self.assertEqual(self.ipc_annotations([]), "")

    def test_unexpected_ipc_annotations_classify_fixed_errors_without_payloads(self):
        cases = [
            ("Project not found.", "project_missing"),
            ("Project data file missing.", "io_missing"),
            ("Project directory missing", "io_missing"),
            ("private/path: No such file or directory (os error 2)", "io_missing"),
            ("C:\\Users\\private\\case: The system cannot find the file specified. (os error 2)", "io_missing"),
            ("database is locked: private/path", "locked"),
            ("database table is locked: private-table", "locked"),
            ("The operation queue is full. Wait for an operation to finish.", "capacity"),
            ("The storage queue is full. Wait for a save to finish.", "capacity"),
            ("Cancelled.", "cancelled"),
            ("private unrecognized source error", "unknown"),
            ({"private": "error"}, "unknown"),
        ]
        for error, category in cases:
            with self.subTest(category=category, error=error):
                output = self.ipc_annotations([{"name": "query_project_rows", "error": error,
                    "requestId": "private-request-id", "request": {"projectId": "private-project-id",
                    "search": "private-search", "condition": {"column": "private-column"},
                    "sortKey": "private-sort", "path": "/home/private/case", "memo": "private memo"}}])
                prefix = "::error title=Unexpected native IPC::"
                self.assertTrue(output.startswith(prefix))
                self.assertNotIn("private", output)
                self.assertEqual(json.loads(output[len(prefix):]), {"command": "query_project_rows",
                    "category": category, "count": 1, "project": True, "owned": True, "filtered": True, "sorted": True})

    def test_unexpected_ipc_annotations_allowlist_commands_and_group_safe_flags_only(self):
        secret = "fixture.csv /home/alice/private source, memo, search, token=credential%\r\n::error title=Injected::bad"
        request = {"projectId": secret, "rowIndex": 123456, "path": secret, "memo": secret,
                   "search": secret, "sortKey": secret, "tags": [secret], "flagFilter": "all"}
        known = {"name": "get_cell", "error": secret, "requestId": secret, "request": request}
        hostile = {"name": secret, "error": secret, "request": request}
        output = self.ipc_annotations([known, known, hostile, {"name": {"secret": secret}, "error": secret}])
        self.assertNotIn(secret, output)
        for fragment in ["fixture.csv", "/home/", "alice", "credential", "123456", "Injected", "private", "token="]:
            self.assertNotIn(fragment, output)
        lines = output.splitlines()
        self.assertEqual(len(lines), 3)
        records = [json.loads(line.split("::", 2)[2]) for line in lines]
        self.assertEqual({record["command"] for record in records}, {"get_cell", "unknown"})
        self.assertEqual(next(record for record in records if record["command"] == "get_cell")["count"], 2)
        self.assertTrue(all(record["category"] == "unknown" for record in records))
        self.assertTrue(all(type(record[key]) is bool for record in records for key in ["project", "owned", "filtered", "sorted"]))

    def test_timeout_annotation_contains_native_location_without_values_or_paths(self):
        try:
            with patch("fixture_cleanup.wait_for", side_effect=AssertionError("private-query")):
                wait_for_tab_closed(None, "private-project")
        except AssertionError as error:
            annotation = self.capture("virtualized wide table and unchanged rows", error)
        self.assertRegex(annotation, r"^::error title=Native workspace::Native workspace failed: virtualized wide table and unchanged rows \(AssertionError at workspace_diagnostics_test\.py:[0-9]+\)\n$")
        self.assertNotIn("private", annotation)
        self.assertNotIn(str(Path(__file__).resolve().parent), annotation)

    def test_timeout_without_an_owned_caller_keeps_the_safe_helper_location(self):
        try:
            wait_for(lambda: "private-source", lambda value: False, "private-label", timeout=0)
        except AssertionError as error:
            error.__traceback__ = error.__traceback__.tb_next
            annotation = self.capture("startup", error)
        self.assertRegex(annotation, r"AssertionError at row_navigation\.py:[0-9]+")
        self.assertNotIn("private", annotation)
        self.assertNotIn(str(Path(__file__).resolve().parent), annotation)

    def test_nested_check_reports_the_checkpoint_without_its_arguments(self):
        from checks.workspace.graceful_close import _open_case

        with patch("checks.workspace.graceful_close.open_project", side_effect=AssertionError("private")):
            try:
                _open_case(None, {"meta": {"name": "private"}})
            except AssertionError as error:
                annotation = self.capture("normal close drains saves before exit", error)
        self.assertRegex(annotation, r"AssertionError at graceful_close\.py:[0-9]+")
        self.assertNotIn("private", annotation)

    def test_picker_failure_only_publishes_its_fixed_step_and_bounded_counts(self):
        observation = {"ownedDialogs": 1, "titleMatches": 0, "okButtons": 999999,
                       "window": 846931, "filenameFields": "private.csv", "value": "/private/path"}
        with patch("row_navigation.time.monotonic", side_effect=[0, 0, 61]), \
                patch("row_navigation.time.sleep"), self.assertRaises(PickerTimeout) as raised:
            wait_for(lambda: observation, lambda _: False, PickerStep.WINDOWS_DIALOG)
        navigation = io.StringIO()
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), redirect_stdout(navigation):
            emit_navigation_failure({"stage": "native import"}, raised.exception)
        for annotation in [navigation.getvalue(), self.capture("startup", raised.exception)]:
            self.assertIn("find the owned Windows file dialog (ownedDialogs=1, titleMatches=0)", annotation)
            for private in ("private", "999999", "846931", "filenameFields=", "okButtons=", "/path"):
                self.assertNotIn(private, annotation)

    def test_view_driver_wait_reports_its_checkpoint_without_private_button_text(self):
        view = object.__new__(WorkspaceView)
        with patch("row_navigation.time.monotonic", side_effect=[0, 61]):
            try:
                view.named("private-source-button")
            except AssertionError as error:
                annotation = self.capture("startup", error)
        self.assertRegex(annotation, r"AssertionError at workspace_diagnostics_test\.py:[0-9]+")
        self.assertNotIn("private", annotation)
        self.assertNotIn(str(Path(__file__).resolve().parent), annotation)

    def test_navigation_annotation_uses_fixed_stages_and_omits_private_payloads(self):
        try:
            wait_for(lambda: "private-source-value", lambda value: False, "private-query%\r\nsecret", timeout=0)
        except AssertionError as error:
            for label, expected in [("native import", "native import"),
                                    ("Go original #2,000,000", "Go original row"),
                                    ("filtered descending Go original #3,898", "filtered descending Go original row"),
                                    ("private-stage%\r\nsecret", "unknown checkpoint"),
                                    ({"private": "secret"}, "unknown checkpoint")]:
                for rows in [100, 5199, 2_000_000, 99, 2_000_001, True, "private-rows"]:
                    with self.subTest(label=label, rows=rows):
                        output = io.StringIO()
                        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), redirect_stdout(output):
                            emit_navigation_failure({"stage": label, "rows": rows}, error)
                        annotation = output.getvalue()
                        count = f"; rows={rows}" if type(rows) is int and 100 <= rows <= 2_000_000 else ""
                        prefix = f"::error title=Native navigation::Native navigation failed: {expected}{count} (AssertionError at row_navigation.py:"
                        self.assertTrue(annotation.startswith(prefix), annotation)
                        self.assertRegex(annotation[len(prefix):], r"^[0-9]+\)\n$")
                        self.assertNotIn("private", annotation)
                        self.assertNotIn("secret", annotation)
                        self.assertNotIn(str(Path(__file__).resolve().parent), annotation)
            output = io.StringIO()
            with patch.dict(os.environ, {"GITHUB_ACTIONS": "false"}), redirect_stdout(output):
                emit_navigation_failure({}, error)
            self.assertEqual(output.getvalue(), "")

    def test_incompatible_check_selections_fail_before_startup(self):
        command = [sys.executable, str(Path(__file__).with_name("workspace_ui.py")),
                   "--binary", "unused", "--stage", "startup"]
        with tempfile.TemporaryDirectory() as directory:
            for selection in (["--list-stages"], ["--windows-part", "1"]):
                result = subprocess.run(command + selection, cwd=directory, capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 2)
                self.assertIn("not allowed with argument", result.stderr)
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_windows_workflow_stages_are_valid_and_cover_every_non_linux_stage(self):
        def names(*args):
            with patch("sys.argv", ["workspace_ui.py", "--list-stages", *args]), redirect_stdout(io.StringIO()) as output:
                main()
            return output.getvalue().splitlines()

        workflow = (Path(__file__).resolve().parents[2] / ".github" / "workflows"
                    / "native-smoke.yml").read_text(encoding="utf-8")
        parts = re.findall(r'^\s*run: .*workspace_ui\.py .*--windows-part (\d+)$', workflow, re.MULTILINE)
        self.assertEqual(parts, ["1", "2"])
        selected = []
        for part in parts:
            batch = names("--windows-part", part)
            self.assertTrue(batch)
            selected.extend(batch)
        self.assertEqual(len(selected), len(set(selected)), "duplicate Windows stage selection")
        self.assertEqual(names(), ["native external file drop and manual import", *selected])

    def test_startup_constructor_failure_is_annotated_and_keeps_its_private_report(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / "test-binary"
            binary.touch()
            output = io.StringIO()
            with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), \
                    patch("sys.argv", ["workspace_ui.py", "--binary", str(binary), "--output", str(root / "evidence")]), \
                    patch("workspace_ui.NativeApp", side_effect=RuntimeError("private-startup-value")), \
                    redirect_stdout(output), self.assertRaisesRegex(RuntimeError, "private-startup-value"):
                main()
            annotation = output.getvalue()
            self.assertIn("Native workspace failed: startup (RuntimeError at workspace_ui.py:", annotation)
            self.assertNotIn("private-startup-value", annotation)
            self.assertNotIn(str(root), annotation)
            reports = list((root / "evidence").glob("*/report.json"))
            self.assertEqual(len(reports), 1)
            report = json.loads(reports[0].read_text())
            self.assertEqual(report["error"], "private-startup-value")
            self.assertEqual(report["sessions"], [])


if __name__ == "__main__":
    unittest.main()
