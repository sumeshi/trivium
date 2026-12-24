"""Test the WebView2 attach contract and owned process cleanup on any host."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import io
from contextlib import redirect_stdout
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Thread, Timer
from urllib.error import URLError
import unittest
from unittest.mock import Mock, patch

from row_navigation import WebView
from native_file_picker import _OwnedDialog, _confirm_gtk, _windows_save_action
from runtime import ApplicationSession, isolated_environment, debuggable_webview, emit_failure_annotation, _select_windows_main_window, _cleanup_workspace, native_workspace, PickerStep, PickerTimeout, native_app_data_root, resolve_app_data_directory, APP_DATA_ROOT_ENV, NATIVE_WORKSPACE_MARKER, NATIVE_WORKSPACE_MARKER_BYTES, mark_native_workspace, validate_native_app_data_root


class Process:
    def __init__(self, code=None):
        self.code = code

    def poll(self):
        return self.code


class WorkspaceCleanupTests(unittest.TestCase):
    @staticmethod
    def locked(code):
        error = PermissionError("The owned WebView2 profile is still in use")
        error.winerror = code
        return error

    def test_windows_retries_only_transient_profile_sharing_violations(self):
        for code in (32, 33):
            with self.subTest(winerror=code):
                directory = Mock()
                directory.cleanup.side_effect = [self.locked(code), None]
                with patch('runtime.time.monotonic', side_effect=[0, .05]), patch('runtime.time.sleep') as sleep:
                    _cleanup_workspace(directory, platform='nt')
                self.assertEqual(directory.cleanup.call_count, 2)
                sleep.assert_called_once_with(.1)

    def test_persistent_lock_fails_at_the_deadline_instead_of_being_ignored(self):
        directory = Mock()
        error = self.locked(32)
        directory.cleanup.side_effect = error
        with patch('runtime.time.monotonic', side_effect=[0, .05, .2]), patch('runtime.time.sleep') as sleep:
            with self.assertRaises(PermissionError) as failure:
                _cleanup_workspace(directory, platform='nt', timeout=.1)
        self.assertIs(failure.exception, error)
        self.assertEqual(directory.cleanup.call_count, 2)
        sleep.assert_called_once_with(.05)

    def test_other_errors_and_non_windows_locks_fail_without_retry(self):
        for platform, error in [('nt', self.locked(5)), ('posix', self.locked(32)), ('nt', OSError('unrelated IO failure'))]:
            with self.subTest(platform=platform, error=type(error).__name__):
                directory = Mock()
                directory.cleanup.side_effect = error
                with patch('runtime.time.sleep') as sleep, self.assertRaises(type(error)) as failure:
                    _cleanup_workspace(directory, platform=platform)
                self.assertIs(failure.exception, error)
                directory.cleanup.assert_called_once_with()
                sleep.assert_not_called()

    def test_workspace_cleans_real_files_and_preserves_a_body_failure(self):
        with self.assertRaisesRegex(ValueError, 'scenario failed'):
            with native_workspace(prefix='trivium-cleanup-test-') as name:
                root = Path(name)
                (root / 'profile.log').write_text('fixture', encoding='utf-8')
                raise ValueError('scenario failed')
        self.assertFalse(root.exists())

    @unittest.skipIf(os.name == 'nt', 'Creating filesystem links on Windows can require a privilege')
    def test_workspace_returns_the_canonical_picker_path_through_a_temp_alias(self):
        with tempfile.TemporaryDirectory() as outer:
            real = Path(outer) / 'actual'
            real.mkdir()
            alias = Path(outer) / 'alias'
            alias.symlink_to(real, target_is_directory=True)
            with patch.object(tempfile, 'tempdir', str(alias)):
                with native_workspace(prefix='trivium-picker-') as name:
                    self.assertEqual(Path(name).parent, real.resolve())
                self.assertFalse(Path(name).exists())

    @unittest.skipUnless(os.name == 'nt', 'Windows enforces delete sharing on an open profile file')
    def test_real_windows_profile_handle_can_close_after_cleanup_starts(self):
        with tempfile.TemporaryDirectory() as outer:
            directory = tempfile.TemporaryDirectory(dir=outer)
            root = Path(directory.name)
            path = root / 'profile.log'
            path.write_text('fixture', encoding='utf-8')
            stream = path.open('rb')
            released = Timer(.2, stream.close)
            released.start()
            try:
                _cleanup_workspace(directory)
                self.assertFalse(root.exists())
            finally:
                stream.close()
                released.join(timeout=2)
                directory.cleanup()


class RuntimeTests(unittest.TestCase):
    def test_isolated_environment_places_app_data_under_the_workspace_root(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            environment = isolated_environment(root)
            expected = native_app_data_root(root)
            self.assertEqual(environment[APP_DATA_ROOT_ENV], str(expected))
            self.assertTrue(expected.is_relative_to(root.resolve()))
            self.assertTrue(expected.is_dir())
            marker = root.resolve() / NATIVE_WORKSPACE_MARKER
            self.assertEqual(marker.read_bytes(), NATIVE_WORKSPACE_MARKER_BYTES)

    def test_resolved_app_data_directory_must_stay_inside_the_workspace_root(self):
        class FakeWeb:
            def __init__(self, value):
                self.value = value
            def async_script(self, _source):
                return self.value

        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root = Path(directory)
            mark_native_workspace(root)
            expected = native_app_data_root(root)
            expected.mkdir(parents=True, exist_ok=True)
            self.assertEqual(resolve_app_data_directory(FakeWeb({"path": str(expected)}), root), expected)
            for value in [{"error": "denied"}, {}, {"path": str(Path(outside) / "data" / "com.trivium.native-tests")},
                          {"path": str(root / "data" / "other")}]:
                with self.subTest(value=value), self.assertRaises(AssertionError):
                    resolve_app_data_directory(FakeWeb(value), root)

    def test_native_app_data_validation_rejects_missing_markers_and_unsafe_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory)
            with self.assertRaisesRegex(AssertionError, "marker"):
                native_app_data_root(workspace)
            mark_native_workspace(workspace)
            expected = native_app_data_root(workspace)
            self.assertEqual(expected, workspace.resolve() / "data" / "com.trivium.native-tests")
            with self.assertRaisesRegex(AssertionError, "filesystem root"):
                native_app_data_root(Path(workspace.anchor))

            marker = workspace.resolve() / NATIVE_WORKSPACE_MARKER
            for invalid in (b"not-the-test-marker", b"trivium-native-workspace\r\n"):
                marker.write_bytes(invalid)
                with self.assertRaisesRegex(AssertionError, "marker"):
                    native_app_data_root(workspace)
            marker.write_bytes(NATIVE_WORKSPACE_MARKER_BYTES)

            data = workspace / "data"
            data.write_text("not a directory", encoding="utf-8")
            with self.assertRaisesRegex(AssertionError, "directory"):
                native_app_data_root(workspace)
            data.unlink()
            data.mkdir()
            expected.write_text("not a directory", encoding="utf-8")
            with self.assertRaisesRegex(AssertionError, "directory"):
                native_app_data_root(workspace)
            expected.unlink()
            expected.mkdir()
            self.assertEqual(native_app_data_root(workspace), workspace.resolve() / "data" / "com.trivium.native-tests")
            self.assertEqual(validate_native_app_data_root(expected), expected.resolve())
            expected.rmdir()
            with self.assertRaisesRegex(AssertionError, "missing"):
                validate_native_app_data_root(expected)

    @unittest.skipIf(os.name == "nt", "Creating filesystem links on Windows can require a privilege")
    def test_native_app_data_validation_rejects_symlinked_roots_markers_and_directories(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            base, external = Path(directory), Path(outside)
            workspace = base / "workspace"
            workspace.mkdir()
            mark_native_workspace(workspace)
            alias = base / "alias"
            alias.symlink_to(workspace, target_is_directory=True)
            with self.assertRaisesRegex(AssertionError, "symlink"):
                mark_native_workspace(alias)

            marker_target = external / "marker"
            marker_target.write_bytes(NATIVE_WORKSPACE_MARKER_BYTES)
            marker_workspace = base / "marker-workspace"
            marker_workspace.mkdir()
            (marker_workspace / NATIVE_WORKSPACE_MARKER).symlink_to(marker_target)
            with self.assertRaisesRegex(AssertionError, "symlink"):
                mark_native_workspace(marker_workspace)

            data_workspace = base / "data-workspace"
            data_workspace.mkdir()
            mark_native_workspace(data_workspace)
            (data_workspace / "data").symlink_to(external, target_is_directory=True)
            with self.assertRaisesRegex(AssertionError, "symlink"):
                native_app_data_root(data_workspace)

            app_workspace = base / "app-workspace"
            app_workspace.mkdir()
            mark_native_workspace(app_workspace)
            (app_workspace / "data").mkdir()
            (app_workspace / "data" / "com.trivium.native-tests").symlink_to(external, target_is_directory=True)
            with self.assertRaisesRegex(AssertionError, "symlink"):
                native_app_data_root(app_workspace)
            with self.assertRaisesRegex(AssertionError, "symlink"):
                validate_native_app_data_root(app_workspace / "data" / "com.trivium.native-tests")

    def test_gtk_open_retries_only_the_same_pending_focused_chooser(self):
        for done, window, focused, retry in [
            (False, 123, True, True),
            (True, 123, True, False),
            (False, None, True, False),
            (False, 456, True, False),
            (False, 123, False, False),
        ]:
            with self.subTest(done=done, window=window, focused=focused):
                chooser = _OwnedDialog.__new__(_OwnedDialog)
                chooser.window, chooser.display, chooser.x11 = 123, None, Mock()
                chooser.x11.XkbKeycodeToKeysym.return_value = 0xFF0D
                chooser.find = Mock(return_value=window)
                chooser._focus = Mock()
                chooser._inside = Mock(return_value=focused)
                chooser._emit = Mock()
                chooser.accept_replacement = Mock()
                with patch("native_file_picker.time.monotonic", side_effect=[0, 1]):
                    _confirm_gtk(chooser, lambda: {"done": done}, overwrite=False)
                self.assertEqual(chooser.find.call_count, int(not done))
                self.assertEqual(chooser._emit.call_count, 2 if retry else 0)
                chooser.accept_replacement.assert_not_called()
                if not focused or window != chooser.window:
                    with self.assertRaisesRegex(AssertionError, "retain keyboard focus"):
                        chooser._key(0xFF0D)
                    chooser._emit.assert_not_called()

    def test_native_save_scopes_filename_and_overwrite_to_the_same_owned_fixture(self):
        fixture = Path("private fixture [01] $events.csv")
        with patch.dict(os.environ, {"SystemRoot": "Windows"}), \
                patch("native_file_picker.subprocess.run") as run:
            run.return_value = subprocess.CompletedProcess([], 0, stdout=b"")
            for step, action in [(PickerStep.FILENAME, "Filename"), (PickerStep.REPLACE, "Replace")]:
                _windows_save_action(123, 456, fixture, step)
                arguments = run.call_args.args[0]
                self.assertEqual(Path(arguments[arguments.index("-File") + 1]).name, "windows_save_dialog.ps1")
                self.assertIn("-STA", arguments)
                self.assertEqual(arguments[-4:], ["123", "456", str(fixture), action])
            run.return_value = subprocess.CompletedProcess([], 4, stdout=b'{"filenameFields":2,"foreground":1,"value":"private"}',
                                                          stderr=b"private fixture")
            with self.assertRaises(PickerTimeout) as result:
                _windows_save_action(123, 456, fixture, PickerStep.FILENAME)
            self.assertIn("filenameFields=2", str(result.exception))
            self.assertIn("foreground=1", str(result.exception))
            self.assertNotIn("private", str(result.exception))
            run.return_value = subprocess.CompletedProcess([], 4, stdout=b'{"modalHandle":1,"mnemonic":1,"value":"private"}')
            with self.assertRaises(PickerTimeout) as result:
                _windows_save_action(123, 456, fixture, PickerStep.REPLACE)
            self.assertIn("confirm replacement (modalHandle=1, mnemonic=1)", str(result.exception))
            self.assertNotIn("private", str(result.exception))

    @staticmethod
    def window(**changes):
        return {"handle": 0x123456789, "pid": 42, "visible": True, "is_root": True,
                "owned_popup": False, "caption": True, "child": False, "tool": False,
                "title_matches": True, "class_name": "Tauri Window", "client_width": 1280,
                "client_height": 827, **changes}

    def test_windows_main_window_ignores_owned_helpers_and_other_processes(self):
        main = self.window()
        helpers = [self.window(handle=index, **changes) for index, changes in enumerate([
            {"class_name": "IME"}, {"class_name": "Chrome_WidgetWin_0", "caption": False},
            {"tool": True}, {"owned_popup": True}, {"visible": False}, {"title_matches": False},
            {"pid": 99},
        ])]
        self.assertEqual(_select_windows_main_window(helpers + [main], 42), main["handle"])

    def test_windows_main_window_requires_every_primary_window_constraint(self):
        for changes in [{"visible": False}, {"is_root": False}, {"owned_popup": True}, {"caption": False},
                        {"child": True}, {"tool": True}, {"title_matches": False}, {"class_name": "Window Class"},
                        {"client_width": 299}, {"client_height": 199}, {"pid": 99}]:
            with self.subTest(changes=changes), patch.dict(os.environ, {"GITHUB_ACTIONS": "false"}):
                with self.assertRaisesRegex(AssertionError, '"matching_main":0'):
                    _select_windows_main_window([self.window(**changes)], 42)

    def test_windows_main_window_rejects_ambiguity_instead_of_guessing(self):
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "false"}):
            with self.assertRaisesRegex(AssertionError, '"matching_main":2'):
                _select_windows_main_window([self.window(), self.window(handle=7, client_width=900)], 42)

    def test_windows_lookup_annotation_contains_only_fixed_numeric_counts(self):
        windows = [self.window(class_name="private\\user%title\n"), self.window(pid=99)]
        output = io.StringIO()
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), redirect_stdout(output):
            with self.assertRaises(AssertionError) as failure:
                _select_windows_main_window(windows, 42)
        self.assertEqual(output.getvalue(), "::error title=Native window lookup::owned_total=1, owned_visible=1, titled_trivium=1, unowned=1, caption=1, class_matches=0, candidates=0\n")
        self.assertNotIn("private", str(failure.exception))
        self.assertNotIn(str(0x123456789), str(failure.exception))
        output = io.StringIO()
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "false"}), redirect_stdout(output):
            with self.assertRaises(AssertionError):
                _select_windows_main_window(windows, 42)
        self.assertEqual(output.getvalue(), "")

    def test_linux_retains_the_tauri_driver_launch_contract(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            environment = isolated_environment(root)
            with patch('runtime.start_driver') as start:
                binary = root / 'trivium'
                app = ApplicationSession(binary, environment, root, platform='posix')
                self.assertEqual(app.capabilities, {'tauri:options': {'application': str(binary)}})
                app.close()
                start.assert_not_called()

    def test_windows_attaches_to_the_real_endpoint_and_owns_only_its_application(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            environment = isolated_environment(root)
            environment['WEBVIEW2_ADDITIONAL_BROWSER_ARGUMENTS'] = '--disable-features=Example'
            environment['WEBVIEW2_USER_DATA_FOLDER'] = 'unrelated-host-profile'
            runtime = root / 'runtime'
            runtime.mkdir()
            (runtime / 'msedgewebview2.exe').touch()
            environment['TRIVIUM_WEBVIEW2_RUNTIME_DIRECTORY'] = str(runtime)
            original = dict(environment)
            process = Process()
            server = None
            child = {}

            class Handler(BaseHTTPRequestHandler):
                def do_GET(self):
                    payload = {
                        '/json/version': {'Browser': 'Edg/145.1.2.3'},
                        '/json/list': [{'type': 'webview', 'url': 'http://tauri.localhost', 'webSocketDebuggerUrl': 'ws://127.0.0.1/devtools/page/test'}],
                        '/status': {'value': {'ready': True}},
                    }[self.path]
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.end_headers()
                    self.wfile.write(json.dumps(payload).encode())

                def log_message(self, *args):
                    pass

            def start(command, env, log):
                nonlocal server
                child.update(env)
                self.assertEqual(command, [str(root / 'debug' / 'trivium.exe')])
                port = int(env['TRIVIUM_NATIVE_DEBUG_PORT'])
                server = ThreadingHTTPServer(('127.0.0.1', port), Handler)
                server.daemon_threads = True
                Thread(target=server.serve_forever, daemon=True).start()
                return process

            def stop(owned):
                self.assertIs(owned, process)
                server.shutdown()
                server.server_close()

            # Both owned automation endpoints must stay local even when a machine has
            # proxy settings without a localhost exclusion.
            proxy = {'HTTP_PROXY': 'http://127.0.0.1:1', 'http_proxy': 'http://127.0.0.1:1',
                     'NO_PROXY': '', 'no_proxy': ''}
            with patch.dict(os.environ, proxy), patch('runtime.start_driver', start), \
                    patch('runtime.stop_driver', side_effect=stop) as stop_owned:
                app = ApplicationSession(root / 'debug' / 'trivium.exe', environment, root / 'evidence', platform='nt')
                self.assertEqual(app.capabilities['browserName'], 'webview2')
                self.assertNotIn('tauri:options', app.capabilities)
                self.assertNotIn('binary', app.capabilities['ms:edgeOptions'])
                port = server.server_port
                self.assertEqual(app.capabilities['ms:edgeOptions']['debuggerAddress'], f'127.0.0.1:{port}')
                with patch('urllib.request._opener', None):
                    self.assertEqual(WebView(port).request('GET', '/status'), {'ready': True})
                self.assertEqual(child['WEBVIEW2_BROWSER_EXECUTABLE_FOLDER'], str(runtime))
                self.assertEqual(child['TRIVIUM_NATIVE_PROFILE'], str(Path(environment['LOCALAPPDATA']) / 'native-webview-profile'))
                self.assertEqual(child[APP_DATA_ROOT_ENV], str(native_app_data_root(root)))
                self.assertNotIn('WEBVIEW2_USER_DATA_FOLDER', child)
                self.assertNotIn('WEBVIEW2_ADDITIONAL_BROWSER_ARGUMENTS', child)
                self.assertEqual(environment, original)
                self.assertEqual(app.details, {'mode': 'webview2-attach', 'browser': 'Edg/145.1.2.3'})
                app.close()
                app.close()
                stop_owned.assert_called_once_with(process)

    def test_startup_exit_is_reported_and_the_owned_process_is_cleaned(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            process = Process(17)
            with patch('runtime.start_driver', return_value=process), patch('runtime.stop_driver') as stop:
                with self.assertRaisesRegex(AssertionError, 'exited with code 17.*application.log'):
                    ApplicationSession(root / 'debug' / 'trivium.exe', isolated_environment(root), root, platform='nt')
                stop.assert_called_once_with(process)
                self.assertTrue((root / 'application.log').exists())

    def test_attach_needs_a_view_websocket_but_not_a_browser_websocket(self):
        version = {'Browser': 'Edg/145.1.2.3'}
        for kind in ('page', 'webview'):
            self.assertTrue(debuggable_webview(version, [{'type': kind, 'webSocketDebuggerUrl': 'ws://127.0.0.1/devtools/page/test'}]))
        self.assertFalse(debuggable_webview(version, [{'type': 'worker', 'webSocketDebuggerUrl': 'ws://127.0.0.1/devtools/worker/test'}]))
        self.assertFalse(debuggable_webview(version, [{'type': 'page'}]))
        self.assertFalse(debuggable_webview({}, [{'type': 'page', 'webSocketDebuggerUrl': 'ws://127.0.0.1/devtools/page/test'}]))

    def test_failure_annotation_is_bounded_escaped_and_omits_uncontrolled_logs(self):
        with patch.dict(os.environ, {'GITHUB_ACTIONS': 'true'}):
            output = io.StringIO()
            with redirect_stdout(output):
                emit_failure_annotation(AssertionError('Native app failed100%\r\nnext'))
            self.assertEqual(output.getvalue(), '::error title=Native smoke::Native app failed100%25%0D%0Anext\n')
            output = io.StringIO()
            with redirect_stdout(output):
                emit_failure_annotation(RuntimeError('private output that must not be published'))
            self.assertNotIn('private output', output.getvalue())

    def test_timeout_reports_only_safe_probe_metadata(self):
        app = object.__new__(ApplicationSession)
        app.process = Process()

        class Response(io.BytesIO):
            status = 200

        def endpoint(request, timeout):
            value = ({'Browser': 'Edg/145.1.2.3', 'secret': 'never-print-this'}
                     if request.endswith('/json/version') else
                     [{'type': 'webview', 'url': 'http://private.invalid/?secret=never-print-this'}])
            return Response(json.dumps(value).encode())

        with patch('runtime.open_loopback', side_effect=endpoint), patch('runtime.time.monotonic', side_effect=[0, .01, 1]), patch('runtime.time.sleep'):
            with self.assertRaises(AssertionError) as failure:
                app._wait_for_debugging(12345, timeout=1)
        message = str(failure.exception)
        self.assertIn('"version_http":200', message)
        self.assertIn('"list_http":200', message)
        self.assertIn('"target_count":1', message)
        self.assertIn('"target_types":["webview"]', message)
        self.assertNotIn('private.invalid', message)
        self.assertNotIn('never-print-this', message)

    def test_probe_does_not_keep_an_old_errno_after_a_different_failure(self):
        app = object.__new__(ApplicationSession)
        diagnostic = {}
        refused = URLError(OSError(10061, 'private-first-error'))
        timeout = URLError(TimeoutError('private-next-error'))
        with patch('runtime.open_loopback', side_effect=[refused, timeout]):
            app._probe(12345, 'list', diagnostic)
            self.assertEqual(diagnostic['list_error_number'], 10061)
            app._probe(12345, 'list', diagnostic)
        self.assertNotIn('list_error_number', diagnostic)
        self.assertEqual(diagnostic['list_error'], 'TimeoutError')
        self.assertNotIn('private', json.dumps(diagnostic))

    def test_windows_refuses_a_release_binary_before_launch(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch('runtime.start_driver') as start:
                with self.assertRaisesRegex(AssertionError, 'debug test binary.*production executable'):
                    ApplicationSession(root / 'release' / 'trivium.exe', isolated_environment(root), root, platform='nt')
                start.assert_not_called()

    def test_windows_requires_an_absolute_isolated_app_data_root_before_launch(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for value in [None, 'relative/app-data']:
                with self.subTest(value=value), patch('runtime.start_driver') as start:
                    environment = isolated_environment(root)
                    if value is None:
                        environment.pop(APP_DATA_ROOT_ENV)
                    else:
                        environment[APP_DATA_ROOT_ENV] = value
                    with self.assertRaisesRegex(AssertionError, 'absolute TRIVIUM_NATIVE_APP_DATA_ROOT'):
                        ApplicationSession(root / 'debug' / 'trivium.exe', environment, root, platform='nt')
                    start.assert_not_called()

    def test_windows_requires_a_marked_isolated_app_data_root_before_launch(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root, external = Path(directory), Path(outside)
            environment = isolated_environment(root)
            unmarked = external / "workspace"
            (unmarked / "data" / "com.trivium.native-tests").mkdir(parents=True)
            invalid = [
                root,
                root / "data",
                Path(root.anchor),
                unmarked / "data" / "com.trivium.native-tests",
                external / "elsewhere" / "com.trivium.native-tests",
            ]
            for value in invalid:
                with self.subTest(value=value), patch('runtime.start_driver') as start:
                    invalid_environment = dict(environment, **{APP_DATA_ROOT_ENV: str(value)})
                    with self.assertRaisesRegex(AssertionError, 'isolated TRIVIUM_NATIVE_APP_DATA_ROOT'):
                        ApplicationSession(root / 'debug' / 'trivium.exe', invalid_environment, root, platform='nt')
                    start.assert_not_called()

    def test_runtime_pin_must_exist_before_spawning_the_application(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            env = isolated_environment(root)
            env['TRIVIUM_WEBVIEW2_RUNTIME_DIRECTORY'] = str(root / 'missing')
            with patch('runtime.start_driver') as start:
                with self.assertRaisesRegex(AssertionError, 'Selected WebView2 runtime is missing'):
                    ApplicationSession(root / 'debug' / 'trivium.exe', env, root, platform='nt')
                start.assert_not_called()


if __name__ == '__main__':
    unittest.main()
