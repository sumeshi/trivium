"""Exercise the bundled Python client with deterministic fake CLIs."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("trivium_automate", ROOT / "examples/automate.py")
automate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(automate)


class FakeStream:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class BrokenStdin(FakeStream):
    def close(self):
        self.closed = True
        raise BrokenPipeError("child exited")


class FakeProcess:
    def __init__(self, stdin=None, timeout=False):
        self.stdin = stdin
        self.stdout = FakeStream()
        self.timeout = timeout
        self.waited = []
        self.killed = False

    def wait(self, timeout=None):
        self.waited.append(timeout)
        if timeout is not None and self.timeout:
            raise subprocess.TimeoutExpired("fake-cli", timeout)
        return 0

    def kill(self):
        self.killed = True

    def poll(self):
        return 0


class ExitCleanupTests(unittest.TestCase):
    @staticmethod
    def engine_for(process):
        engine = automate.Trivium.__new__(automate.Trivium)
        engine.process = process
        return engine

    def test_broken_pipe_on_stdin_close_still_waits_and_closes_stdout(self):
        process = FakeProcess(stdin=BrokenStdin())
        self.engine_for(process).__exit__(None, None, None)
        self.assertTrue(process.stdin.closed)
        self.assertEqual(process.waited, [10])
        self.assertFalse(process.killed)
        self.assertTrue(process.stdout.closed)

    def test_cleanup_timeout_kills_reaps_and_closes_stdout(self):
        process = FakeProcess(timeout=True)
        self.engine_for(process).__exit__(None, None, None)
        self.assertTrue(process.killed)
        self.assertEqual(process.waited, [10, None])
        self.assertTrue(process.stdout.closed)


class ClientTests(unittest.TestCase):
    def test_invalid_targets_fail_before_opening_a_workspace(self):
        for args in (["--source", ""], ["--project", ""], ["--project", "id", "--source", "log.csv"]):
            with self.subTest(args=args):
                result = subprocess.run(
                    [sys.executable, str(ROOT / "examples/automate.py"), "--workspace", "unused",
                     "--cli", "missing-cli", *args], capture_output=True,
                )
                self.assertEqual(result.returncode, 2, result.stderr)

    def test_client_accepts_the_current_build_and_other_patches(self):
        version = json.loads((ROOT / "package.json").read_text())["version"]
        self.assertIsNotNone(automate.RELEASE.fullmatch(version))
        self.assertIsNotNone(automate.RELEASE.fullmatch(version.rsplit(".", 1)[0] + ".123"))


@unittest.skipIf(os.name == "nt", "Fake CLI executables use a POSIX shebang")
class ProtocolTests(unittest.TestCase):
    def fake_cli(self, directory, body):
        path = Path(directory) / "fake-cli"
        path.write_text(f"#!{sys.executable}\n{body}", encoding="utf-8")
        path.chmod(0o755)
        return str(path)

    def test_idless_request_too_large_error_is_surfaced_without_protocol_noise(self):
        body = """import json, sys
for line in sys.stdin:
    request = json.loads(line)
    print(json.dumps({"version": request["version"], "id": None, "ok": False,
                      "error": {"code": "request_too_large", "message": "Request exceeds the 8 MiB limit."}}), flush=True)
"""
        with tempfile.TemporaryDirectory() as directory:
            executable = self.fake_cli(directory, body)
            with automate.Trivium(executable, str(Path(directory) / "workspace")) as engine:
                with self.assertRaisesRegex(
                    RuntimeError, r"^request_too_large: Request exceeds the 8 MiB limit\.$"
                ):
                    engine.call("hello")

    def test_rejects_malformed_version_and_id_types(self):
        for response in [
            {"version": "0.7.0", "id": 1, "ok": True, "result": {}},
            {"version": True, "id": 1, "ok": True, "result": {}},
            {"version": 1.0, "id": 1, "ok": True, "result": {}},
            {"version": automate.CLIENT_VERSION, "id": True, "ok": True, "result": {}},
            {"version": automate.CLIENT_VERSION, "id": 1.0, "ok": True, "result": {}},
            {"version": automate.CLIENT_VERSION, "id": "1", "ok": True, "result": {}},
            {"version": automate.CLIENT_VERSION, "id": True, "ok": False,
             "error": {"code": "invalid_request", "message": "bad"}},
            {"version": automate.CLIENT_VERSION, "id": 1.0, "ok": False,
             "error": {"code": "invalid_request", "message": "bad"}},
        ]:
            with self.subTest(response=response), tempfile.TemporaryDirectory() as directory:
                body = (
                    "import json, sys\n"
                    "sys.stdin.readline()\n"
                    f"print(json.dumps({response!r}), flush=True)\n"
                )
                executable = self.fake_cli(directory, body)
                with automate.Trivium(executable, str(Path(directory) / "workspace")) as engine:
                    with self.assertRaisesRegex(RuntimeError, "Unexpected Trivium protocol response"):
                        engine.call("hello")

    def test_call_returns_result_and_top_level_warnings(self):
        body = """import json, sys
for line in sys.stdin:
    request = json.loads(line)
    if request["method"] == "list":
        response = {"version": request["version"], "id": request["id"], "ok": True, "result": [],
                    "warnings": [{"project_id": "abc", "message": "Cannot read saved case"}]}
    else:
        response = {"version": request["version"], "id": request["id"], "ok": True, "result": {"engineVersion": request["version"]}}
    print(json.dumps(response), flush=True)
"""
        with tempfile.TemporaryDirectory() as directory:
            executable = self.fake_cli(directory, body)
            with automate.Trivium(executable, str(Path(directory) / "workspace")) as engine:
                self.assertEqual(engine.call("list"), {
                    "result": [],
                    "warnings": [{"project_id": "abc", "message": "Cannot read saved case"}],
                })
                self.assertEqual(engine.call("hello"), {
                    "result": {"engineVersion": automate.CLIENT_VERSION},
                    "warnings": [],
                })

            result = subprocess.run(
                [sys.executable, str(ROOT / "examples/automate.py"),
                 "--cli", executable, "--workspace", str(Path(directory) / "workspace")],
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("trivium warning [abc]: Cannot read saved case", result.stderr)
            self.assertIn("No saved cases", result.stdout)

    def test_redirected_query_preserves_unicode_and_explicit_target(self):
        body = """import json, sys
for line in sys.stdin.buffer:
    request = json.loads(line)
    assert request["method"] == "query"
    print(json.dumps({"version": request["version"], "id": request["id"], "ok": True,
                      "result": request["params"]}), flush=True)
"""
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                [sys.executable, str(ROOT / "examples/automate.py"), "--workspace", directory,
                 "--cli", self.fake_cli(directory, body), "--project", "chosen", "--search", "résumé 調査"],
                env={**os.environ, "PYTHONIOENCODING": "cp1252"}, capture_output=True, check=True,
            )
            self.assertEqual(json.loads(result.stdout), {"projectId": "chosen", "search": "résumé 調査"})

    def test_unexpected_eof_and_early_exit_clean_up_the_child(self):
        body = """import sys
sys.stdin.readline()
sys.exit(3)
"""
        with tempfile.TemporaryDirectory() as directory:
            executable = self.fake_cli(directory, body)
            with automate.Trivium(executable, str(Path(directory) / "workspace")) as engine:
                with self.assertRaisesRegex(RuntimeError, "closed the protocol stream"):
                    engine.call("hello")
            self.assertEqual(engine.process.returncode, 3)
            self.assertTrue(engine.process.stdout.closed)

    def test_early_exit_during_write_does_not_leak_broken_pipe(self):
        body = """import sys
sys.exit(4)
"""
        with tempfile.TemporaryDirectory() as directory:
            executable = self.fake_cli(directory, body)
            with automate.Trivium(executable, str(Path(directory) / "workspace")) as engine:
                with self.assertRaises(RuntimeError) as caught:
                    engine.call("hello")
                self.assertRegex(
                    str(caught.exception),
                    r"closed the protocol stream|exited before accepting the request",
                )
            self.assertEqual(engine.process.returncode, 4)
            self.assertTrue(engine.process.stdout.closed)


if __name__ == "__main__":
    unittest.main()
