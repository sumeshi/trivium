"""A dependency-free client for Trivium's JSON Lines executable."""

import argparse
import itertools
import json
import re
import subprocess
import sys


CLIENT_VERSION = "0.9.0"
RELEASE = re.compile(re.escape(CLIENT_VERSION.rsplit(".", 1)[0]) + r"\.(?:0|[1-9][0-9]*)")


class Trivium:
    def __init__(self, executable, workspace):
        self.process = subprocess.Popen(
            [executable, "--workspace", workspace],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        self.ids = itertools.count(1)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        try:
            self._close_stdin()
        finally:
            try:
                self._finish_process()
            finally:
                self._close_stdout()

    def _close_stdin(self):
        stream = self.process.stdin
        if stream is None or stream.closed:
            return
        try:
            stream.close()
        except (BrokenPipeError, OSError):
            pass

    def _finish_process(self):
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()

    def _close_stdout(self):
        stream = self.process.stdout
        if stream is None or stream.closed:
            return
        try:
            stream.close()
        except OSError:
            pass

    def _process_exit_detail(self):
        status = self.process.poll()
        if status is None:
            return "see stderr"
        return f"process exited with status {status}; see stderr"

    def call(self, method, params=None):
        """Return {"result": ..., "warnings": [...]} for one successful request.

        Id-less error responses such as request_too_large raise RuntimeError
        with the protocol error code and message.
        """
        request_id = next(self.ids)
        request = {"version": CLIENT_VERSION, "id": request_id, "method": method, "params": params or {}}
        try:
            self.process.stdin.write(json.dumps(request, ensure_ascii=False) + "\n")
            self.process.stdin.flush()
        except (BrokenPipeError, OSError) as error:
            raise RuntimeError(
                f"Trivium exited before accepting the request ({self._process_exit_detail()})"
            ) from error
        line = self.process.stdout.readline()
        if not line:
            raise RuntimeError(
                f"Trivium closed the protocol stream ({self._process_exit_detail()})"
            )
        try:
            response = json.loads(line)
        except json.JSONDecodeError as error:
            raise RuntimeError(f"Invalid JSON from Trivium: {line!r}") from error
        if (
            not isinstance(response, dict)
            or not isinstance(response.get("version"), str)
            or not RELEASE.fullmatch(response["version"])
        ):
            raise RuntimeError("Unexpected Trivium protocol response")
        response_id = response.get("id")
        if response.get("ok") is True:
            if (
                type(response_id) is not type(request_id)
                or response_id != request_id
                or "result" not in response
            ):
                raise RuntimeError("Unexpected Trivium protocol response")
            warnings = response.get("warnings", [])
            if not isinstance(warnings, list):
                raise RuntimeError("Unexpected Trivium protocol response")
            return {"result": response["result"], "warnings": warnings}
        if response.get("ok") is False and (
            response_id is None
            or type(response_id) is type(request_id) and response_id == request_id
        ):
            error = response.get("error")
            if (
                isinstance(error, dict)
                and isinstance(error.get("code"), str)
                and isinstance(error.get("message"), str)
            ):
                raise RuntimeError(f"{error['code']}: {error['message']}")
        raise RuntimeError("Unexpected Trivium protocol response")


def emit_warnings(warnings):
    for warning in warnings:
        if isinstance(warning, dict):
            message = warning.get("message", warning)
            project_id = warning.get("project_id")
        else:
            message = warning
            project_id = None
        prefix = f"trivium warning [{project_id}]" if project_id else "trivium warning"
        print(f"{prefix}: {message}", file=sys.stderr)


def call_result(engine, method, params=None):
    reply = engine.call(method, params)
    emit_warnings(reply["warnings"])
    return reply["result"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", default="trivium-cli")
    parser.add_argument("--workspace", required=True)
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--source", help="Import this CSV/JSON/JSONL source")
    target.add_argument("--project", help="Saved case UUID (defaults to the newest case)")
    parser.add_argument("--search", default="")
    args = parser.parse_args()
    if args.source == "" or args.project == "":
        parser.error("--source and --project cannot be empty")
    with Trivium(args.cli, args.workspace) as engine:
        project = args.project
        if args.source is not None:
            project = call_result(engine, "import", {"path": args.source})["meta"]["id"]
        elif project is None:
            projects = call_result(engine, "list")
            if not projects:
                print("No saved cases. Use --source to import one.")
                return
            project = projects[0]["meta"]["id"]
        result = call_result(engine, "query", {"projectId": project, "search": args.search})
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
