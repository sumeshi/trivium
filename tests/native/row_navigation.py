"""Exercise row navigation in the actual Tauri application.

Build with embedded assets; on Linux run under Xvfb, for example:
  xvfb-run -a python3 tests/native/row_navigation.py --binary target/release/trivium-desktop

Requires tauri-driver and WebKitWebDriver (Linux) or matching msedgedriver
(Windows). Windows checks require a dedicated debug test binary.
Uses only Python's standard library.
Pass --measure for frame and interaction timings in report.json.
Every input, project and annotation belongs to an isolated temporary profile.
Linux apps launch through tauri-driver; Windows test apps launch explicitly
and expose an owned DevTools port for attachment. Both platforms create their
sessions through tauri-driver, then send commands to the owned native WebDriver.
"""
from __future__ import annotations

import argparse
import base64
import csv
from datetime import datetime, timezone
from http.client import HTTPConnection
import json
import math
import os
from pathlib import Path
import re
import socket
import time
import traceback
from typing import Any, Callable
from urllib.error import URLError
import uuid


from runtime import ApplicationSession, IPC_COMMAND_JS, PickerStep, PickerTimeout, emit_failure_annotation, isolated_environment, native_driver_default, native_workspace, press_x11_keys, start_driver, stop_driver


ELEMENT = "element-6066-11e4-a52e-4f735466cecf"


def emit_navigation_failure(progress: dict[str, Any], error: Exception) -> None:
    """Publish fixed checkpoints and code locations, never assertion payloads."""
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return
    label = progress.get("stage", "startup")
    stages = {"startup", "generate fixture", "native import", "open project", "First / Last unfiltered",
              "search keep", "numeric score sort ascending", "numeric score sort descending",
              "rejected jumps preserve query and viewport", "annotation / selected export roundtrip",
              "stale real lookup response", "complete"}
    stage = "unknown checkpoint"
    if isinstance(label, str):
        if label in stages:
            stage = label
        elif re.fullmatch(r"Go original #[0-9,]{1,9}", label):
            stage = "Go original row"
        elif re.fullmatch(r"filtered descending Go original #[0-9,]{1,9}", label):
            stage = "filtered descending Go original row"
    kind = type(error).__name__
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,79}", kind):
        kind = "Exception"
    native = Path(__file__).resolve().parent
    location = ""
    for frame, line in traceback.walk_tb(error.__traceback__):
        path = Path(frame.f_code.co_filename).resolve()
        if path.parent == native and re.fullmatch(r"[a-z_][a-z0-9_]{0,63}\.py", path.name):
            if (isinstance(error, PickerTimeout) and location
                    and path.name == "row_navigation.py" and frame.f_code.co_name == "wait_for"):
                continue
            location = f" at {path.name}:{line}"
    rows = progress.get("rows")
    count = f"; rows={rows}" if type(rows) is int and 100 <= rows <= 2_000_000 else ""
    detail = f"; {error.detail}" if isinstance(error, PickerTimeout) else ""
    message = f"Native navigation failed: {stage}{count} ({kind}{location}){detail}"
    message = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    print(f"::error title=Native navigation::{message}", flush=True)


def free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def wait_for(read: Callable[[], Any], ready: Callable[[Any], bool], label: str | PickerStep, timeout: float = 60) -> Any:
    deadline = time.monotonic() + timeout
    last: Any = None
    while time.monotonic() < deadline:
        last = read()
        if ready(last):
            return last
        time.sleep(.05)
    if isinstance(label, PickerStep):
        raise PickerTimeout(label, last)
    raise AssertionError(f"Timed out: {label}; last observation: {json.dumps(last, ensure_ascii=False)}")


def completed_ipc(entries: list[dict[str, Any]], after: float, expected: dict[str, Any]) -> dict[str, Any] | None:
    """Require the newest matching request to finish, even if its rows were already visible."""
    for entry in reversed(entries):
        if entry.get("started", -1) < after or any(entry["request"].get(key) != value for key, value in expected.items()):
            continue
        if entry.get("error"):
            raise AssertionError(f"Expected native operation failed: {json.dumps(entry, ensure_ascii=False)}")
        return entry if "result" in entry else None
    return None


class WebView:
    def __init__(self, port: int):
        self.connection: HTTPConnection | None = None
        self.set_port(port)
        self.session: str | None = None
        self.application: ApplicationSession | None = None
        self.transport_retries: list[str] = []

    def set_port(self, port: int) -> None:
        if self.connection is not None:
            self.connection.close()
        self.connection = HTTPConnection("127.0.0.1", port, timeout=600)

    def request(self, method: str, path: str, body: Any = None) -> Any:
        encoded = None if body is None else json.dumps(body).encode("utf-8")
        connection = self.connection
        try:
            if connection.sock is None:
                # A Windows client can temporarily run out of local ports. Only
                # reconnect here, while no command bytes have been sent.
                for attempt in range(3):
                    try:
                        connection.connect()
                        break
                    except OSError as error:
                        if getattr(error, "winerror", None) != 10048 or attempt == 2:
                            raise
                        self.transport_retries.append("connect: WSAEADDRINUSE")
                        time.sleep(.1)
            connection.request(method, path, encoded, {"Content-Type": "application/json"})
            with connection.getresponse() as response:
                if not 200 <= response.status < 300:
                    detail = response.read(65536).decode("utf-8", errors="replace")
                    raise AssertionError(f"WebDriver {method} {path}: {detail}")
                return json.load(response).get("value")
        except Exception:
            connection.close()
            raise

    def route(self, suffix: str) -> str:
        assert self.session is not None
        return f"/session/{self.session}/{suffix}"

    def script(self, source: str, *args: Any) -> Any:
        return self.request("POST", self.route("execute/sync"), {"script": source, "args": list(args)})

    def async_script(self, source: str, *args: Any) -> Any:
        return self.request("POST", self.route("execute/async"), {"script": source, "args": list(args)})

    def command(self, name: str, payload: dict[str, Any] | None = None, *, request: bool = False) -> Any:
        # Fixture setup uses the same user-approved files as the application.
        # Permission boundary checks invoke IPC directly to verify refusals.
        from native_file_picker import approve_test_input, approve_test_output
        if name == "create_project":
            approve_test_input(self, Path(payload["path"]))
        elif name == "export_project":
            approve_test_output(self, Path(payload["destination"]), "project", payload["projectId"])
        args = {} if payload is None else {"request" if request else "payload": payload}
        value = self.async_script(
            "const done=arguments[arguments.length-1];"
            "window.__TAURI_INTERNALS__.invoke(arguments[0],arguments[1])"
            ".then(result=>done({ok:true,result}),error=>done({ok:false,error:String(error)}));",
            name, args,
        )
        assert value["ok"], (name, value)
        return value.get("result")

    def create_project_with_details(self, source: Path) -> dict[str, Any]:
        meta = self.command("create_project", {"path": str(source)})["meta"]
        assert "columns" not in meta and "import_report" not in meta
        return self.command("load_project", {"projectId": meta["id"]}, request=True)["project"]

    def saved_projects(self) -> list[dict[str, Any]]:
        listing = self.command("list_projects")
        assert not listing["warnings"], listing["warnings"]
        return listing["projects"]

    def element(self, selector: str) -> dict[str, str]:
        return self.request("POST", self.route("element"), {"using": "css selector", "value": selector})

    def click(self, element: dict[str, str]) -> None:
        self.request("POST", self.route(f"element/{element[ELEMENT]}/click"), {})

    def press(self, key: str, count: int = 1, *, modifier: str | None = None) -> None:
        if count < 1:
            return
        if os.name != "nt" and key == "\ue00c" and not modifier:
            # WebKit can drop Escape keydown from WebDriver actions.
            press_x11_keys([0xFF1B] * count)
            return
        actions = [{"type": "keyDown", "value": key}, {"type": "keyUp", "value": key}] * count
        if modifier:
            code = {"shift": "\ue008", "ctrl": "\ue009", "alt": "\ue00a"}[modifier]
            actions = [{"type": "keyDown", "value": code}, *actions, {"type": "keyUp", "value": code}]
        self.request("POST", self.route("actions"), {"actions": [{"type": "key", "id": "keyboard", "actions": actions}]})

    def input(self, selector: str, text: str, *, enter: bool = False) -> None:
        element = self.element(selector)
        self.request("POST", self.route(f"element/{element[ELEMENT]}/clear"), {})
        self.request("POST", self.route(f"element/{element[ELEMENT]}/value"),
                     {"text": text + ("\ue007" if enter else "")})

    def button(self, text: str, container: str = ".row-jump") -> None:
        if text == "Go" and container == ".row-jump":
            # Row navigation is submitted with Enter; there is no Go button.
            element = self.element('.row-jump input[type="number"]')
            self.request("POST", self.route(f"element/{element[ELEMENT]}/value"), {"text": "\ue007"})
            return
        element = wait_for(
            lambda: self.script(
                "return [...document.querySelectorAll(arguments[0]+' button')]"
                ".find(e=>(e.textContent.trim()===arguments[1]||e.getAttribute('aria-label')===arguments[1]"
                "||e.title===({Go:'Find this original row within the current filtered and sorted result',"
                "First:'First row in the current result',Last:'Last row in the current result'}[arguments[1]]))"
                "&&!e.disabled&&e.getClientRects().length)??null;",
                container, text,
            ), bool, f"enabled {text} button",
        )
        self.click(element)

    def read_only_script(self, source: str) -> Any:
        """Only replay DOM observations; a dropped response may follow a successful command."""
        for attempt in range(3):
            try:
                return self.script(source)
            except OSError as error:
                reason = error.reason if isinstance(error, URLError) else error
                if attempt == 2 or not isinstance(reason, (ConnectionAbortedError, ConnectionRefusedError, ConnectionResetError)):
                    raise
                self.transport_retries.append(type(reason).__name__)
                time.sleep(.1)
        raise AssertionError("Unreachable")

    READ_VIEW_JS = r"""
        const readView=()=>{
          const input=document.querySelector('.row-jump input');
          const boundary=[...document.querySelectorAll('.row-jump [aria-label="First"],.row-jump [aria-label="Last"]')];
          const trace=window.__navigationIpc??window.__workspaceIpc??[];
          const latestQuery=trace.findLast(entry=>entry.name==='query_project_rows');
          const navigation={lookup_busy:input?.getAttribute('aria-busy')==='true',
            input_disabled:input?.disabled??true,boundaries_disabled:boundary.map(e=>e.disabled),
            loading_rows:document.querySelectorAll('.data-row.loading').length,
            latest_query:latestQuery?{request:latestQuery.request,responded:'result' in latestQuery,failed:!!latestQuery.error}:null};
          const viewport=document.querySelector('.virtual-viewport');
          const count=document.querySelector('.table-meta-left strong');
          if(!viewport||!count)return {ready:false,navigation};
          const box=viewport.getBoundingClientRect();
          const top=box.top+viewport.clientTop,bottom=top+viewport.clientHeight;
          const rows=[...viewport.querySelectorAll('.data-row')].map(row=>{
            const r=row.getBoundingClientRect();
            const text=row.querySelector('.cell.index')?.textContent.trim()??'';
            const parsed=text.replaceAll(',','');
            return {id:/^\d+$/.test(parsed)?Number(parsed):null,top:r.top,bottom:r.bottom,height:r.height,
              source:row.querySelector('.cell.stickyData')?.textContent.trim()??'',
              flags:[...row.querySelectorAll('.flag-buttons button')].map(e=>e.getAttribute('aria-label')),
              memo:row.querySelector('.memo-button')?.textContent.trim()??'',
              critical:!!row.querySelector('.flag-critical.selected')};
          });
          const selected=[...document.querySelectorAll('.data-header button[aria-pressed=true]')]
            .map(e=>e.textContent.trim());
          return {ready:true,navigation,total:Number(count.textContent.replaceAll(',','')),top,bottom,
            viewportHeight:viewport.clientHeight,scrollTop:viewport.scrollTop,
            scrollHeight:viewport.scrollHeight,rows,selected,
            search:document.querySelector('[aria-label="Search rows"]')?.value??'',
            goInput:document.querySelector('.row-jump input')?.value??'',
            toast:document.querySelector('.toast[role=status],.toast[role=alert]')?.textContent.trim()??''};
        };
    """

    def view(self) -> dict[str, Any]:
        return self.read_only_script(self.READ_VIEW_JS + "return readView();")

    def result(self, count: int, target: int | None = None, stride: int = 1) -> dict[str, Any]:
        def good(view: dict[str, Any]) -> bool:
            if not view.get("ready") or view["total"] != count or view["viewportHeight"] <= 0:
                return False
            rows = view["rows"]
            if not rows or any(row["id"] is None for row in rows):
                return False
            visible = [r for r in rows if r["bottom"] > view["top"] + .5 and r["top"] < view["bottom"] - .5]
            if not visible:
                return False
            if target is not None and not any(
                r["id"] == target and r["top"] >= view["top"] - 1 and r["bottom"] <= view["bottom"] + 1
                for r in rows
            ):
                return False
            if visible[0]["top"] > view["top"] + 1:
                return False
            if count * 32 >= view["viewportHeight"] and visible[-1]["bottom"] < view["bottom"] - 1:
                return False
            return True

        view = wait_for(self.view, good, f"{count} results with original #{target} visible")
        ids = [row["id"] for row in view["rows"]]
        assert len(ids) == len(set(ids)), view
        assert all(right - left == stride for left, right in zip(ids, ids[1:])), view
        assert len(ids) <= math.ceil(view["viewportHeight"] / 32) + 64, view
        assert view["scrollHeight"] <= 8_000_002, view
        for index, row in enumerate(view["rows"]):
            assert abs(row["height"] - 32) <= 1, row
            assert row["source"] == f"r-{row['id']:07d}", row
            assert sorted(row["flags"]) == ["Critical", "Safe", "Suspicious"], row
            assert row["memo"], row
            if index:
                assert abs(row["top"] - view["rows"][index - 1]["bottom"]) <= 1, view
        return view

    def go(self, number: int | str, count: int, stride: int = 1, *, enter: bool = False) -> dict[str, Any]:
        self.navigation_idle()
        checkpoint = self.script("return performance.now();")
        project_id = self.script("return document.querySelector('[role=tab][aria-selected=true]')?.id.replace(/^project-tab-/, '')??null;")
        self.input('.row-jump input[type="number"]', str(number), enter=enter)
        if not enter:
            self.button("Go")
        expected = {"rowIndex": int(number) - 1}
        if project_id:
            expected["projectId"] = project_id
        self.wait_ipc("locate_project_row", checkpoint, expected)
        self.navigation_idle()
        return self.result(count, int(number), stride)

    def navigation_idle(self) -> dict[str, Any]:
        return wait_for(lambda: self.view().get("navigation"),
            lambda state: bool(state and not state["lookup_busy"] and not state["input_disabled"]
                               and state["boundaries_disabled"] == [False, False]),
            "row navigation is ready after pending lookup and query completion")

    def wait_ipc(self, name: str, after: float, expected: dict[str, Any]) -> dict[str, Any]:
        def latest():
            entries = self.script("""
              return (window.__navigationIpc??window.__workspaceIpc??[])
                .filter(entry=>entry.name===arguments[0]&&entry.started>=arguments[1]);
            """, name, after)
            return completed_ipc(entries, after, expected)
        return wait_for(latest, bool, f"fresh completed {name}: {expected}")

    def instrument(self) -> None:
        assert self.script("""
          window.__navigationErrors=[];window.__navigationIpc=[];
          addEventListener('error',e=>window.__navigationErrors.push(e.message));
          addEventListener('unhandledrejection',e=>window.__navigationErrors.push(String(e.reason)));
          const original=window.fetch;
          const wrapped=(input,options,...rest)=>{
""" + IPC_COMMAND_JS + """
            const promise=original.call(window,input,options,...rest);
            if(!['query_project_rows','locate_project_row','create_project','list_projects','load_project','export_project'].includes(name))
              return promise;
            let args={};
            try{args=JSON.parse(typeof options.body==='string'?options.body:new TextDecoder().decode(options.body));}catch{}
            const payload=args?.payload??args?.request??{};
            const entry={name,started:performance.now(),request:Object.fromEntries(
              ['projectId','search','sortKey','sortDirection','offset','limit','rowIndex','scope']
              .filter(key=>key in payload).map(key=>[key,payload[key]]))};
            window.__navigationIpc.push(entry);
            if(window.__navigationIpc.length>300)window.__navigationIpc.shift();
            return promise.then(response=>{
              entry.fetch_received=performance.now();
              // Observe the app's only JSON decode; do not clone or drain the IPC body.
              const json=response.json.bind(response);
              response.json=function(...args){
                entry.decode_started=performance.now();
                return json(...args).then(result=>{
                  entry.decode_done=performance.now();entry.elapsed_ms=entry.decode_done-entry.started;
                  if(response.headers.get('Tauri-Response')==='ok'){
                    entry.result={total_rows:result?.total_rows,total_filtered_rows:result?.total_filtered_rows,
                      position:result?.position,rows:Array.isArray(result?.rows)?result.rows.length:result?.rows};
                  }else entry.error=String(result);
                  const hold=window.__navigationHold;
                  if(name==='locate_project_row'&&hold){
                    return new Promise(resolve=>{
                      hold.ready=true;hold.release=()=>resolve(result);
                    });
                  }
                  return result;
                },error=>{
                  entry.decode_failed=performance.now();entry.error=String(error);throw error;
                });
              };
              return response;
            },error=>{entry.fetch_failed=performance.now();entry.error=String(error);throw error;});
          };
          window.__nativePickerFetch=wrapped;
          window.fetch=wrapped;
          return window.fetch===wrapped;
        """), "Native IPC fetch interception must be writable"

    def diagnostics(self) -> dict[str, Any]:
        return self.script("return {js_errors:window.__navigationErrors??[],ipc:window.__navigationIpc??[]};")

    def screenshot(self, path: Path) -> None:
        path.write_bytes(base64.b64decode(self.request("GET", self.route("screenshot"))))


def column_ids(detail: dict[str, Any]) -> dict[str, str]:
    return {column["label"]: column["id"] for column in detail["project"]["meta"]["columns"]}


def open_project(web: WebView, name: str) -> None:
    if not web.script("return !!document.querySelector('.workspace-drawer');"):
        web.click(web.element('[aria-label="Open project menu"]'))
    # The refresh button moves horizontally during the drawer's entrance.
    # Wait for a stationary enabled target before sending a real pointer click.
    refresh = wait_for(lambda: web.script("""
      const drawer=document.querySelector('.workspace-drawer'), button=drawer?.querySelector('[aria-label="Refresh projects"]');
      if(!button || button.matches(':disabled,[aria-disabled="true"]') || drawer.getAnimations().some(a=>a.pending || a.playState==='running')) return null;
      return button;
    """), bool, "project drawer is ready to refresh")
    started = web.script("return performance.now();")
    web.click(refresh)
    web.wait_ipc("list_projects", started, {})
    card = wait_for(lambda: web.script(
        "return [...document.querySelectorAll('.project-card')]"
        ".find(e=>e.querySelector('.project-name')?.textContent.trim()===arguments[0])??null;", name,
    ), bool, f"project {name}")
    web.click(card)
    wait_for(lambda: web.script("return !document.querySelector('.workspace-drawer');"), bool, "project menu closes")


def rejection(web: WebView, number: str, expected_count: int, stride: int) -> None:
    wait_for(lambda: web.view().get("toast", ""), lambda value: not value, "previous notification clears")
    before = web.result(expected_count, stride=stride)
    web.input('.row-jump input[type="number"]', number)
    web.button("Go")
    notice = wait_for(lambda: web.view().get("toast", ""), bool, "rejected jump is explained")
    after = web.result(expected_count, stride=stride)
    assert after["search"] == before["search"] and after["selected"] == before["selected"], (before, after)
    assert abs(after["scrollTop"] - before["scrollTop"]) <= 1, (number, notice, before, after)
    assert [r["id"] for r in after["rows"]] == [r["id"] for r in before["rows"]], (before, after)


def stale_lookup(web: WebView, query: str, target: int) -> None:
    """Delay a real native response; a newer visible query must win."""
    web.script("""
      window.__navigationHold={ready:false,release:null};
    """)
    try:
        web.input('.row-jump input[type="number"]', str(target))
        web.button("Go")
        wait_for(lambda: web.script("return window.__navigationHold.ready;"), bool, "held native lookup response")
        web.input('[aria-label="Search rows"]', query)
        web.result(1, 1)
        web.script("window.__navigationHold.release();delete window.__navigationHold;")
        web.async_script("const done=arguments[arguments.length-1];requestAnimationFrame(()=>requestAnimationFrame(()=>done(true)));")
        after = web.result(1, 1)
        assert after["search"] == query, after
    finally:
        web.script("if(window.__navigationHold){window.__navigationHold.release?.();delete window.__navigationHold;}")


def measure_viewport(web: WebView, total: int) -> dict[str, float]:
    samples = web.async_script("""
      const done = arguments[arguments.length - 1];
      const viewport = document.querySelector('.virtual-viewport');
      const times = [];
      function frame(now) {
        times.push(now);
        if (times.length <= 60) {
          viewport.scrollTop += 32;
          requestAnimationFrame(frame);
        } else {
          const moved = viewport.scrollTop;
          viewport.scrollTop = 0;
          requestAnimationFrame(() => done(moved > 0 ? times : []));
        }
      }
      requestAnimationFrame(frame);
    """)
    assert len(samples) == 61, "Viewport did not scroll"
    intervals = sorted(b - a for a, b in zip(samples, samples[1:]))
    web.result(total, 1)
    mark = web.async_script("""
      const done = arguments[arguments.length - 1];
      const flag = () => document.querySelector('.data-row .flag-critical');
      const start = performance.now();
      flag().click();
      function painted() {
        if (flag()?.classList.contains('selected')) {
          requestAnimationFrame(() => done(performance.now() - start));
        } else if (performance.now() - start > 10000) done(null);
        else requestAnimationFrame(painted);
      }
      requestAnimationFrame(painted);
    """)
    assert mark is not None, "Flag change was not rendered"
    return {"scroll_frame_p95_ms": intervals[math.ceil(.95 * len(intervals)) - 1], "flag_frame_ms": mark}


def scenario(web: WebView, directory: Path, total: int, progress: dict[str, Any], evidence: Path, measure: bool = False) -> dict[str, Any]:
    def stage(label: str) -> None:
        progress["stage"] = label
        print(f"CHECK: {total:,} rows: {label}", flush=True)

    stage("generate fixture")
    source = directory / f"navigation-{total}-{uuid.uuid4().hex[:8]}.csv"
    with source.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(["source_id", "score", "cohort"])
        writer.writerows((f"r-{i:07d}", i, "keep" if i % 2 == 0 else "drop") for i in range(1, total + 1))
    progress["input_bytes"] = source.stat().st_size
    stage("native import")
    started = time.monotonic()
    summary = web.command("create_project", {"path": str(source)})
    assert web.script("return window.__navigationIpc.some(entry=>entry.name==='create_project'&&entry.result);"), "Native IPC trace must record the actual import"
    project_id = summary["meta"]["id"]
    assert summary["meta"]["total_records"] == total, summary
    imported_seconds = round(time.monotonic() - started, 3)
    middle = (total + 1) // 2
    memo = "Native navigation preserves this original row."
    web.command("update_flag", {"projectId": project_id, "row_index": middle - 1, "flag": "critical", "memo": memo})
    detail = web.command("load_project", {"projectId": project_id}, request=True)
    score = column_ids(detail)["score"]
    observations: list[dict[str, Any]] = []
    progress.update(import_seconds=imported_seconds, navigation=observations)
    stage("open project")
    started = time.monotonic()
    open_project(web, summary["meta"]["name"])
    web.result(total, 1)
    if measure:
        progress["metrics"] = {"open_ms": (time.monotonic() - started) * 1000, **measure_viewport(web, total)}
    for target in [1, middle, total]:
        stage(f"Go original #{target:,}")
        before = time.monotonic()
        view = web.go(target, total)
        observations.append({"action": "Go", "original_row": target, "seconds": round(time.monotonic() - before, 3),
                             "scroll_top": view["scrollTop"], "viewport_height": view["viewportHeight"],
                             "rendered_rows": len(view["rows"])})
        if total == 2_000_000 and target in [middle, total]:
            web.screenshot(evidence / f"rows-{total}-go-{target}.png")
        if target == middle:
            marked = next(row for row in view["rows"] if row["id"] == middle)
            assert marked["critical"] and memo in marked["memo"], marked
    stage("First / Last unfiltered")
    web.button("First")
    web.result(total, 1)
    web.button("Last")
    web.result(total, total)

    stage("search keep")
    web.input('[aria-label="Search rows"]', "keep")
    filtered = total // 2
    web.result(filtered, stride=2)
    web.button("First")
    web.result(filtered, 2, 2)
    header = web.script("return [...document.querySelectorAll('.data-header button')].find(e=>e.querySelector('.header-label')?.textContent.trim()==='score');")
    assert header, "score column header not found"
    stage("numeric score sort ascending")
    checkpoint = web.script("return performance.now();")
    web.click(header)
    applied = web.wait_ipc("query_project_rows", checkpoint,
        {"projectId": project_id, "search": "keep", "sortKey": score, "sortDirection": "asc", "offset": 0})
    assert applied["result"]["total_filtered_rows"] == filtered, applied
    web.navigation_idle()
    web.result(filtered, 2, 2)
    stage("numeric score sort descending")
    checkpoint = web.script("return performance.now();")
    web.click(header)
    applied = web.wait_ipc("query_project_rows", checkpoint,
        {"projectId": project_id, "search": "keep", "sortKey": score, "sortDirection": "desc", "offset": 0})
    assert applied["result"]["total_filtered_rows"] == filtered, applied
    web.navigation_idle()
    last_even = total - total % 2
    web.result(filtered, last_even, -2)
    original = (total * 3 // 4) // 2 * 2
    assert original > filtered
    stage(f"filtered descending Go original #{original:,}")
    started = time.monotonic()
    web.go(original, filtered, -2)
    if measure:
        progress["metrics"]["filtered_jump_ms"] = (time.monotonic() - started) * 1000
    web.button("First")
    web.result(filtered, last_even, -2)
    web.button("Last")
    web.result(filtered, 2, -2)
    stage("rejected jumps preserve query and viewport")
    rejection(web, "1", filtered, -2)
    if total == 5199:
        rejection(web, str(total + 1), filtered, -2)
        rejection(web, "1.5", filtered, -2)
        web.go(original, filtered, -2, enter=True)

    query = {"search": "keep", "searchColumns": [], "condition": None, "flagFilter": "all",
             "bookmarkedOnly": False, "sortKey": score, "sortDirection": "desc"}
    located = web.command("locate_project_row", {"projectId": project_id, "rowIndex": original - 1, **query})
    assert located["position"] == (last_even - original) // 2, located
    if total == 5199:
        stage("annotation / selected export roundtrip")
        exported = directory / "selected-navigation.csv"
        result = web.command("export_project", {"projectId": project_id, **query, "destination": str(exported),
                             "scope": "selected", "rowIndices": [middle - 1], "includeAnnotations": True})
        assert result["rows"] == 1, result
        with exported.open(encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        assert len(rows) == 1 and rows[0]["source_id"] == f"r-{middle:07d}", rows
        assert rows[0]["trivium-critical"] == "1" and rows[0]["trivium-memo"] == memo, rows
        stage("stale real lookup response")
        stale_lookup(web, "r-0000001", original)
    errors = web.script("return window.__navigationErrors??[];")
    assert not errors, errors
    progress.update(filtered_results=filtered, filtered_go_original_row=original, passed=True, stage="complete")
    return progress


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--measure", action="store_true", help="Measure first view, scrolling, flag feedback and filtered navigation")
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--driver", default="tauri-driver")
    parser.add_argument("--native-driver", default=native_driver_default())
    parser.add_argument("--rows", nargs="+", type=int, default=[5199, 2_000_000])
    parser.add_argument("--output", type=Path, default=Path("target/native-row-navigation"))
    args = parser.parse_args()
    if any(rows < 100 or rows > 2_000_000 for rows in args.rows):
        parser.error("--rows must be between 100 and 2000000; this is a bounded navigation check")
    binary = args.binary.resolve(strict=True)
    evidence = args.output.resolve() / uuid.uuid4().hex[:12]
    evidence.mkdir(parents=True)
    report: dict[str, Any] = {"started_utc": datetime.now(timezone.utc).isoformat(), "binary": str(binary), "results": [], "passed": False}
    with native_workspace(prefix="trivium-native-navigation-") as temporary:
        root = Path(temporary)
        environment = isolated_environment(root)
        port = free_port()
        native_port = free_port()
        while native_port == port:
            native_port = free_port()
        web = WebView(port)
        application = None
        with (evidence / "driver.log").open("w") as log:
            driver = start_driver([args.driver, "--port", str(port), "--native-port", str(native_port),
                                   "--native-driver", args.native_driver], environment, log)
            try:
                def ready() -> bool:
                    if driver.poll() is not None:
                        raise AssertionError(f"tauri-driver exited; inspect {evidence / 'driver.log'}")
                    try:
                        web.request("GET", "/status")
                        return True
                    except (OSError, URLError):
                        return False
                wait_for(ready, bool, "tauri-driver starts", 20)
                application = ApplicationSession(binary, environment, evidence)
                web.application = application
                report["startup"] = application.details
                session = web.request("POST", "/session", {"capabilities": {"alwaysMatch": application.capabilities}})
                web.session = session["sessionId"]
                web.set_port(native_port)
                report["webdriver_transport"] = "tauri-driver session, direct owned native WebDriver commands"
                report["platform"] = os.name
                report["native_driver"] = args.native_driver
                web.request("POST", web.route("timeouts"), {"script": 600000, "pageLoad": 60000, "implicit": 0})
                web.request("POST", web.route("window/rect"), {"width": 1280, "height": 827})
                wait_for(lambda: web.script("return typeof window.__TAURI_INTERNALS__?.invoke==='function';"), bool, "Tauri IPC ready")
                wait_for(lambda: web.script("const shell=document.querySelector('.app-shell');return !!shell&&!shell.inert;"), bool, "native close guard ready for editing")
                assert ":5173" not in web.script("return location.href;"), "Use an embedded custom-protocol build"
                web.instrument()
                for rows in args.rows:
                    result = {"rows": rows, "passed": False}
                    report["results"].append(result)
                    scenario(web, root, rows, result, evidence, args.measure)
                    print(f"PASS: real native Tauri {rows:,} rows; source-number Go, First/Last, filtered descending scope and geometry", flush=True)
            except Exception as error:
                emit_navigation_failure(report["results"][-1] if report["results"] else {}, error)
                emit_failure_annotation(error)
                report["passed"] = False
                report["error"] = str(error)
                if web.session:
                    try:
                        report["last_view"] = web.view()
                        web.screenshot(evidence / "failure.png")
                    except Exception:
                        pass
                raise
            finally:
                if web.session:
                    try:
                        report.update(web.diagnostics())
                    except Exception:
                        pass
                report["transport_retries"] = web.transport_retries
                (evidence / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
                if web.session:
                    try:
                        web.request("DELETE", f"/session/{web.session}")
                    except Exception:
                        pass
                web.connection.close()
                try:
                    if application is not None:
                        application.close()
                finally:
                    stop_driver(driver)
    report["passed"] = True
    (evidence / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Evidence: {evidence / 'report.json'}", flush=True)


if __name__ == "__main__":
    main()
