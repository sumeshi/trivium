"""Real Tauri regression for workspace, filters, analysis and themes.

Use the same embedded native binary and drivers as row_navigation.py; Linux
checks run under Xvfb. All projects and app settings use an isolated profile.
Log import and CSV export checks supply selected picker paths. Linux filesystem
permission checks also exercise the actual GTK open and save dialogs.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import time
import traceback
from typing import Any
from urllib.error import URLError
import uuid

from row_navigation import ELEMENT, WebView, free_port, open_project, wait_for
from checks.workspace.feedback import verify_feedback
from fixture_cleanup import wait_for_tab_closed
from checks.workspace.refinement import verify_refinements
from checks.table.column_pin import verify_column_pinning
from checks.analysis.detail_timeline import verify_detail_timeline
from checks.table.compact_detail import verify_compact_detail
from checks.files.import_recovery import verify_import_recovery
from checks.files.import_refinements import verify_import_refinements
from checks.analysis.datetime_flex import verify_datetime_flex
from checks.workspace.review_integrity import verify_review_integrity
from checks.table.scroll_render import verify_scroll_rendering
from checks.workspace.toolbar import verify_toolbar, verify_condition_buttons, verify_drawer_interaction
from checks.analysis.datetime_group import verify_datetime_groups
from checks.workspace.observed_events import verify_observed_events
from checks.annotations.preset_ioc import verify_presets_iocs
from checks.table.column_presentation import verify_column_presentation
from checks.annotations.bulk_form import verify_bulk_form
from checks.annotations.tag_usage import verify_tag_usage
from checks.appearance.table_text import verify_table_text
from checks.table.wide_table import verify_wide_table
from checks.files.export_focus import verify_export_focus
from checks.annotations.memo_ime import verify_memo_ime
from checks.analysis.history_scroll import verify_history_scroll
from checks.analysis.decimal_filter import verify_decimal_filters
from checks.annotations.annotation_failure import verify_annotation_failures
from checks.annotations.annotation_render import verify_annotation_rendering
from checks.analysis.investigation_filter import verify_investigation_filters
from checks.workspace.csp import verify_content_policy
from checks.workspace.boundary_integrity import verify_boundary_integrity
from checks.annotations.annotation_restore import verify_annotation_restore
from checks.workspace.recent_delete import verify_recent_delete
from checks.workspace.storage_responsiveness import verify_storage_responsiveness
from checks.workspace.graceful_close import verify_graceful_close
from checks.workspace.review_fixes import verify_review_fixes
from checks.annotations.bookmark import verify_bookmarks
from checks.files.file_drop import verify_file_drop
from checks.analysis.extract import verify_extract
from checks.appearance.appearance import verify_appearance
from checks.files.fs_scope import verify_fs_scope
from checks.workspace.tab_menu import verify_tab_close_menu
from runtime import ApplicationSession, IPC_COMMAND_JS, PickerTimeout, isolated_environment, native_driver_default, native_workspace, start_driver, stop_driver


FLAGS = [("Safe", "safe"), ("Suspicious", "suspicious"), ("Critical", "critical"), ("Unflagged", "none")]
TOOLS = {"Conditions": "conditions", "Extract": "extract", "Column stats": "stats", "Groups": "groups", "Time analysis": "time", "Timeline": "timeline", "Presets": "presets", "Bulk annotation": "bulk", "IOC rules": "iocs"}
HEAVY = {"column_stats", "histogram", "time_analysis", "group_tree", "open_group_csv", "open_nearby_csv", "extract_values"}
IPC_COMMANDS = frozenset({
    "read_import_text", "read_preference", "write_preference", "preview_import", "preview_skipped_records",
    "choose_save_destination", "export_definition_file", "export_import_report", "list_project_tags",
    "preview_datetime_format", "save_datetime_format", "cancel_operation_request",
    "list_formats", "save_format", "delete_format", "extract_values",
    "import_wallpaper", "load_wallpaper", "clear_wallpaper", "save_theme_profile",
    "list_projects", "create_project", "delete_project", "project_exists", "load_project", "query_project_rows",
    "locate_project_row", "get_cell", "get_row_cells", "cancel_job", "cancel_request_jobs", "active_jobs",
    "save_iocs", "import_iocs", "export_iocs", "update_flag", "export_project",
    "column_stats", "histogram", "group_tree", "open_group_csv", "open_nearby_csv",
    "time_analysis", "bulk_preview", "bulk_update", "bulk_undo",
    "save_color_rules", "color_rules", "save_preset", "load_preset", "validate_condition_values",
    "load_view_state", "save_view_state", "finish_app_close", "cancel_app_close", "app_close_requested",
})


def _ipc_error_category(error: Any) -> str:
    if not isinstance(error, str):
        return "unknown"
    if error == "Cancelled.":
        return "cancelled"
    if error == "Project not found.":
        return "project_missing"
    if error in {"Project data file missing.", "Project directory missing"} or any(part in error for part in (
            "No such file or directory", "The system cannot find the file specified", "(os error 2)", "(os error 3)")):
        return "io_missing"
    if any(part in error for part in ("database is locked", "database table is locked")):
        return "locked"
    if error in {
        "Too many long-running operations. Wait for one to finish.",
        "The operation queue is full. Wait for an operation to finish.",
        "The storage queue is full. Wait for a save to finish.",
    }:
        return "capacity"
    return "unknown"


def emit_unexpected_ipc_errors(entries: list[dict[str, Any]]) -> None:
    """Publish only allowlisted commands, fixed categories, counts and booleans."""
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return
    counts: dict[tuple, int] = {}
    for entry in entries:
        name = entry.get("name")
        command = name if isinstance(name, str) and name in IPC_COMMANDS else "unknown"
        request = entry.get("request")
        request = request if isinstance(request, dict) else {}
        key = (command, _ipc_error_category(entry.get("error")), bool(request.get("projectId")),
               bool(entry.get("requestId")), bool(request.get("search") or request.get("condition")
               or request.get("flagFilter") not in (None, "", "all") or request.get("bookmarkedOnly")),
               bool(request.get("sortKey")))
        counts[key] = counts.get(key, 0) + 1
    for (command, category, project, owned, filtered, sorted_), count in sorted(counts.items()):
        safe = {"command": command, "category": category, "count": count, "project": project,
                "owned": owned, "filtered": filtered, "sorted": sorted_}
        print("::error title=Unexpected native IPC::" + json.dumps(safe, sort_keys=True, separators=(",", ":")), flush=True)


def emit_workspace_js_errors(errors: list[dict[str, Any]], stages: list[str]) -> None:
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return
    known = {"resize-observer", "TypeError", "ReferenceError", "RangeError", "SyntaxError", "AbortError", "NetworkError"}
    summaries = set()
    for error in errors:
        stage = error.get("stage")
        message = str(error.get("message"))
        category = "resize-observer" if message.startswith("ResizeObserver loop ") else error.get("name")
        if not isinstance(category, str) or category not in known:
            category = "rejection" if error.get("rejection") is True else "script-error"
        column = error.get("column")
        summaries.add((stage if stage in stages else "setup/restart", category,
                       column if type(column) is int and 0 < column <= 2_000_000 else 0))
    for stage, category, column in sorted(summaries):
        print(f"::error title=Native WebView JavaScript::{stage} · {category} · script column {column}", flush=True)


def emit_workspace_failure(stage: str, error: Exception) -> None:
    """Publish only fixed stages and code locations, never assertion values."""
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return
    kind = type(error).__name__
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,79}", kind):
        kind = "Exception"
    reason = error.reason if isinstance(error, URLError) else error
    if isinstance(reason, OSError):
        number = getattr(reason, "winerror", None) or reason.errno
        if type(number) is int:
            kind += f" OS error {number}"
        elif isinstance(reason, TimeoutError):
            kind += " timeout"
    native = Path(__file__).resolve().parent
    location = ""
    for frame, line in traceback.walk_tb(error.__traceback__):
        path = Path(frame.f_code.co_filename).resolve()
        if path.parent == native and re.fullmatch(r"[a-z_][a-z0-9_]{0,63}\.py", path.name):
            # Prefer the checkpoint over shared wait/driver wrappers.
            wrapper = path.name == "row_navigation.py" or (
                path.name == "workspace_ui.py" and isinstance(frame.f_locals.get("self"), WebView))
            if not wrapper or not location:
                location = f" at {path.name}:{line}"
    # The caller selects stage only from its fixed checkpoint labels below.
    detail = f"; {error.detail}" if isinstance(error, PickerTimeout) else ""
    message = f"Native workspace failed: {stage} ({kind}{location}){detail}"
    message = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    print(f"::error title=Native workspace::{message}", flush=True)


class WorkspaceView(WebView):
    def node(self, selector: str, index: int = 0) -> dict[str, str]:
        return wait_for(lambda: self.script(
            "return [...document.querySelectorAll(arguments[0])][arguments[1]]??null;", selector, index,
        ), bool, f"{selector}[{index}]")

    def named(self, name: str, container: str = "body") -> None:
        element = wait_for(lambda: self.script(
            "const target=[...document.querySelectorAll(arguments[0]+' button,'+arguments[0]+' summary')]"
            ".find(e=>(e.getAttribute('aria-label')===arguments[1]||e.textContent.trim()===arguments[1])"
            "&&!e.disabled&&e.getClientRects().length);"
            "const drawer=target?.closest('.workspace-drawer');"
            "return drawer?.getAnimations().some(a=>a.pending||a.playState==='running')?null:target??null;", container, name,
        ), bool, f"enabled {name}")
        self.click(element)

    def close_initial_menu(self) -> None:
        if self.read_only_script("return !!document.querySelector('.workspace-drawer');"):
            self.named("Close workspace menu", ".workspace-drawer")
            wait_for(lambda: self.read_only_script("return !document.querySelector('.workspace-drawer');"),
                     bool, "initial project menu closes")

    def tap(self, element: dict[str, str]) -> None:
        point = self.script("const e=arguments[0],r=e.getBoundingClientRect();const x=Math.round((Math.max(0,r.left)+Math.min(innerWidth,r.right))/2),y=Math.round((Math.max(0,r.top)+Math.min(innerHeight,r.bottom))/2),h=document.elementFromPoint(x,y);return {x,y,hit:e.contains(h),target:h?{tag:h.tagName,classes:String(h.className)}:null};", element)
        assert point["hit"], f"A real pointer must reach this control without an overlay: {point}"
        self.request("POST", self.route("actions"), {"actions": [{"type": "pointer", "id": "native-mouse", "parameters": {"pointerType": "mouse"}, "actions": [
            {"type": "pointerMove", "x": point["x"], "y": point["y"], "duration": 0, "origin": "viewport"},
            {"type": "pointerDown", "button": 0}, {"type": "pointerUp", "button": 0}
        ]}]})

    def choose(self, selector: str, value: str, index: int = 0) -> None:
        option = self.script("return [...(document.querySelectorAll(arguments[0])[arguments[2]]?.options??[])].find(option=>option.value===arguments[1])??null;", selector, value, index)
        assert option, (selector, value, index)
        self.click(option)

    def write(self, selector: str, value: str, index: int = 0) -> None:
        element = self.node(selector, index)
        if value:
            self.request("POST", self.route(f"element/{element[ELEMENT]}/clear"), {})
            self.request("POST", self.route(f"element/{element[ELEMENT]}/value"), {"text": value})
        else:
            # WebKit's clear command changes the DOM value but does not emit
            # the input event used by Svelte bindings. Real keys do both.
            self.request("POST", self.route(f"element/{element[ELEMENT]}/value"), {"text": "\ue009a\ue000\ue003"})

    def instrument(self) -> None:
        assert self.script("""
          window.__workspaceErrors=[];window.__workspaceIpc=[];window.__workspaceIpcSequence=0;
          window.__workspaceIpcErrors=new Map();window.__workspaceIpcLostErrors=0;
          addEventListener('error',e=>window.__workspaceErrors.push({stage:window.__workspaceTestStage,
            message:e.message,name:e.error?.name,column:e.colno}));
          addEventListener('unhandledrejection',e=>window.__workspaceErrors.push({stage:window.__workspaceTestStage,
            message:String(e.reason),name:e.reason?.name,rejection:true}));
          const original=window.fetch;
          const failed=(entry,error)=>{
            const detail=error?.sourceError??error?.deleteError;
            entry.error=typeof detail==='string'?detail:String(error);
            const errors=window.__workspaceIpcErrors;
            if(errors.has(entry.sequence)||errors.size<2000)errors.set(entry.sequence,entry);
            else window.__workspaceIpcLostErrors++;
          };
          const wrapped=(input,options,...rest)=>{
""" + IPC_COMMAND_JS + """
            if(!name||name.startsWith('plugin:')||name==='active_jobs')return original.call(window,input,options,...rest);
            let args={};
            try{args=JSON.parse(typeof options.body==='string'?options.body:new TextDecoder().decode(options.body));}catch{}
            const request=args?.payload??args?.request??{};
            const entry={sequence:++window.__workspaceIpcSequence,name,request,requestId:args.requestId??null,
              started:performance.now()};
            window.__workspaceIpc.push(entry);
            if(window.__workspaceIpc.length>2000)window.__workspaceIpc.shift();
            const perform=()=>{entry.dispatched=true;return original.call(window,input,options,...rest);};
            const before=window.__workspaceBeforeCommit;
            let promise;
            if(before&&!before.ready&&before.name===name&&before.projectId===request.projectId
              &&(!('rowIndex' in before)||before.rowIndex===(request.row_index??request.rowIndex))){
              before.ready=true;before.request=structuredClone(request);entry.dispatched=false;
              promise=new Promise(resolve=>{let released=false;before.release=()=>{
                if(released)return;released=true;resolve(perform());
              };});
            }else promise=perform();
            return promise.then(response=>{
              entry.fetch_received=performance.now();
              // Observe the app's only JSON decode; do not clone or drain the IPC body.
              const json=response.json.bind(response);
              response.json=function(...args){
                entry.decode_started=performance.now();
                return json(...args).then(value=>{
                  entry.decode_done=performance.now();entry.elapsed_ms=entry.decode_done-entry.started;
                  if(response.headers.get('Tauri-Response')==='ok'){
                    entry.result=name==='histogram'?structuredClone(value):{count:value?.count,updated:value?.updated,revision:value?.revision,
                      rows:Array.isArray(value?.rows)?value.rows.length:value?.rows,
                      total_rows:value?.total_rows,total_filtered_rows:value?.total_filtered_rows};
                  }else failed(entry,value);
                  const hold=window.__workspaceHold;
                  if(hold&&!hold.ready&&entry.result&&hold.name===name&&hold.projectId===request.projectId
                    &&(!('search' in hold)||hold.search===request.search)
                    &&(!('offset' in hold)||hold.offset===request.offset)
                    &&(!('hiddenColumns' in hold)||JSON.stringify(hold.hiddenColumns)===JSON.stringify(request.state?.hiddenColumns))
                    &&(!('total' in hold)||hold.total===entry.result.total_filtered_rows)){
                    hold.request=structuredClone(request);hold.result=entry.result;hold.ready=true;
                    return new Promise(resolve=>{hold.release=()=>resolve(value);});
                  }
                  return value;
                },error=>{
                  entry.decode_failed=performance.now();failed(entry,error);throw error;
                });
              };
              return response;
            },error=>{entry.fetch_failed=performance.now();failed(entry,error);throw error;});
          };
          window.__nativePickerFetch=wrapped;
          window.fetch=wrapped;return window.fetch===wrapped;
        """), "Real native IPC instrumentation must be active"

    def checkpoint(self) -> int:
        """Use an issued-request sequence, not an index into the bounded trace."""
        return self.script("return window.__workspaceIpcSequence;")

    def trace(self, *, after: int | None = None) -> list[dict[str, Any]]:
        return self.script("""
          const entries=window.__workspaceIpc,after=arguments[0];
          if(after===null)return entries;
          if(after>window.__workspaceIpcSequence)
            throw Error('Native IPC checkpoint is ahead of this session');
          if(entries.length&&after<entries[0].sequence-1)
            throw Error('Native IPC checkpoint exceeded retained history');
          return entries.filter(entry=>entry.sequence>after);
        """, after)

    def visible_column_count(self) -> int:
        return self.script("return Number(document.querySelector('[aria-label=\"Choose visible columns\"] .count-chip').textContent.split('/')[0]);")

    def diagnostics(self) -> dict[str, Any]:
        return self.script("""
          const entries=new Map(window.__workspaceIpcErrors);
          for(const entry of window.__workspaceIpc??[])entries.set(entry.sequence,entry);
          return {js_errors:window.__workspaceErrors??[],
            ipc:[...entries.values()].sort((a,b)=>a.sequence-b.sequence),
            ipc_errors_lost:window.__workspaceIpcLostErrors??0};
        """)

    def state(self) -> dict[str, Any]:
        state = self.view()
        state.update(self.script("""
          return {active:document.querySelector('[role=tab][aria-selected=true]')?.id??'',
            headers:[...document.querySelectorAll('.data-header .header-label')].map(e=>e.textContent.trim()),
            selectedIds:[...document.querySelectorAll('.data-row input[aria-label^="Select row "]:checked')]
              .map(e=>Number(e.getAttribute('aria-label').replace('Select row ',''))),
            selectionTotal:Number(document.querySelectorAll('.table-meta-left strong')[1]?.textContent.replaceAll(',','')??0),
            scrollLeft:document.querySelector('.virtual-viewport')?.scrollLeft??0,
            views:document.querySelectorAll('.project-view').length,
            tabs:document.querySelectorAll('[role=tab]').length};
        """))
        if not state.get("ready"):
            state.update(self.script("return {total:Number(document.querySelector('.table-meta-left strong')?.textContent.replaceAll(',','')??-1),search:document.querySelector('[aria-label=\"Search rows\"]')?.value??''};"))
        return state

    def horizontal(self, delta: int) -> dict[str, int]:
        before = self.state()["scrollLeft"]
        point = self.script("const r=document.querySelector('.table-header-scroll').getBoundingClientRect();return {x:Math.round(Math.min(r.left+600,innerWidth-20)),y:Math.round(r.top+r.height/2)};")
        self.request("POST", self.route("actions"), {"actions": [{"type": "wheel", "id": f"native-horizontal-{uuid.uuid4().hex}", "actions": [
            {"type": "scroll", "x": point["x"], "y": point["y"], "deltaX": delta, "deltaY": 0, "duration": 0}
        ]}]})
        return wait_for(lambda: self.script("return {body:document.querySelector('.virtual-viewport').scrollLeft,header:document.querySelector('.table-header-scroll').scrollLeft};"),
                        lambda value: value["body"] == max(0, before + delta) and value["header"] == value["body"], "actual horizontal wheel synchronizes header and body")

    def results(self, count: int) -> dict[str, Any]:
        def ready(state: dict[str, Any]) -> bool:
            if not state.get("ready"):
                return count == 0 and state.get("total") == 0 and self.script("return !!document.querySelector('.empty-rows');")
            if state["total"] != count or not state["rows"] or any(row["id"] is None for row in state["rows"]):
                return False
            visible = [row for row in state["rows"] if row["bottom"] > state["top"] + .5 and row["top"] < state["bottom"] - .5]
            return bool(visible) and visible[0]["top"] <= state["top"] + 1 and (
                count * 32 < state["viewportHeight"] or visible[-1]["bottom"] >= state["bottom"] - 1)
        return wait_for(self.state, ready, f"{count} fully loaded workspace results")

    def applied(self, **expected: Any) -> dict[str, Any]:
        def latest() -> dict[str, Any] | None:
            entry = next((item for item in reversed(self.trace()) if item["name"] == "query_project_rows"
                          and "searchColumns" in item["request"] and "flagFilter" in item["request"]), None)
            return entry if entry and "result" in entry and all(entry["request"].get(key) == value for key, value in expected.items()) else None
        return wait_for(latest, bool, f"applied native query {expected}")["request"]

    def query(self) -> dict[str, Any]:
        request = self.applied()
        return {key: request.get(key) for key in ["projectId", "search", "searchColumns", "condition", "flagFilter", "bookmarkedOnly", "sortKey", "sortDirection"]}

    def refreshed(self, after: int) -> None:
        wait_for(lambda: next((entry for entry in reversed(self.trace(after=after))
            if entry["name"] == "query_project_rows" and "searchColumns" in entry["request"]), None),
            lambda entry: bool(entry and "result" in entry), "annotation refresh finishes before independent readback")

    def close_drawer(self) -> None:
        if self.script("return !!document.querySelector('#analysis-drawer');"):
            self.named("Close analysis panel")
            wait_for(lambda: self.script("return !document.querySelector('#analysis-drawer');"), bool, "analysis drawer closes")

    def drawer(self, name: str) -> None:
        before = self.view().get("viewportHeight")
        tool = TOOLS[name]
        group = "Filter" if tool in {"conditions", "presets", "extract"} else "Mark" if tool in {"bulk", "iocs"} else "Analyze"
        if not self.script("return !!document.querySelector(arguments[0]);", f"#tool-tab-{tool}"):
            self.named(f"Open {group}")
        self.click(self.element(f"#tool-tab-{tool}"))
        wait_for(lambda: self.script("return document.querySelector(arguments[0])?.getAttribute('aria-selected');", f"#tool-tab-{tool}"), lambda value: value == "true", f"{name} drawer")
        assert self.script("return document.querySelectorAll('#analysis-drawer').length;") == 1
        after = self.view().get("viewportHeight")
        if before is not None and after is not None:
            assert abs(after - before) <= 1, "Analysis must not reduce table height"

    def flags(self, tokens: list[str]) -> str:
        self.close_drawer()
        if not self.script("return !!document.querySelector('#flag-filter-menu');"):
            self.click(self.element('button[aria-controls="flag-filter-menu"]'))
        for label, token in FLAGS:
            checkbox = self.script("return [...document.querySelectorAll('#flag-filter-menu label')].find(e=>e.textContent.trim()===arguments[0])?.querySelector('input');", label)
            assert checkbox, label
            checked = self.script("return arguments[0].checked;", checkbox)
            if checked != (token in tokens):
                self.click(checkbox)
        actual = self.script("return [...document.querySelectorAll('#flag-filter-menu label')].filter(e=>e.querySelector('input').checked).map(e=>e.textContent.trim());")
        assert actual == [label for label, token in [FLAGS[2], FLAGS[1], FLAGS[0], FLAGS[3]] if token in tokens]
        self.click(self.element('button[aria-controls="flag-filter-menu"]'))
        wire = "|".join(token for _, token in FLAGS if token in tokens) or "all"
        self.applied(flagFilter=wire)
        return wire

    def tab(self, project_id: str) -> None:
        self.click(self.element(f'#project-tab-{project_id}'))
        wait_for(lambda: self.state()["active"], lambda value: value == f"project-tab-{project_id}", "active project tab")


class NativeApp:
    def __init__(self, args: argparse.Namespace, root: Path, evidence: Path):
        self.args, self.root, self.evidence = args, root, evidence
        self.port, self.native_port = free_port(), free_port()
        while self.native_port == self.port:
            self.native_port = free_port()
        environment = isolated_environment(root)
        self.environment = environment
        self.application = None
        self.log = (evidence / "driver.log").open("w")
        self.driver = start_driver([args.driver, "--port", str(self.port), "--native-port", str(self.native_port),
                                    "--native-driver", args.native_driver], environment, self.log)
        self.web = WorkspaceView(self.port)
        self.sessions: list[dict[str, Any]] = []

    def start(self) -> WorkspaceView:
        self.web.set_port(self.native_port)
        def ready() -> bool:
            if self.driver.poll() is not None:
                raise AssertionError("tauri-driver exited")
            try:
                return bool(self.web.request("GET", "/status"))
            except (OSError, URLError):
                return False
        wait_for(ready, bool, "native WebDriver ready", 20)
        self.web.set_port(self.port)
        self.application = ApplicationSession(self.args.binary.resolve(), self.environment, self.evidence)
        self.web.application = self.application
        try:
            session = self.web.request("POST", "/session", {"capabilities": {"alwaysMatch": self.application.capabilities}})
        except BaseException:
            self.application.close()
            self.application = None
            raise
        self.web.session = session["sessionId"]
        self.web.set_port(self.native_port)
        self.web.request("POST", self.web.route("timeouts"), {"script": 600000, "pageLoad": 60000, "implicit": 0})
        self.web.request("POST", self.web.route("window/rect"), {"width": 1280, "height": 827})
        wait_for(lambda: self.web.script("return typeof window.__TAURI_INTERNALS__?.invoke==='function';"), bool, "Tauri IPC ready")
        wait_for(lambda: self.web.script("return !!document.querySelector('.app-header');"), bool, "native workspace UI ready")
        wait_for(lambda: self.web.script("const shell=document.querySelector('.app-shell');return !!shell&&!shell.inert;"), bool, "native close guard ready for editing")
        assert ":5173" not in self.web.script("return location.href;"), "Embedded native app required"
        self.web.instrument()
        self.web.close_initial_menu()
        return self.web

    def end_session(self, captured_diagnostics: dict[str, Any] | None = None) -> None:
        try:
            if self.web.session:
                diagnostic = captured_diagnostics if captured_diagnostics is not None else self.web.diagnostics()
                if self.application is not None:
                    diagnostic["startup"] = self.application.details
                self.sessions.append(diagnostic)
                try:
                    self.web.request("DELETE", f"/session/{self.web.session}")
                except (AssertionError, OSError) as error:
                    if captured_diagnostics is None:
                        raise
                    # Normal OS close has already exited the measured process.
                    diagnostic["closed_session_cleanup"] = type(error).__name__
        finally:
            self.web.session = None
            self.web.connection.close()
            if self.application is not None:
                self.application.close()
                self.application = None

    def close(self) -> None:
        try:
            self.end_session()
        finally:
            stop_driver(self.driver)
            self.log.close()


def fixture(web: WorkspaceView, root: Path, total: int = 512) -> dict[str, Any]:
    source = root / f"workspace-{uuid.uuid4().hex[:8]}.csv"
    columns = ["source_id", "score", "cohort", "timestamp"] + [f"col_{i:02d}" for i in range(5, 28)]
    timestamps = {i: f"{'2001-01-01' if i <= 2 else '2026-11-11'}T12:{i // 60:02d}:{i % 60:02d}.{123456000 + i:09d}Z" for i in range(1, total + 1)}
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(columns)
        writer.writerows([f"r-{i:07d}", i, "drop" if i % 5 == 0 else "keep", timestamps[i]] + [f"value-{column}-{i % 7}" for column in columns[4:]] for i in range(1, total + 1))
    sha = hashlib.sha256(source.read_bytes()).hexdigest()
    project = web.command("create_project", {"path": str(source)})
    project_id = project["meta"]["id"]
    for label, token in FLAGS[:3]:
        ids = [i - 1 for i in range(1, total + 1) if i % 4 == {"safe": 0, "suspicious": 1, "critical": 2}[token]]
        payload = {"projectId": project_id, "target": "selection", "rowIndices": ids, "flag": token}
        preview = web.command("bulk_preview", payload)
        applied = web.command("bulk_update", {**payload, "previewToken": preview["previewToken"]})
        assert applied["updated"] == len(ids), (label, applied)
    web.command("update_flag", {"projectId": project_id, "row_index": 9, "memo": "Persist native audit", "flag": "critical"})
    detail = web.command("load_project", {"projectId": project_id}, request=True)
    ids = {column["label"]: column["id"] for column in detail["columns_meta"]}
    assert len(ids) == 27, ids
    return {"id": project_id, "name": project["meta"]["name"], "filename": source.name, "source": source,
            "columns": ids, "sha": sha, "total": total, "timestamps": timestamps}


def flag_filters(web: WorkspaceView, data: dict[str, Any], root: Path, report: dict[str, Any]) -> None:
    total, checked = data["total"], []
    for step in range(16):
        mask = step ^ (step >> 1)
        tokens = [token for index, (_, token) in enumerate(FLAGS) if mask & (1 << index)]
        wire = web.flags(tokens)
        expected = total if not tokens else total * len(tokens) // 4
        web.results(expected)
        query = web.query()
        assert query["flagFilter"] == wire and not query.get("search") and query.get("condition") is None, query
        if step == 0:
            web.script("document.querySelector('[aria-label=\"Export rows\"]').focus();")
        web.named("Export rows", ".filters")
        wait_for(lambda: web.script("return document.querySelector('.export-dialog')?.textContent;"), lambda value: bool(value and f"Current results ({expected})" in value), "export uses applied flag count")
        if step == 0:
            verify_export_focus(web, report)
        else:
            web.named("Close", ".export-dialog")
        destination = root / f"flags-{mask}.csv"
        result = web.command("export_project", {**query, "destination": str(destination), "scope": "filtered", "includeAnnotations": True})
        rows = list(csv.DictReader(destination.open(encoding="utf-8", newline="")))
        assert result["rows"] == len(rows) == expected, (mask, result)
        for row in rows:
            active = next((token for token in ["safe", "suspicious", "critical"] if row[f"trivium-{token}"] == "1"), "none")
            assert not tokens or active in tokens, (tokens, row)
        web.drawer("Bulk annotation")
        web.write('input[aria-label="Bulk tag"]', f"filter-check-{mask}")
        before = web.checkpoint()
        web.named("Apply", ".bulk-form")
        applied = wait_for(lambda: next((entry for entry in reversed(web.trace(after=before)) if entry["name"] == "bulk_update" and "result" in entry), None), bool, "actual direct bulk annotation")
        preview = next(entry for entry in web.trace(after=before) if entry["name"] == "bulk_preview" and "result" in entry)
        assert preview["result"]["count"] == expected and preview["request"]["flagFilter"] == wire, preview
        assert applied["result"]["updated"] == expected and applied["request"]["flagFilter"] == wire, applied
        web.refreshed(before)
        before = web.checkpoint()
        web.named("Undo", ".bulk-form")
        restored = wait_for(lambda: next((entry for entry in reversed(web.trace(after=before)) if entry["name"] == "bulk_undo" and "result" in entry), None), bool, "direct bulk annotation is reversible")
        assert restored["result"]["updated"] == expected, restored
        web.refreshed(before)
        web.close_drawer()
        checked.append({"selection": tokens, "rows": expected, "export_rows": len(rows), "bulk_applied_and_restored": expected})
    web.flags(["safe", "critical"])
    web.results(total // 2)
    web.drawer("Bulk annotation")
    web.write('input[aria-label="Bulk tag"]', "native-ui")
    before = web.checkpoint()
    web.named("Apply", ".bulk-form")
    wait_for(lambda: next((entry for entry in reversed(web.trace(after=before)) if entry["name"] == "bulk_update" and "result" in entry), None), bool, "bulk adds tags to applied result")
    web.refreshed(before)
    all_rows = web.command("query_project_rows", {"projectId": data["id"], "offset": 0, "limit": total})["rows"]
    assert all(("native-ui" in row["tags"]) == ((row["row_index"] + 1) % 4 in [0, 2]) for row in all_rows)
    before = web.checkpoint()
    web.named("Undo", ".bulk-form")
    wait_for(lambda: next((entry for entry in reversed(web.trace(after=before)) if entry["name"] == "bulk_undo" and "result" in entry), None), bool, "bulk undo")
    web.refreshed(before)
    assert all("native-ui" not in row["tags"] for row in web.command("query_project_rows", {"projectId": data["id"], "offset": 0, "limit": total})["rows"])
    web.close_drawer()
    web.flags([])
    web.results(total)
    web.drawer("Bulk annotation")
    web.named("Set bulk flag Safe", ".bulk-form")
    web.write('input[aria-label="Bulk note"]', "delayed bulk audit")
    before = web.checkpoint()
    web.script("window.__workspaceHold={name:'bulk_update',projectId:arguments[0],ready:false,release:null};", data["id"])
    try:
        web.named("Apply", "#analysis-drawer")
        wait_for(lambda: web.script("return window.__workspaceHold.ready;"), bool, "real bulk completion held")
        web.close_drawer()
        web.script("window.__workspaceHold.release();delete window.__workspaceHold;")
        wait_for(lambda: web.script("const rows=[...document.querySelectorAll('.data-row')];return rows.length>0&&rows.every(row=>row.querySelector('.flag-safe.selected')&&row.querySelector('.memo-button').textContent.includes('delayed bulk audit'));"), bool, "bulk completion refreshes rows after drawer unmount")
    finally:
        web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;")
    web.drawer("Bulk annotation")
    web.named("Undo", ".bulk-form")
    wait_for(lambda: web.script("return [...document.querySelectorAll('.data-row')].some(row=>row.querySelector('.cell.index')?.textContent.trim()==='1'&&row.querySelector('.flag-suspicious.selected'));"), bool, "undo restores original row flag")
    web.close_drawer()
    web.results(total)
    report["flag_subsets"] = checked
    report["bulk_completion_after_panel_close"] = True


def columns_and_header(web: WorkspaceView, data: dict[str, Any], root: Path, report: dict[str, Any]) -> None:
    web.write('[aria-label="Search rows"]', "cohort:keep")
    expected = sum(i % 5 != 0 for i in range(1, data["total"] + 1))
    web.applied(search="cohort:keep")
    web.results(expected)
    before = web.query()
    web.named("Choose visible columns")
    web.named("Deselect all", "#visible-column-menu")
    wait_for(lambda: web.state()["headers"], lambda value: not value, "all data columns hidden")
    assert web.state()["search"] == "cohort:keep" and web.state()["total"] == expected
    web.write('input[aria-label="Find a column"]', "col_27")
    assert web.script("return document.querySelectorAll('#visible-column-menu li').length;") == 1
    web.click(web.element('#visible-column-menu li input'))
    wait_for(lambda: web.state()["headers"], lambda value: value == ["col_27"], "one matching column visible")
    web.named("Select all", "#visible-column-menu")
    wait_for(web.visible_column_count, lambda value: value == 27, "all27columns configured visible")
    web.write('input[aria-label="Find a column"]', "")
    assert web.script("return document.querySelectorAll('#visible-column-menu li').length;") == 27
    assert web.script("return [...document.querySelectorAll('#visible-column-menu li input')].every(e=>e.checked);")
    web.named("Done", "#visible-column-menu")
    after = web.query()
    assert all(before.get(key) == after.get(key) for key in ["search", "searchColumns", "condition", "flagFilter"]), (before, after)
    sha = web.element('[aria-label="Copy full SHA-256"]')
    assert data["sha"] in web.script("return arguments[0].title;", sha)
    assert not web.script("return !!document.querySelector('.brand-icon');")
    header_geometry = "return [...document.querySelectorAll('.project-title,.sha-button,.workspace-menu')].map(e=>e.getBoundingClientRect().toJSON());"
    before_copy = web.script(header_geometry)
    web.click(sha)
    copy = wait_for(lambda: web.script("return document.querySelector('.toast.success')?.textContent.trim();"),
                    lambda text: text == "SHA-256 copied.", "SHA copy is confirmed by the toast")
    assert web.script(header_geometry) == before_copy, "Copy feedback must not shift the header"
    # Reopen a page that was actually materialized without this source column.
    # Its later reveal must retrieve evidence cells, not leave loading slots.
    reveal_column = data["columns"]["col_27"]
    web.named("Choose visible columns")
    web.write('input[aria-label="Find a column"]', "col_27")
    web.click(web.element('#visible-column-menu li input'))
    web.named("Done", "#visible-column-menu")
    wait_for(lambda: web.command("load_view_state", {"projectId": data["id"]}, request=True)["state"],
             lambda state: bool(state and reveal_column in state.get("hiddenColumns", [])),
             "hidden column is included in the saved view before reopening")
    data["source"].rename(root / "original-source-moved.csv")
    checkpoint = web.checkpoint()
    web.named("Workspace options")
    web.named("Reload saved project", ".workspace-options")
    wait_for(lambda: next((entry for entry in reversed(web.trace(after=checkpoint)) if entry["name"] == "load_project" and entry["request"].get("projectId") == data["id"] and "result" in entry), None), bool, "saved project actually reloads")
    web.refreshed(checkpoint)
    web.results(expected)
    assert reveal_column not in web.script("return [...document.querySelectorAll('.data-header [data-column-id]')].map(e=>e.dataset.columnId);")
    selected_before_reveal = web.state()["selectedIds"]
    web.named("Choose visible columns")
    web.write('input[aria-label="Find a column"]', "col_27")
    web.click(web.element('#visible-column-menu li input'))
    web.named("Done", "#visible-column-menu")
    web.horizontal(web.script("const e=document.querySelector('.virtual-viewport');return e.scrollWidth-e.clientWidth-e.scrollLeft;"))
    revealed = wait_for(lambda: web.script("const cell=document.querySelector('.data-row:not(.loading) [data-column-id=\"'+arguments[0]+'\"] .cell-text');return cell?{row:Number(cell.closest('.data-row').dataset.rowIndex),text:cell.textContent.trim()}:null;", reveal_column),
                        lambda value: bool(value and value["text"] and value["text"] != "Loading…"),
                        "revealed column displays its source value after reopening")
    original_cell = web.command("get_cell", {"projectId": data["id"], "rowIndex": revealed["row"], "columnId": reveal_column})
    assert revealed["text"] == original_cell["text"], (revealed, original_cell)
    assert web.state()["selectedIds"] == selected_before_reveal
    assert web.query() == before, (before, web.query())
    web.horizontal(-web.state()["scrollLeft"])
    assert not any(entry["name"] == "create_project" for entry in web.trace(after=checkpoint)), "Reload must not reimport the source"
    assert data["sha"] in web.script("return document.querySelector('[aria-label=\"Copy full SHA-256\"]').title;")
    web.write('[aria-label="Search rows"]', "")
    web.applied(search="")
    web.results(data["total"])
    for label in ["source_id", "score", "cohort", "timestamp"]:
        header = web.script("return [...document.querySelectorAll('.data-header button')].find(e=>e.querySelector('.header-label')?.textContent.trim()===arguments[0]);", label)
        web.tap(header)
        web.applied(sortKey=data["columns"][label], sortDirection="asc")
        web.results(data["total"])
    horizontal = web.horizontal(250)
    web.horizontal(-250)
    first = web.script("return document.querySelector('.data-header button');")
    web.tap(first)
    web.applied(sortKey=data["columns"]["source_id"], sortDirection="asc")
    web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "native-keyboard", "actions": [
        action for _ in range(26) for action in [{"type": "keyDown", "value": "\ue004"}, {"type": "keyUp", "value": "\ue004"}]
    ]}]})
    focused = wait_for(lambda: web.script("const e=document.activeElement;return {label:e?.querySelector('.header-label')?.textContent.trim(),body:document.querySelector('.virtual-viewport').scrollLeft,header:document.querySelector('.table-header-scroll').scrollLeft};"),
                       lambda value: value.get("label") == "col_27" and value["body"] > 0 and value["body"] == value["header"], "keyboard reveals last of27columns")
    web.horizontal(-focused["body"])
    report["columns_header"] = {"columns": 27, "hidden_all_then_restored": True, "search_preserved": True, "sha_copy": copy, "reload_without_source": True,
                                "actual_header_sort_clicks": ["source_id", "score", "cohort", "timestamp"], "actual_horizontal_scroll_sync": horizontal,
                                "keyboard_last_column": focused, "reopened_hidden_column_source_cell": revealed}


def analysis(web: WorkspaceView, data: dict[str, Any], evidence: Path, report: dict[str, Any]) -> None:
    web.drawer("Column stats")
    web.choose('select[aria-label="Stats column"]', data["columns"]["cohort"])
    values = wait_for(lambda: web.script("return [...document.querySelectorAll('[aria-label=\"Most frequent values\"] .value-count-row')].map(e=>({value:e.querySelector('.value-label').textContent,count:Number(e.querySelector('.value-count').textContent.replaceAll(',',''))}));"), lambda value: len(value) == 2, "compact top values")
    assert sum(value["count"] for value in values) == data["total"], values
    assert web.script("return !document.querySelector('.rare-section').open;")
    web.choose('select[aria-label="Stats column"]', data["columns"]["score"])
    wait_for(lambda: web.script("return document.querySelectorAll('.column-histogram rect').length;"), lambda value: value > 0, "numeric SVG histogram")
    web.choose('select[aria-label="Stats column"]', data["columns"]["cohort"])
    wait_for(lambda: web.script("return !document.querySelector('.column-histogram');"), bool, "text column retires the numeric histogram")
    web.choose('select[aria-label="Stats column"]', data["columns"]["score"])
    wait_for(lambda: web.script("return document.querySelectorAll('.column-histogram rect').length;"), lambda value: value > 0, "returning to the numeric column restores its histogram")
    web.drawer("Time analysis")
    wait_for(lambda: web.script("return !!document.querySelector('.time-panel .time-section');"), bool, "time gaps/sessions/bursts")
    assert web.script("return document.querySelector('select[aria-label=\"Sort gaps\"]').value;") == "duration"
    titles = web.script("return [...document.querySelectorAll('.span-row')].map(e=>e.title);")
    assert titles and any(".123456" in title for title in titles), titles
    time_reads = web.checkpoint()
    web.choose('select[aria-label="Time column"]', "")
    wait_for(lambda: web.script("return !document.querySelector('.time-panel .time-section,.time-panel [role=status]');"),
             bool, "clearing the time column removes its previous results and loading state")
    assert not any(entry["name"] == "time_analysis" for entry in web.trace(after=time_reads)), "Clearing the column must not scan another one"
    web.choose('select[aria-label="Time column"]', data["columns"]["timestamp"])
    wait_for(lambda: web.script("return !!document.querySelector('.time-panel .time-section');"), bool, "reselecting the same time column loads its analysis again")
    assert any(entry["name"] == "time_analysis" for entry in web.trace(after=time_reads))
    web.drawer("Timeline")
    web.choose('select[aria-label="Timeline column"]', data["columns"]["timestamp"])
    focused = wait_for(lambda: web.script("const e=document.querySelector('.timeline-chart');return e?{inside:Number(e.dataset.inWindow),outside:Number(e.dataset.outside),text:e.textContent}:null;"), lambda value: bool(value and 0 < value["outside"] < data["total"] / 4), "dense timeline initial focus")
    assert focused["inside"] + focused["outside"] == data["total"], focused
    web.screenshot(evidence / "timeline-focused.png")
    web.named("Show all events", "#analysis-drawer")
    wait_for(lambda: web.script("return Number(document.querySelector('.timeline-chart')?.dataset.outside??-1);"), lambda value: value == 0, "show all includes old outliers")
    histogram_reads = web.checkpoint()
    web.choose('select[aria-label="Timeline column"]', "")
    wait_for(lambda: web.script("return !document.querySelector('.timeline-svg,.timeline-chart');"),
             bool, "clearing the timeline column removes its previous chart")
    assert not any(entry["name"] == "histogram" for entry in web.trace(after=histogram_reads))
    web.choose('select[aria-label="Timeline column"]', data["columns"]["timestamp"])
    wait_for(lambda: web.script("return !!document.querySelector('.timeline-chart');"), bool, "reselecting the same timeline column loads a fresh chart")
    assert any(entry["name"] == "histogram" for entry in web.trace(after=histogram_reads))
    web.named("Show all events", "#analysis-drawer")
    wait_for(lambda: web.script("return Number(document.querySelector('.timeline-chart')?.dataset.outside??-1);"), lambda value: value == 0, "reselected timeline shows all events before editing flags")
    buckets = web.script("return [...document.querySelectorAll('.timeline-bucket')].map(e=>({count:Number(e.dataset.count),safe:Number(e.dataset.safe),suspicious:Number(e.dataset.suspicious),critical:Number(e.dataset.critical),unflagged:Number(e.dataset.unflagged),title:e.querySelector('title').textContent}));")
    assert buckets and sum(bucket["count"] for bucket in buckets) == data["total"]
    assert all(bucket["count"] == sum(bucket[flag] for flag in ["safe", "suspicious", "critical", "unflagged"]) for bucket in buckets)
    assert all(sum(bucket[flag] for bucket in buckets) == data["total"] // 4 for flag in ["safe", "suspicious", "critical", "unflagged"])
    assert any(".123456" in bucket["title"] for bucket in buckets), "Hover titles retain exact time bounds"
    flagged = web.script("return document.querySelector('.table-meta-right').textContent;")
    def flag_totals() -> dict[str, int]:
        return web.script("return ['safe','suspicious','critical','unflagged'].reduce((s,flag)=>({...s,[flag]:[...document.querySelectorAll('.timeline-bucket')].reduce((n,e)=>n+Number(e.dataset[flag]),0)}),{});")
    for next_flag, safe, critical in [("Critical", 127, 129), ("Safe", 128, 128)]:
        button = web.script("return [...document.querySelectorAll('.data-row')].find(e=>e.querySelector('.cell.index')?.textContent.trim()==='4')?.querySelector('.flag-buttons button[aria-label=\"'+arguments[0]+'\"]');", next_flag)
        assert button, "Original row4 must be visible for a real flag edit"
        web.click(button)
        wait_for(flag_totals, lambda value: value["safe"] == safe and value["critical"] == critical, "open timeline refreshes same-flagged-count edit")
        assert web.script("return document.querySelector('.table-meta-right').textContent;") == flagged
    raw = web.command("query_project_rows", {"projectId": data["id"], "offset": 0, "limit": 1})["rows"][0]
    assert raw["cells"][data["columns"]["timestamp"]]["text"] == data["timestamps"][1]
    web.screenshot(evidence / "timeline-all-flags.png")
    web.close_drawer()
    before = web.checkpoint()
    web.write('[aria-label="Search rows"]', "keep")
    web.applied(search="keep")
    web.results(sum(i % 5 != 0 for i in range(1, data["total"] + 1)))
    time.sleep(.4)
    assert not any(entry["name"] in HEAVY for entry in web.trace(after=before)), "Closed panels must not run heavy analysis"
    web.write('[aria-label="Search rows"]', "")
    web.applied(search="")
    web.results(data["total"])
    web.flags(["safe", "critical"])
    web.write('[aria-label="Search rows"]', "keep")
    web.applied(search="keep", flagFilter="safe|critical")
    filtered = sum(i % 4 in [0, 2] and i % 5 != 0 for i in range(1, data["total"] + 1))
    web.results(filtered)
    web.drawer("Timeline")
    wait_for(lambda: web.script("return !!document.querySelector('.timeline-chart');"), bool, "filtered timeline")
    web.named("Show all events", "#analysis-drawer")
    expected_flags = {"safe": sum(i % 4 == 0 and i % 5 != 0 for i in range(1, data["total"] + 1)),
                      "critical": sum(i % 4 == 2 and i % 5 != 0 for i in range(1, data["total"] + 1)), "suspicious": 0, "unflagged": 0}
    wait_for(flag_totals, lambda value: value == expected_flags, "timeline shares search and flag selections")
    web.close_drawer()
    web.flags([])
    web.write('[aria-label="Search rows"]', "")
    web.applied(search="", flagFilter="all")
    web.results(data["total"])
    report["analysis"] = {"top_values": values, "only_active_drawer": True, "height_preserved": True,
                          "focused": focused, "all_event_count": sum(bucket["count"] for bucket in buckets), "flag_counts": {flag: sum(bucket[flag] for bucket in buckets) for flag in ["safe", "suspicious", "critical", "unflagged"]}, "raw_nanoseconds_preserved": True, "closed_heavy_requests": 0,
                          "same_flagged_count_edit_refresh": True, "filtered_flag_counts": expected_flags,
                          "cleared_datetime_columns_retire_results_and_reselect_fresh": True}


def timeline_gestures(web: WorkspaceView, data: dict[str, Any], report: dict[str, Any]) -> None:
    original_query = web.query()
    assert original_query.get("condition") is None, "The gesture fixture starts without Rules"
    web.drawer("Timeline")
    wait_for(lambda: web.script("return !!document.querySelector('.timeline-chart');"), bool, "timeline before gestures")
    point = web.script("const r=document.querySelector('.timeline-svg').getBoundingClientRect();return {x:Math.round(r.left+r.width/2),y:Math.round(r.top+r.height/2),left:Math.round(r.left),width:Math.round(r.width)};")
    before = web.checkpoint()
    web.script("window.__workspaceWheelEvents=[];window.addEventListener('wheel',event=>{if(event.target.closest?.('.timeline-svg')&&event.deltaY!==0)window.__workspaceWheelEvents.push({delta:event.deltaY,trusted:event.isTrusted});},true);")
    wheel_supported = True
    try:
        web.request("POST", web.route("actions"), {"actions": [{"type": "wheel", "id": "native-wheel", "actions": [
            {"type": "scroll", "x": point["x"], "y": point["y"], "deltaX": 0, "deltaY": -20 * index, "duration": 0} for index in range(1, 11)
        ]}]})
    except AssertionError as error:
        if not any(word in str(error).lower() for word in ["unsupported", "unknown action", "wheel"]):
            raise
        wheel_supported = False
        report["unverified"].append(f"Native wheel action unavailable in WebDriver: {error}")
    if wheel_supported:
        events = web.script("return window.__workspaceWheelEvents;")
        assert len(events) == 10 and all(event["trusted"] for event in events), events
        wait_for(lambda: any(entry["name"] == "histogram" for entry in web.trace(after=before)), bool, "wheel zoom native histogram")
        time.sleep(.3)
        calls = sum(entry["name"] == "histogram" for entry in web.trace(after=before))
        assert calls == 1, f"One rapid10-eventwheelburst must request one histogram, observed {calls}"
    for action in ["Zoom in", "Pan left"]:
        before = web.checkpoint()
        web.named(action, "#analysis-drawer")
        wait_for(lambda: next((entry for entry in reversed(web.trace(after=before)) if entry["name"] == "histogram"), None), lambda entry: bool(entry and "result" in entry), f"{action} completes")
    def drag_period() -> None:
        point = web.script("const r=document.querySelector('.timeline-svg').getBoundingClientRect();return {x:Math.round(r.left+r.width*.3),to:Math.round(r.left+r.width*.7),y:Math.round(r.top+r.height*.5)};")
        web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "native-mouse", "parameters": {"pointerType": "mouse"}, "actions": [
            {"type": "pointerMove", "x": point["x"], "y": point["y"], "duration": 0, "origin": "viewport"},
            {"type": "pointerDown", "button": 0}, {"type": "pointerMove", "x": point["to"], "y": point["y"], "duration": 150, "origin": "viewport"},
            {"type": "pointerUp", "button": 0}
        ]}]})

    def show_full_period() -> None:
        start = web.checkpoint()
        button = web.node('[aria-label="Show all events"]')
        assert not web.script("return arguments[0].disabled;", button), "A time filter can be reset even when its selected period is empty"
        web.click(button)
        web.applied(**original_query)
        web.results(data["total"])
        completed = wait_for(lambda: next((entry for entry in reversed(web.trace(after=start))
            if entry["name"] == "histogram" and "result" in entry
            and entry["request"].get("projectId") == data["id"]
            and entry["request"].get("column") == data["columns"]["timestamp"]
            and entry["request"].get("condition") is None
            and entry["request"].get("range") is None
            and entry["request"].get("focus") is False), None),
            bool, "Show all clears the selected time filter and loads the complete period")
        assert completed["result"]["outside"] == 0 and not completed["result"].get("auto_focused", False)
        wait_for(lambda: web.script("return Number(document.querySelector('.timeline-chart')?.dataset.outside??-1);"),
                 lambda count: count == 0, "full event period is visibly restored")

    drag_period()
    wait_for(lambda: web.query().get("condition"), bool, "pointer drag selects a structured time range")
    web.close_drawer()
    web.drawer("Conditions")
    clauses = web.script("return [...document.querySelectorAll('.condition-row')].map(e=>({op:e.querySelector('select[aria-label=\"Operator\"]').value,value:e.querySelector('.condition-value[aria-label=\"Value\"]').value}));")
    assert [clause["op"] for clause in clauses] == ["regex", "ge", "le"], clauses
    assert clauses[0]["value"] == r"\S", clauses
    values = [clause["value"] for clause in clauses[1:]]
    assert all("." in value and len(value.split(".")[-1].removesuffix("Z")) == 9 for value in values), values
    web.close_drawer()
    web.drawer("Timeline")
    show_full_period()
    # The full fixture spans 2001 to 2026 with no events between them.
    # Selecting its middle interval verifies recovery from a zero-row range.
    drag_period()
    wait_for(lambda: web.query().get("condition"), bool, "dragging after Show all creates another time filter")
    web.results(0)
    show_full_period()
    web.close_drawer()
    web.drawer("Conditions")
    empty_editor = web.script("return {rows:document.querySelectorAll('.condition-row').length,groups:document.querySelectorAll('select[aria-label=\"Combine conditions\"]').length};")
    assert empty_editor == {"rows": 0, "groups": 1}, empty_editor
    web.close_drawer()
    report["timeline_gestures"] = {"native_wheel": wheel_supported, "native_nonzero_wheel_events": len(events) if wheel_supported else None,
                                   "zoom_and_pan": True, "native_pointer_drag": True, "exact_nanosecond_range_values": values,
                                   "show_all_resets_time_filter": True, "native_drag_after_show_all": True,
                                   "show_all_recovers_empty_time_filter": True}


def tab_workspace(web: WorkspaceView, data: dict[str, Any], root: Path, evidence: Path, report: dict[str, Any]) -> None:
    web.button("Last")
    web.results(data["total"])
    for flag in ["Critical", "Safe"]:
        button = web.script("return [...document.querySelectorAll('.data-row')].find(e=>e.querySelector('.cell.index')?.textContent.trim()==='512')?.querySelector('.flag-buttons button[aria-label=\"'+arguments[0]+'\"]');", flag)
        web.tap(button)
        wait_for(lambda: web.script("return [...document.querySelectorAll('.data-row')].find(e=>e.querySelector('.cell.index')?.textContent.trim()==='512')?.querySelector('.flag-buttons button.selected')?.getAttribute('aria-label');"), lambda value: value == flag, "last row flag remains reachable beside horizontal scrolling")
    memo = web.script("return [...document.querySelectorAll('.data-row')].find(e=>e.querySelector('.cell.index')?.textContent.trim()==='512')?.querySelector('.memo-button');")
    web.tap(memo)
    wait_for(lambda: web.script("return !!document.querySelector('[role=dialog][aria-label=\"Edit note for row 512\"]');"), bool, "last-row Add note opens")
    web.named("Cancel", ".memo-dialog")
    web.screenshot(evidence / "last-row-flags.png")
    web.button("First")
    web.results(data["total"])
    web.write('[aria-label="Search rows"]', "keep")
    web.applied(search="keep")
    web.drawer("Conditions")
    web.named("Add condition", ".condition-editor")
    web.choose('.condition-row select[aria-label="Column"]', data["columns"]["score"])
    web.write('.condition-row .condition-value[aria-label="Value"]', "100")
    web.choose('.condition-row select[aria-label="Operator"]', "ge")
    web.named("Add group", ".condition-editor")
    web.choose('select[aria-label="Combine conditions"]', "or", 1)
    for index, value in enumerate(["keep", "drop"], 1):
        web.named("Add condition", ".condition-group .condition-group")
        web.choose('.condition-row select[aria-label="Column"]', data["columns"]["cohort"], index)
        web.write('.condition-row .condition-value[aria-label="Value"]', value, index)
        web.choose('.condition-row select[aria-label="Operator"]', "eq", index)
    conditions = web.script("return {kinds:[...document.querySelectorAll('select[aria-label=\"Combine conditions\"]')].map(e=>e.value),values:[...document.querySelectorAll('.condition-value[aria-label=\"Value\"]')].map(e=>e.value)};")
    assert conditions == {"kinds": ["and", "or"], "values": ["100", "keep", "drop"]}, conditions
    web.async_script("const done=arguments[arguments.length-1];requestAnimationFrame(()=>requestAnimationFrame(()=>done(true)));")
    boolean_layout = web.script("""
      const outer=document.querySelector('.condition-editor .condition-group'),inner=outer.querySelector('.condition-group');
      return {nestedIndent:inner.getBoundingClientRect().left-outer.getBoundingClientRect().left,
        groups:[outer,inner].map(group=>{
          const kind=group.querySelector(':scope>.group-toolbar>.group-kind'),s=getComputedStyle(kind),
            rail=group.querySelector(':scope>.group-children'),r=getComputedStyle(rail),box=kind.getBoundingClientRect();
          return {kind:kind.value,font:parseFloat(s.fontSize),weight:Number(s.fontWeight),border:parseFloat(s.borderLeftWidth),
            reachable:kind.contains(document.elementFromPoint(box.left+box.width/2,box.top+box.height/2)),
            railWidth:parseFloat(r.borderLeftWidth),railStyle:r.borderLeftStyle,
            connectors:[...rail.children].filter(e=>e.classList.contains('condition-connector')).map(e=>({
              kind:e.dataset.kind,text:e.textContent.trim(),weight:Number(getComputedStyle(e).fontWeight)}))};
        })};
    """)
    assert boolean_layout["nestedIndent"] > 0, boolean_layout
    for group, kind in zip(boolean_layout["groups"], ["and", "or"]):
        assert group["kind"] == kind and group["reachable"], group
        assert group["connectors"] and all(item["kind"] == kind and item["text"] == kind.upper()
                                            for item in group["connectors"]), group
    web.screenshot(evidence / "filter-and-or.png")
    report["condition_boolean_layout"] = boolean_layout
    web.close_drawer()
    expected = sum(i >= 100 and i % 5 != 0 for i in range(1, data["total"] + 1))
    web.results(expected)
    header = web.script("return [...document.querySelectorAll('.data-header button')].find(e=>e.querySelector('.header-label')?.textContent.trim()==='score');")
    web.tap(header)
    web.applied(sortDirection="asc", sortKey=data["columns"]["score"])
    web.tap(header)
    web.applied(sortDirection="desc", sortKey=data["columns"]["score"])
    web.results(expected)
    web.named("Choose visible columns")
    web.click(web.element(f'#column-{data["columns"]["col_27"]}'))
    configured_columns_js = "return [...document.querySelectorAll('#visible-column-menu input[type=checkbox]:checked')].map(e=>e.id.slice('column-'.length));"
    configured_before = web.script(configured_columns_js)
    expected_columns = [column for label, column in data["columns"].items() if label != "col_27"]
    assert configured_before == expected_columns, configured_before
    web.named("Done", "#visible-column-menu")
    web.write('.row-jump input[type="number"]', "242")
    web.button("Go")
    wait_for(web.state, lambda state: any(row["id"] == 242 and row["top"] >= state["top"] - 1 and row["bottom"] <= state["bottom"] + 1 for row in state.get("rows", [])), "original242fullyvisible")
    for row in [242, 243]:
        web.click(web.element(f'input[aria-label="Select row {row}"]'))
    web.horizontal(200)
    # Physical scrolling is immediate; the mounted column window follows the
    # next frame. Snapshot the settled viewport, not an old DOM window.
    web.async_script("const done=arguments[arguments.length-1];requestAnimationFrame(()=>requestAnimationFrame(()=>done(true)));")
    before = web.results(expected)
    before_query = web.query()
    assert before["selectionTotal"] == 2 and sorted(before["selectedIds"]) == [242, 243], before
    source = root / f"secondary-{uuid.uuid4().hex[:8]}.json"
    source.write_text(json.dumps([{"source_id": f"r-{i:07d}", "other": "secondary marker"} for i in range(1, 257)]), encoding="utf-8")
    second = web.command("create_project", {"path": str(source)})
    second_id = second["meta"]["id"]
    open_project(web, second["meta"]["name"])
    web.results(256)
    assert web.state()["tabs"] == 2 and web.state()["views"] == 1
    web.write('[aria-label="Search rows"]', "secondary")
    web.applied(projectId=second_id, search="secondary")
    web.results(256)
    web.tab(data["id"])
    web.applied(projectId=data["id"], search="keep", sortDirection="desc")
    web.results(expected)
    after = wait_for(web.state, lambda state: abs(state["scrollTop"] - before["scrollTop"]) <= 1 and abs(state["scrollLeft"] - before["scrollLeft"]) <= 1,
                     "tab restores actual vertical and horizontal DOM scroll positions")
    web.async_script("const done=arguments[arguments.length-1];requestAnimationFrame(()=>requestAnimationFrame(()=>done(true)));")
    after = web.results(expected)
    assert after["search"] == before["search"], (before, after)
    assert web.query() == before_query, (before_query, web.query())
    assert after["selectionTotal"] == 2 and sorted(after["selectedIds"]) == [242, 243], after
    assert abs(after["scrollTop"] - before["scrollTop"]) <= 1, (before, after)
    assert abs(after["scrollLeft"] - before["scrollLeft"]) <= 1 and before["scrollLeft"] == 200, (before, after)
    web.screenshot(evidence / "tabs-restored-table.png")
    # A virtualized header contains only nearby columns and may retain one
    # focused source column. The Columns menu exposes the saved logical set.
    web.named("Choose visible columns")
    configured_after = web.script(configured_columns_js)
    assert configured_after == configured_before, (configured_before, configured_after)
    web.named("Done", "#visible-column-menu")
    web.drawer("Conditions")
    restored = web.script("return {kinds:[...document.querySelectorAll('select[aria-label=\"Combine conditions\"]')].map(e=>e.value),values:[...document.querySelectorAll('.condition-value[aria-label=\"Value\"]')].map(e=>e.value)};")
    assert restored == conditions, restored
    web.screenshot(evidence / "tabs-restored-conditions.png")
    web.close_drawer()
    web.request("POST", web.route("window/rect"), {"width": 320, "height": 827})
    web.tap(web.element(f'#project-tab-{data["id"]}'))
    def arrow(value: str) -> None:
        web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "native-keyboard", "actions": [
            {"type": "keyDown", "value": value}, {"type": "keyUp", "value": value}
        ]}]})
    arrow("\ue014")
    wait_for(lambda: web.state()["active"], lambda value: value == f"project-tab-{second_id}", "ArrowRight switches to second narrow tab")
    narrow = wait_for(lambda: web.script("const p=document.querySelector('.project-tabs'),e=p.querySelector('[aria-selected=true]'),r=e.getBoundingClientRect();return {left:r.left,right:r.right,width:innerWidth,overflow:p.scrollWidth>p.clientWidth,scroll:p.scrollLeft};"),
                      lambda value: value["overflow"] and value["left"] >= -1 and value["right"] <= value["width"] + 1, "selected overflow tab is revealed")
    web.tap(web.element(f'#project-tab-{second_id}'))
    web.screenshot(evidence / "narrow-tabs.png")
    arrow("\ue012")
    wait_for(lambda: web.state()["active"], lambda value: value == f"project-tab-{data["id"]}", "ArrowLeft switches back to first narrow tab")
    web.request("POST", web.route("window/rect"), {"width": 1280, "height": 827})
    web.applied(projectId=data["id"], search="keep")
    web.results(expected)
    web.script("window.__workspaceHold={name:'query_project_rows',projectId:arguments[0],search:'never-present',total:0,ready:false,release:null};", data["id"])
    try:
        web.write('[aria-label="Search rows"]', "never-present")
        wait_for(lambda: web.script("return window.__workspaceHold.ready;"), bool, "real old-tab query response held")
        held = web.script("return {request:window.__workspaceHold.request,result:window.__workspaceHold.result};")
        assert held["request"]["search"] == "never-present" and held["result"]["total_filtered_rows"] == 0, held
        web.tab(second_id)
        web.applied(projectId=second_id, search="secondary")
        web.results(256)
        web.script("window.__workspaceHold.release();delete window.__workspaceHold;")
        web.async_script("const done=arguments[arguments.length-1];requestAnimationFrame(()=>requestAnimationFrame(()=>done(true)));")
        state = web.results(256)
        assert state["active"] == f"project-tab-{second_id}" and state["search"] == "secondary", state
    finally:
        web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;")
    web.named(f'Close {data["filename"]}')
    wait_for_tab_closed(web, data["id"])
    wait_for(lambda: web.state()["tabs"], lambda count: count == 1, "inactive tab closes")
    saved = web.saved_projects()
    assert {data["id"], second_id}.issubset({project["meta"]["id"] for project in saved})
    annotation = web.command("query_project_rows", {"projectId": data["id"], "offset": 9, "limit": 1})["rows"][0]
    assert annotation["flag"] == "critical" and annotation["memo"] == "Persist native audit", annotation
    open_project(web, data["name"])
    web.applied(projectId=data["id"], search="never-present")
    web.results(0)
    web.tab(second_id)
    web.results(256)
    web.named(f"Close {source.name}")
    wait_for(lambda: web.script("return document.querySelectorAll('[role=tab]').length;"), lambda value: value == 1, "active tab closes to remaining project")
    wait_for(lambda: web.state()["active"], lambda value: value == f'project-tab-{data["id"]}', "closing active tab selects remaining project")
    web.applied(projectId=data["id"], search="never-present")
    assert web.results(0)["views"] == 1
    assert len(web.saved_projects()) == 2
    report["tabs"] = {"csv_and_json": True, "restored_search_condition_sort_columns_scroll_selection": True,
                      "restored_visible_column_source_ids": configured_after,
                      "restored_scroll": {"before": {axis: before[axis] for axis in ["scrollTop", "scrollLeft"]},
                                          "after": {axis: after[axis] for axis in ["scrollTop", "scrollLeft"]}},
                      "restored_selected_original_ids": [242, 243], "late_native_response_ignored": True,
                      "closing_keeps_projects_and_annotations": True, "mounted_project_views": 1,
                      "last_row_actual_flag_change_restore": True, "last_row_add_memo": True, "narrow_keyboard_tab_reveal": narrow,
                      "held_old_query": held}



def pending_annotation_reopen(web: WorkspaceView, data: dict[str, Any], root: Path, report: dict[str, Any]) -> None:
    """Hold the native mutation before dispatch, then close and reopen its tab."""
    source = root / f"pending-write-{uuid.uuid4().hex[:8]}.csv"
    source.write_text("host,value\nalpha,one\nbeta,two\n", encoding="utf-8")
    project = web.command("create_project", {"path": str(source)})
    project_id = project["meta"]["id"]
    open_project(web, project["meta"]["name"])
    web.results(2)
    web.script("window.__workspaceBeforeCommit={name:'update_flag',projectId:arguments[0],rowIndex:0,ready:false,release:null};", project_id)
    try:
        button = web.script("return [...document.querySelectorAll('.data-row')].find(e=>e.querySelector('.cell.index')?.textContent.trim()==='1')?.querySelector('.flag-buttons button[aria-label=\"Safe\"]');")
        web.tap(button)
        wait_for(lambda: web.script("return window.__workspaceBeforeCommit.ready;"), bool, "annotation held before native dispatch")
        held = next(entry for entry in reversed(web.trace()) if entry["name"] == "update_flag" and entry["request"].get("projectId") == project_id)
        assert held["dispatched"] is False, held
        uncommitted = web.command("query_project_rows", {"projectId": project_id, "offset": 0, "limit": 1})
        assert uncommitted["rows"][0]["flag"] == "" and uncommitted["annotated_total"] == 0, uncommitted
        web.named(f"Close {source.name}")
        wait_for_tab_closed(web, project_id)
        wait_for(lambda: web.state()["active"], lambda value: value == f'project-tab-{data["id"]}', "other case activates while annotation is blocked")
        web.applied(projectId=data["id"], search="never-present")
        web.results(0)

        # Select through the actual project menu without awaiting its close:
        # the UI intentionally waits for this case's pending mutation first.
        web.named("Open project menu")
        web.named("Refresh projects", ".workspace-drawer")
        card = wait_for(lambda: web.script("return [...document.querySelectorAll('.project-card')].find(e=>e.querySelector('.project-name')?.textContent.trim()===arguments[0])??null;", project["meta"]["name"]), bool, "pending case in saved project list")
        before = web.checkpoint()
        web.click(card)
        wait_for(lambda: web.state()["active"], lambda value: value == f"project-tab-{project_id}", "reopened pending case selected")
        web.async_script("const done=arguments[arguments.length-1];requestAnimationFrame(()=>requestAnimationFrame(()=>done(true)));")
        time.sleep(.2)
        assert web.script("return !document.querySelector('.project-view')&&document.querySelector('main')?.textContent.includes('Loading project');"), "The replacement case must wait instead of querying stale annotations"
        assert not any(entry["name"] == "load_project" and entry["request"].get("projectId") == project_id for entry in web.trace(after=before)), "Pending annotation must settle before metadata-only native load is dispatched"
        web.script("window.__workspaceBeforeCommit.release();delete window.__workspaceBeforeCommit;")
        wait_for(lambda: web.script("return !document.querySelector('.workspace-drawer');"), bool, "project menu closes after annotation commit")
        web.results(2)
        wait_for(lambda: web.script("return [...document.querySelectorAll('.data-row')].find(e=>e.querySelector('.cell.index')?.textContent.trim()==='1')?.querySelector('.flag-safe.selected')!==null&&document.querySelector('.table-meta-right')?.textContent.trim()==='Flagged 1';"), bool, "reopened row and Flagged counter include the old tab's committed edit")
        loaded = next(entry for entry in web.trace(after=before) if entry["name"] == "load_project" and entry["request"].get("projectId") == project_id)
        assert loaded["requestId"], loaded
        saved = web.command("query_project_rows", {"projectId": project_id, "offset": 0, "limit": 1})
        assert saved["rows"][0]["flag"] == "safe" and saved["annotated_total"] == 1, saved
        report["pending_annotation_reopen"] = {"held_before_native_dispatch": True, "different_case_independent": True,
            "reopened_case_waited": True, "saved_flag": "safe", "flagged_count": 1,
            "metadata_only_owned_load": True}
        web.named(f"Close {source.name}")
        web.results(0)
    finally:
        web.script("window.__workspaceBeforeCommit?.release?.();delete window.__workspaceBeforeCommit;")


def themes(app: NativeApp, root: Path, evidence: Path, report: dict[str, Any]) -> None:
    definitions = Path(__file__).resolve().parents[2] / "definitions"
    theme_definitions = [json.loads(path.read_text(encoding="utf-8")) for path in (definitions / "themes").glob("*.json")]
    catalog = {definition["id"]: definition for definition in theme_definitions}
    base_tokens = json.loads((definitions / "theme-base.json").read_text(encoding="utf-8"))
    web = app.web
    selector = 'select[aria-label="Theme"]'
    web.named("Workspace options")
    available = web.script("return Array.from(document.querySelector(arguments[0]).options, option => option.value);", selector)
    assert len(available) == len(catalog) and set(available) == catalog.keys(), available
    orders = [catalog[theme]["order"] for theme in available]
    assert orders == sorted(orders), available
    # Use a non-default theme for the one restart so fallback cannot pass it.
    representative = next(theme for theme in reversed(available) if theme != "light")

    def saved_themes() -> list[str | None]:
        try:
            return [json.loads(path.read_text(encoding="utf-8")).get("theme") for path in root.rglob("theme.json")]
        except (OSError, json.JSONDecodeError):
            return []

    def apply(theme: str) -> None:
        if web.script("return document.documentElement.dataset.theme;") == theme:
            web.choose(selector, "light" if theme != "light" else representative)
        web.choose(selector, theme)
        wait_for(lambda: web.script("return document.documentElement.dataset.theme;"),
                 lambda value: value == theme, f"{theme} CSS variables applied")
        wait_for(saved_themes, lambda value: theme in value, f"{theme} written to native settings")

    for theme in available:
        apply(theme)
        surfaces = web.script("""
          const canvas = document.createElement('canvas').getContext('2d');
          const style = getComputedStyle(document.documentElement);
          return ['--bg', '--surface'].map(name => {
            canvas.clearRect(0, 0, 1, 1);
            canvas.fillStyle = 'transparent';
            canvas.fillStyle = style.getPropertyValue(name);
            canvas.fillRect(0, 0, 1, 1);
            return [...canvas.getImageData(0, 0, 1, 1).data];
          });
        """)
        tokens = base_tokens | catalog[theme]["tokens"]
        expected = [[*bytes.fromhex(tokens[name][1:]), 255] for name in ("bg", "surface")]
        assert surfaces == expected, (theme, surfaces, expected)
        web.screenshot(evidence / f"theme-{theme}.png")
    if available[-1] != representative:
        apply(representative)
    app.end_session()
    web = app.start()
    wait_for(lambda: web.script("return document.documentElement.dataset.theme;"),
             lambda value: value == representative, f"{representative} survives actual native restart")
    report["themes"] = {"applied_and_rendered": available, "restored_after_native_restart": representative}


def main() -> None:
    stages = [
        ("native external file drop and manual import", lambda: verify_file_drop(web, data, root, evidence, report)),
        ("review query feedback, note width and row navigation", lambda: verify_review_fixes(web, data, root, evidence, report)),
        ("normal close drains saves before exit", lambda: verify_graceful_close(app, data, root, evidence, report)),
        ("IOC validation and ordered annotation export", lambda: verify_boundary_integrity(web, data, root, evidence, report)),
        ("explicit GUI annotation restore", lambda: verify_annotation_restore(web, data, root, evidence, report)),
        ("explicit import recovery and persisted diagnostics", lambda: verify_import_recovery(web, data, root, evidence, report)),
        ("opt-in preview, complete diagnostics and encoded recovery", lambda: verify_import_refinements(web, data, root, evidence, report)),
        ("flexible datetime display and exact comparisons", lambda: verify_datetime_flex(web, data, root, evidence, report)),
        ("review source positions and report ownership", lambda: verify_review_integrity(web, data, root, evidence, report)),
        ("Recent deletion confirmation and committed rows", lambda: verify_recent_delete(web, data, root, evidence, report)),
        ("responsive storage writes under SQLite lock", lambda: verify_storage_responsiveness(web, data, root, evidence, report)),
        ("native content security policy", lambda: verify_content_policy(web, report)),
        ("scoped native filesystem access", lambda: verify_fs_scope(web, root, report)),
        ("failed annotation reconciliation", lambda: verify_annotation_failures(web, data, root, report)),
        ("annotation edits preserve unchanged table rows", lambda: verify_annotation_rendering(web, data, root, report)),
        ("analysis preserves investigation rules", lambda: verify_investigation_filters(web, data, root, evidence, report)),
        ("compact responsive toolbar", lambda: verify_toolbar(web, data, evidence, report)),
        ("bookmark menu and surrounding rows", lambda: verify_bookmarks(web, data, root, report)),
        ("drawer switching and blank-area dismissal", lambda: verify_drawer_interaction(web, data, evidence, report)),
        ("condition add button affordance", lambda: verify_condition_buttons(web, evidence, report)),
        ("feedback usability and sticky cells", lambda: verify_feedback(web, data, root, evidence, report)),
        ("refined imports, scope, grouping and styling", lambda: verify_refinements(web, data, root, evidence, report)),
        ("stable stripes while scrolling", lambda: verify_scroll_rendering(web, data, evidence, report)),
        ("virtualized wide table and unchanged rows", lambda: verify_wide_table(web, data, root, evidence, report)),
        ("saved arbitrary column pinning", lambda: verify_column_pinning(web, data, root, evidence, report)),
        ("column ordering, widths and ISO display", lambda: verify_column_presentation(web, data, root, evidence, report)),
        ("compact scrollable row detail", lambda: verify_compact_detail(web, data, root, evidence, report)),
        ("full row detail and sparse flagged timeline", lambda: verify_detail_timeline(web, data, root, evidence, report)),
        ("flag filters and bulk/export", lambda: flag_filters(web, data, root, report)),
        ("deep rule history scroll restoration", lambda: verify_history_scroll(web, data, root, report)),
        ("decimal rule comparisons and format checks", lambda: verify_decimal_filters(web, data, root, report)),
        ("unified bulk annotation form", lambda: verify_bulk_form(web, data, root, evidence, report)),
        ("visible tags and annotation search", lambda: verify_tag_usage(web, data, root, evidence, report)),
        ("columns and header", lambda: columns_and_header(web, data, root, report)),
        ("analysis drawers and timeline", lambda: analysis(web, data, evidence, report)),
        ("UTC datetime grouping", lambda: verify_datetime_groups(web, data, root, evidence, report)),
        ("observation ranges, nearby events and UTC offsets", lambda: verify_observed_events(web, data, root, evidence, report)),
        ("portable presets and explicit IOC application", lambda: verify_presets_iocs(web, data, root, evidence, report)),
        ("timeline wheel/pan/drag", lambda: timeline_gestures(web, data, report)),
        ("project tab close menu", lambda: verify_tab_close_menu(web, data, root, evidence, report)),
        ("multiple project tabs", lambda: tab_workspace(web, data, root, evidence, report)),
        ("pending annotation close and reopen", lambda: pending_annotation_reopen(web, data, root, report)),
        ("table text size without layout changes", lambda: verify_table_text(app, data, root, evidence, report)),
        ("note text and composition confirmation", lambda: verify_memo_ime(app, data, root, evidence, report)),
        ("all available themes and builtin theme restart", lambda: themes(app, root, evidence, report)),
        ("shared patterns and extraction result tabs", lambda: verify_extract(app, data, root, evidence, report)),
        ("custom themes and managed wallpaper", lambda: verify_appearance(app, data, root, evidence, report)),
    ]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, help="Embedded desktop binary required to run checks")
    parser.add_argument("--driver", default="tauri-driver")
    parser.add_argument("--native-driver", default=native_driver_default())
    parser.add_argument("--output", type=Path, default=Path("target/native-workspace-ui"))
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--stage", metavar="NAME", action="append",
                           help="Run an exact stage name. Repeat to select stages in suite order.")
    selection.add_argument("--list-stages", action="store_true", help="Print stage names and exit")
    selection.add_argument("--table-presentation-only", action="store_true")
    selection.add_argument("--memo-ime-only", action="store_true")
    selection.add_argument("--integrity-only", action="store_true")
    selection.add_argument("--boundary-only", action="store_true")
    selection.add_argument("--ioc-only", action="store_true")
    selection.add_argument("--close-only", action="store_true")
    selection.add_argument("--file-drop-only", action="store_true")
    selection.add_argument("--extensions-only", action="store_true")
    selection.add_argument("--grouping-only", action="store_true")
    selection.add_argument("--import-recovery-only", action="store_true")
    args = parser.parse_args()
    stage_names = [name for name, _ in stages]
    if args.list_stages:
        print("\n".join(stage_names))
        return
    selected_stages = set(args.stage or [])
    unknown = selected_stages.difference(stage_names)
    if unknown:
        parser.error(f"unknown stage {min(unknown)!r}; use --list-stages")
    if args.binary is None:
        parser.error("the following arguments are required: --binary")
    args.binary.resolve(strict=True)
    evidence = args.output.resolve() / uuid.uuid4().hex[:12]
    evidence.mkdir(parents=True)
    report: dict[str, Any] = {"started_utc": datetime.now(timezone.utc).isoformat(), "passed": False,
                              "unverified": ["Log import and CSV export picker interaction (selected paths are supplied by the harness)"], "stages": []}
    with native_workspace(prefix="trivium-native-workspace-") as temporary:
        root = Path(temporary)
        app = None
        stage = "startup"
        try:
            app = NativeApp(args, root, evidence)
            web = app.start()
            data = fixture(web, root)
            open_project(web, data["name"])
            web.results(data["total"])
            report["default_viewport"] = {"window": [1280, 827], "table_height": web.view()["viewportHeight"]}
            web.screenshot(evidence / "default-table.png")
            for stage, run in stages:
                if selected_stages and stage not in selected_stages:
                    continue
                if args.import_recovery_only and stage not in {"explicit import recovery and persisted diagnostics", "opt-in preview, complete diagnostics and encoded recovery", "flexible datetime display and exact comparisons", "review source positions and report ownership"}:
                    continue
                if args.grouping_only and stage not in {"refined imports, scope, grouping and styling", "UTC datetime grouping",
                        "deep rule history scroll restoration", "observation ranges, nearby events and UTC offsets"}:
                    continue
                if args.extensions_only and stage not in {"project tab close menu", "shared patterns and extraction result tabs", "custom themes and managed wallpaper"}:
                    continue
                if args.file_drop_only and stage not in {"native external file drop and manual import", "column ordering, widths and ISO display"}:
                    continue
                if args.close_only and stage != "normal close drains saves before exit":
                    continue
                if args.memo_ime_only and stage != "note text and composition confirmation":
                    continue
                if args.boundary_only and stage not in {"IOC validation and ordered annotation export", "explicit GUI annotation restore", "Recent deletion confirmation and committed rows", "responsive storage writes under SQLite lock"}:
                    continue
                if args.ioc_only and stage != "portable presets and explicit IOC application":
                    continue
                if args.integrity_only and stage not in {"native content security policy", "scoped native filesystem access",
                        "failed annotation reconciliation", "annotation edits preserve unchanged table rows",
                        "analysis preserves investigation rules"}:
                    continue
                if args.table_presentation_only and stage not in {"compact responsive toolbar", "bookmark menu and surrounding rows",
                        "column ordering, widths and ISO display", "observation ranges, nearby events and UTC offsets",
                        "table text size without layout changes"}:
                    continue
                print(f"CHECK: {stage}", flush=True)
                web.script("window.__workspaceTestStage=arguments[0];", stage)
                run()
                web = app.web
                report["stages"].append(stage)
                print(f"PASS: {stage}", flush=True)
            stage = "final validation"
            assert report["stages"], "No native checks were selected."
            sessions = app.sessions + [app.web.diagnostics()]
            assert not any(session.get("ipc_errors_lost", 0) for session in sessions), "Native IPC error history overflowed"
            js_errors = [error for session in sessions for error in session["js_errors"]]
            emit_workspace_js_errors(js_errors, report["stages"])
            assert not js_errors
            errors = [entry for session in sessions for entry in session["ipc"] if "error" in entry]
            cancelled = [entry for entry in errors if entry["error"] == "Cancelled." and entry["name"] in HEAVY | {"query_project_rows", "load_project", "locate_project_row", "get_cell", "get_row_cells", "group_tree", "bulk_preview"}]
            # The feedback scenario deliberately types one invalid timestamp;
            # its query must reject that exact literal rather than coerce it.
            expected_invalid = [entry for entry in errors if entry["name"] == "query_project_rows"
                and entry["request"].get("projectId") == data["id"]
                and entry["request"].get("condition") == {"column": data["columns"]["timestamp"],
                    "op": "ge", "values": ["not-a-timestamp"], "negated": False}
                and entry["error"] == "Ordered comparison requires an exact finite number or a recognized datetime: not-a-timestamp"]
            rejected_ioc = report.get("presets_iocs", {}).get("invalid_flags", {})
            expected_invalid_ioc = [entry for entry in errors if entry["name"] == "import_iocs"
                and entry["request"].get("projectId") == rejected_ioc.get("project_id")
                and entry["request"].get("path") == rejected_ioc.get("csv_path")
                and entry["error"] == rejected_ioc.get("csv_error")]
            assert len(expected_invalid_ioc) == (1 if rejected_ioc else 0), expected_invalid_ioc
            boundary_expected = report.get("boundary_expected_errors", [])
            expected_boundary = [entry for entry in errors if any(
                all(entry.get(key) == expected[key] for key in ("name", "request", "error"))
                for expected in boundary_expected)]
            assert len(expected_boundary) == len(boundary_expected), expected_boundary
            emit_unexpected_ipc_errors([entry for entry in errors if entry not in cancelled
                and entry not in expected_invalid and entry not in expected_invalid_ioc and entry not in expected_boundary])
            assert all(entry in cancelled or entry in expected_invalid or entry in expected_invalid_ioc or entry in expected_boundary for entry in errors), errors
            report["expected_invalid_timestamp_queries"] = len(expected_invalid)
            report["expected_invalid_ioc_imports"] = len(expected_invalid_ioc)
            report["cancelled_superseded_queries"] = len(cancelled)
        except Exception as error:
            emit_workspace_failure(stage, error)
            report["error"] = str(error)
            if app is not None and app.web.session:
                try:
                    report["last_view"] = app.web.state()
                    app.web.screenshot(evidence / "failure.png")
                except Exception:
                    pass
            raise
        finally:
            try:
                if app is not None:
                    app.close()
            finally:
                report["sessions"] = app.sessions if app is not None else []
                report["transport_retries"] = app.web.transport_retries if app is not None else []
                (evidence / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    report["passed"] = True
    (evidence / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Evidence: {evidence / 'report.json'}", flush=True)


if __name__ == "__main__":
    main()
