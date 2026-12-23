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
import traceback
from typing import Any
from urllib.error import URLError
import uuid

from checks.analysis.datetime_flex import verify_datetime_flex
from checks.analysis.datetime_group import verify_datetime_groups
from checks.analysis.decimal_filter import verify_decimal_filters
from checks.analysis.detail_timeline import verify_detail_timeline
from checks.analysis.investigation import verify_investigation
from checks.analysis.drawers import HEAVY, verify_analysis
from checks.analysis.extract import verify_extract
from checks.analysis.history_scroll import verify_history_scroll
from checks.analysis.investigation_filter import verify_investigation_filters
from checks.analysis.timeline_gestures import verify_timeline_gestures
from checks.annotations.annotation_failure import verify_annotation_failures
from checks.annotations.annotation_render import verify_annotation_rendering
from checks.annotations.annotation_restore import verify_annotation_restore
from checks.annotations.bookmark import verify_bookmarks
from checks.annotations.bulk_form import verify_bulk_form
from checks.annotations.flag_filters import FLAGS, verify_flag_filters
from checks.annotations.memo_ime import verify_memo_ime
from checks.annotations.pending_annotation_reopen import verify_pending_annotation_reopen
from checks.annotations.preset_ioc import verify_presets_iocs
from checks.annotations.tag_usage import verify_tag_usage
from checks.appearance.appearance import verify_appearance
from checks.appearance.table_text import verify_table_text
from checks.appearance.themes import verify_themes
from checks.files.file_drop import verify_file_drop
from checks.files.fs_scope import verify_fs_scope
from checks.files.import_recovery import verify_import_recovery
from checks.files.import_refinements import verify_import_refinements
from checks.table.column_pin import verify_column_pinning
from checks.table.column_presentation import verify_column_presentation
from checks.table.columns_and_header import verify_columns_and_header
from checks.table.compact_detail import verify_compact_detail
from checks.table.scroll_render import verify_scroll_rendering
from checks.table.wide_table import verify_wide_table
from checks.workspace.boundary_integrity import verify_boundary_integrity
from checks.workspace.csp import verify_content_policy
from checks.workspace.feedback import verify_feedback
from checks.workspace.graceful_close import verify_graceful_close
from checks.workspace.observed_events import verify_observed_events
from checks.workspace.recent_batch import verify_recent_batch
from checks.workspace.recent_delete import verify_recent_delete
from checks.workspace.refinement import verify_refinements
from checks.workspace.review_fixes import verify_review_fixes
from checks.workspace.review_integrity import verify_review_integrity
from checks.workspace.storage_responsiveness import verify_storage_responsiveness
from checks.workspace.tab_menu import verify_tab_close_menu
from checks.workspace.tab_workspace import verify_tab_workspace
from checks.workspace.toolbar import verify_toolbar, verify_condition_buttons, verify_drawer_interaction
from row_navigation import ELEMENT, WebView, column_ids, free_port, open_project, wait_for
from runtime import ApplicationSession, IPC_COMMAND_JS, PickerTimeout, isolated_environment, native_driver_default, native_workspace, start_driver, stop_driver


TOOLS = {"Conditions": "conditions", "Extract": "extract", "Column stats": "stats", "Groups": "groups", "Time analysis": "time", "Timeline": "timeline", "Presets": "presets", "Bulk annotation": "bulk", "IOC rules": "iocs"}
IPC_COMMANDS = frozenset({
    "show_text_menu", "read_import_text", "read_preference", "write_preference", "preview_import", "preview_skipped_records",
    "choose_import_files", "forget_import_file", "choose_save_destination", "forget_save_destination",
    "export_definition_file", "export_import_report", "list_project_tags",
    "preview_datetime_format", "save_datetime_format", "cancel_operation_request",
    "list_formats", "save_format", "delete_format", "extract_values",
    "import_wallpaper", "load_wallpaper", "clear_wallpaper", "save_theme_profile",
    "list_projects", "create_project", "delete_project", "project_exists", "load_project", "load_column_kinds", "query_project_rows",
    "locate_project_row", "get_cell", "get_row_cells", "get_comparison_rows", "cancel_request_jobs",
    "save_iocs", "import_iocs", "export_iocs", "update_flag", "export_project",
    "column_stats", "histogram", "group_tree", "open_group_csv", "open_nearby_csv", "count_log", "open_logs_csv",
    "time_analysis", "bulk_preview", "bulk_update", "bulk_undo",
    "save_preset", "load_preset", "validate_condition_values",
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
        print(f"::error title=Native WebView JavaScript::{stage}, {category}, script column {column}", flush=True)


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
        owned = path.parent == native or native / "checks" in path.parents
        if owned and re.fullmatch(r"[a-z_][a-z0-9_]{0,63}\.py", path.name):
            # Prefer the checkpoint over shared wait/driver wrappers.
            wrapper = path.name in {"row_navigation.py", "fixture_cleanup.py"} or (
                path.name == "workspace_ui.py" and isinstance(frame.f_locals.get("self"), WebView))
            if not wrapper or not location:
                location = f" at {path.name}:{line}"
    # The caller selects stage only from its fixed checkpoint labels below.
    detail = f"; {error.detail}" if isinstance(error, PickerTimeout) else ""
    message = f"Native workspace failed: {stage} ({kind}{location}){detail}"
    message = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    print(f"::error title=Native workspace::{message}", flush=True)


class WorkspaceView(WebView):
    def text_history(self, *, redo: bool = False) -> None:
        """Send the same command as the native Edit menu."""
        assert self.async_script("""
          const done=arguments[arguments.length-1];
          window.__TAURI_INTERNALS__.invoke('plugin:event|emit', {event:'trivium:text-history', payload:arguments[0]})
            .then(()=>done(true),()=>done(false));
        """, redo)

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

    def fill(self, selector: str, value: str, index: int = 0) -> None:
        # Send one input event so a slow driver cannot submit a partial query or format.
        self.script("""
          const [field, value] = arguments;
          field.focus();
          if (document.activeElement !== field || field.readOnly) throw Error("Field is not editable");
          field.value = value;
          field.dispatchEvent(new Event("input", {bubbles: true}));
        """, self.node(selector, index), value)

    def write(self, selector: str, value: str, index: int = 0) -> None:
        if value and selector == '[aria-label="Search rows"]':
            return self.fill(selector, value, index)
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
            if(!name||name.startsWith('plugin:'))return original.call(window,input,options,...rest);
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

    def flags(self, tokens: list[str] | None = None) -> str:
        self.close_drawer()
        if not self.script("return !!document.querySelector('#flag-filter-menu');"):
            self.click(self.element('button[aria-controls="flag-filter-menu"]'))
        if tokens is None:
            self.named("Clear selection", "#flag-filter-menu")
            assert self.script("return !document.querySelector('#flag-filter-menu input:checked')")
            tokens = []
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
    ids = column_ids(detail)
    assert len(ids) == 27, ids
    return {"id": project_id, "name": project["meta"]["name"], "filename": source.name, "source": source,
            "columns": ids, "sha": sha, "total": total, "timestamps": timestamps}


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
        ("matching import columns and Recent selection", lambda: verify_recent_batch(web, root, evidence)),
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
        ("cross-log investigation", lambda: verify_investigation(web, data, root, evidence)),
        ("flag filters and bulk/export", lambda: verify_flag_filters(web, data, root, report)),
        ("deep rule history scroll restoration", lambda: verify_history_scroll(web, data, root, report)),
        ("decimal rule comparisons and format checks", lambda: verify_decimal_filters(web, data, root, report)),
        ("unified bulk annotation form", lambda: verify_bulk_form(web, data, root, evidence, report)),
        ("visible tags and annotation search", lambda: verify_tag_usage(web, data, root, evidence, report)),
        ("columns and header", lambda: verify_columns_and_header(web, data, root, report)),
        ("analysis drawers and timeline", lambda: verify_analysis(web, data, evidence, report)),
        ("UTC datetime grouping", lambda: verify_datetime_groups(web, data, root, evidence, report)),
        ("observation ranges, nearby events and UTC offsets", lambda: verify_observed_events(web, data, root, evidence, report)),
        ("portable presets and explicit IOC application", lambda: verify_presets_iocs(web, data, root, evidence, report)),
        ("timeline wheel/pan/drag", lambda: verify_timeline_gestures(web, data, report)),
        ("project tab close menu", lambda: verify_tab_close_menu(web, data, root, evidence, report)),
        ("multiple project tabs", lambda: verify_tab_workspace(web, data, root, evidence, report)),
        ("pending annotation close and reopen", lambda: verify_pending_annotation_reopen(web, data, root, report)),
        ("table text size without layout changes", lambda: verify_table_text(app, data, root, evidence, report)),
        ("note text and composition confirmation", lambda: verify_memo_ime(app, data, root, evidence, report)),
        ("all available themes and builtin theme restart", lambda: verify_themes(app, root, evidence, report)),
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
                if args.boundary_only and stage not in {"IOC validation and ordered annotation export", "explicit GUI annotation restore", "Recent deletion confirmation and committed rows", "matching import columns and Recent selection", "responsive storage writes under SQLite lock"}:
                    continue
                if args.ioc_only and stage != "portable presets and explicit IOC application":
                    continue
                if args.integrity_only and stage not in {"native content security policy", "scoped native filesystem access",
                        "failed annotation reconciliation", "annotation edits preserve unchanged table rows",
                        "analysis preserves investigation rules", "cross-log investigation"}:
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
            cancelled = [entry for entry in errors if entry["error"] == "Cancelled." and entry["name"] in HEAVY | {"count_log", "query_project_rows", "load_project", "load_column_kinds", "locate_project_row", "get_cell", "get_row_cells", "get_comparison_rows", "group_tree", "bulk_preview"}]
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
