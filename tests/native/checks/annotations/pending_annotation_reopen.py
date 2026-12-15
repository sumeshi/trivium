from __future__ import annotations

import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any

from fixture_cleanup import wait_for_tab_closed
from row_navigation import open_project, wait_for

if TYPE_CHECKING:
    from workspace_ui import WorkspaceView


def verify_pending_annotation_reopen(web: WorkspaceView, data: dict[str, Any], root: Path, report: dict[str, Any]) -> None:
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
