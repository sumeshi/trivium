from __future__ import annotations

import csv
from pathlib import Path
from typing import TYPE_CHECKING, Any

from checks.files.export_focus import verify_export_focus
from row_navigation import wait_for

if TYPE_CHECKING:
    from workspace_ui import WorkspaceView


FLAGS = [("Safe", "safe"), ("Suspicious", "suspicious"), ("Critical", "critical"), ("Unflagged", "none")]


def verify_flag_filters(web: WorkspaceView, data: dict[str, Any], root: Path, report: dict[str, Any]) -> None:
    total, checked = data["total"], []
    for step in range(16):
        mask = step ^ (step >> 1)
        tokens = [token for index, (_, token) in enumerate(FLAGS) if mask & (1 << index)]
        wire = web.flags(tokens)
        expected = total * len(tokens) // 4 if tokens else total
        web.results(expected)
        query = web.query()
        assert query["flagFilter"] == wire and not query.get("search") and query.get("condition") is None, query
        if step == 0:
            assert web.script("""
              const buttons = [...document.querySelectorAll('.data-row .flag-buttons button')];
              return buttons.some(button => button.classList.contains('selected'))
                && buttons.some(button => !button.classList.contains('selected'))
                && buttons.every(button => button.getAttribute('aria-pressed') === String(button.classList.contains('selected')));
            """), "Flag controls must expose the displayed selection to assistive technology"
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
        web.write('[aria-label="Bulk tag"]', f"filter-check-{mask}")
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
    web.write('[aria-label="Bulk tag"]', "native-ui")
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
    web.flags()
    web.results(total)
    web.drawer("Bulk annotation")
    web.named("Set bulk flag Safe", ".bulk-form")
    web.write('textarea[aria-label="Bulk note"]', "delayed bulk audit")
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
