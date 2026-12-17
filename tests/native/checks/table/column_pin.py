"""Real header-menu column visibility and cumulative frozen-prefix checks."""
from __future__ import annotations

import os
from pathlib import Path
import time
import uuid

from checks.workspace.feedback import _horizontal_to, _settle
from fixture_cleanup import delete_fixture_project, wait_for_tab_closed
from row_navigation import open_project, wait_for


_GEOMETRY = """
const viewport=document.querySelector('.virtual-viewport'),v=viewport.getBoundingClientRect();
const canvas=document.createElement('canvas');canvas.width=canvas.height=1;const c=canvas.getContext('2d');
const alpha=value=>{c.clearRect(0,0,1,1);c.fillStyle=value;c.fillRect(0,0,1,1);return c.getImageData(0,0,1,1).data[3];};
const sample=e=>{const r=e.getBoundingClientRect(),s=getComputedStyle(e);
 const x=Math.min(v.right-2,r.right-2),y=Math.round(r.top+r.height/2),visible=x>=Math.max(v.left,r.left)+1;
 return {id:e.dataset.columnId,left:r.left,width:r.width,right:r.right,position:s.position,cssLeft:parseFloat(s.left),
   pinned:e.classList.contains('stickyData'),edge:e.classList.contains('lastFrozenData'),alpha:alpha(s.backgroundColor),background:s.backgroundColor,transition:s.transition,
   visible,topmost:!visible||e.contains(document.elementFromPoint(x,y))};};
return {scroll:viewport.scrollLeft,overflow:viewport.scrollWidth>viewport.clientWidth,viewport:{left:v.left,right:v.right},
 staticWidth:[...document.querySelectorAll('.data-header>.sticky:not([data-column-id])')].reduce((n,e)=>n+e.getBoundingClientRect().width,0),
 headers:[...document.querySelectorAll('.data-header>[data-column-id]')].map(sample),
 cells:[...document.querySelector('.data-row:not(.loading)').querySelectorAll(':scope>[data-column-id]')].map(sample),
 annotationHeaders:[...document.querySelectorAll('.data-header>.sticky:not([data-column-id])')].map(sample),
 annotationCells:[...document.querySelector('.data-row:not(.loading)').querySelectorAll(':scope>.sticky:not([data-column-id])')].map(sample)};
"""


def _geometry(web):
    _settle(web)
    return web.script(_GEOMETRY)


def _menu_items(web) -> list[str]:
    items = wait_for(lambda: web.script("return [...document.querySelectorAll('.column-context-menu [role=menuitem]')].map(e=>e.textContent.trim());"),
                     bool, "column menu items mount")
    assert items[:4] == ["Search this column", "Add rule for this column…", "Group by this column", "Hide this column"], items
    assert items[4] in ["Freeze columns through this column", "Unfreeze data columns"], items
    assert items[5] == "Parse date/time…", items
    kind = web.script("return document.querySelector('.column-context-menu').dataset.columnKind;")
    assert len(items) == (8 if kind == "datetime" else 6), (kind, items)
    if kind == "datetime":
        assert items[6] == "UTC offset…", items
        assert items[7] in ["Show ISO datetime", "Show original values"], items
    assert not web.script("return !!document.querySelector('.column-context-menu button:disabled');"), items
    return items


def _action(web, label: str, name: str) -> None:
    _horizontal_to(web, 0)
    web.named(f"Actions for column {label}")
    _menu_items(web)
    web.named(name, ".column-context-menu")
    wait_for(lambda: web.script("return !document.querySelector('.column-context-menu');"), bool, "column action closes menu")


def _saved(web, project_id: str, predicate, description: str):
    return wait_for(lambda: web.command("load_view_state", {"projectId": project_id}, request=True)["state"],
                    lambda state: state is not None and predicate(state), description)


def _prefix(web, expected: list[str], description: str):
    value = wait_for(lambda: _geometry(web),
        lambda state: [cell["id"] for cell in state["headers"] if cell["pinned"]] == expected,
        description)
    for key in ("headers", "cells"):
        pinned = [cell for cell in value[key] if cell["pinned"]]
        assert [cell["id"] for cell in pinned] == expected, value
        left = value["viewport"]["left"] + value["staticWidth"]
        for cell in pinned:
            assert cell["alpha"] == 255 and cell["topmost"], cell
            assert abs(cell["left"] - left) <= 1, (description, left, cell)
            if key == "headers" or value["overflow"]:
                assert cell["position"] == "sticky", cell
                assert abs(cell["cssLeft"] - (left - value["viewport"]["left"])) <= 1, cell
            else:
                assert cell["position"] == "relative", cell
            left += cell["width"]
        assert [cell["id"] for cell in pinned if cell["edge"]] == expected[-1:], value
    return value


def _unchanged_query(web, start: int, before: dict) -> None:
    time.sleep(.35)  # Beyond the real query debounce: visibility/pins cannot reload data.
    assert web.query() == before, (before, web.query())
    reads = [entry for entry in web.trace(after=start) if entry["name"] in {"query_project_rows", "locate_project_row"}]
    assert not reads, reads


def _key(web, key: str, count: int = 1) -> None:
    if count < 1:
        return
    if os.name != "nt" and key == "\ue00c":
        # WebKit can drop Escape keydown from WebDriver actions.
        from ctypes import CDLL, c_int, c_ubyte, c_uint, c_ulong, c_void_p
        from runtime import _x11_open

        xtest = CDLL("libXtst.so.6")
        x11, display = _x11_open()
        try:
            x11.XKeysymToKeycode.argtypes, x11.XKeysymToKeycode.restype = [c_void_p, c_ulong], c_ubyte
            xtest.XTestFakeKeyEvent.argtypes, xtest.XTestFakeKeyEvent.restype = [c_void_p, c_uint, c_int, c_ulong], c_int
            keycode = x11.XKeysymToKeycode(display, 0xFF1B)
            assert keycode, "The native keyboard must support Escape"
            for _ in range(count):
                assert xtest.XTestFakeKeyEvent(display, keycode, 1, 0)
                assert xtest.XTestFakeKeyEvent(display, keycode, 0, 0)
            x11.XSync(display, 0)
        finally:
            x11.XCloseDisplay(display)
        return
    web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "column-pin-keyboard", "actions": [
        action for _ in range(count) for action in ({"type": "keyDown", "value": key}, {"type": "keyUp", "value": key})]}]})


def _focus_column(web, index: int, column_id: str):
    web.script("document.querySelector('.data-header [data-column-id] .column-sort').focus();")
    _key(web, "\ue004", index)
    _settle(web)
    state = _geometry(web)
    active = web.script("return document.activeElement.closest('[data-column-id]')?.dataset.columnId;")
    assert active == column_id, {"logical_index": index, "expected": column_id, "active": active, "geometry": state}
    target = next(item for item in state["headers"] if item["id"] == column_id)
    assert target["left"] >= state["viewport"]["left"] + state["staticWidth"] - 1, state
    assert target["right"] <= state["viewport"]["right"] + 1 and target["topmost"], state
    return state


def _oversized_prefix(web, data, evidence: Path, checks: dict) -> None:
    saved = _saved(web, data["id"], lambda state: state.get("frozenThrough") == "" and not state.get("hiddenColumns"), "ordinary unfrozen view ready for wide-column fixture")
    wide = [data["columns"][name] for name in ("source_id", "score", "cohort", "timestamp")]
    saved = {**saved, "columnWidths": {**saved.get("columnWidths", {}), **dict.fromkeys(wide, 450)}}
    web.named(f"Close {data['filename']}")
    wait_for_tab_closed(web, data["id"])
    wait_for(lambda: [entry for entry in web.trace() if entry["name"] == "save_view_state" and entry["request"].get("projectId") == data["id"]
        and "result" not in entry and "error" not in entry], lambda pending: not pending, "wide fixture waits for old saved writes")
    web.command("save_view_state", {"projectId": data["id"], "state": saved})
    open_project(web, data["name"]); web.results(data["total"])
    _focus_column(web, 3, wide[-1])
    _key(web, "\ue015")  # The focused header's actual keyboard context-menu action.
    before, checkpoint = web.query(), web.checkpoint()
    web.named("Freeze columns through this column", ".column-context-menu")
    _horizontal_to(web, 1600)
    panned = _geometry(web)
    assert [item["id"] for item in panned["headers"] if item["pinned"]] == wide, panned
    assert all(abs(item["width"] - 450) <= 1 for item in panned["headers"][:4]), panned
    assert sum(item["width"] for item in panned["headers"][:4]) + panned["staticWidth"] > panned["viewport"]["right"] - panned["viewport"]["left"], panned
    for key in ("headers", "cells"):
        end = next(item for item in panned[key] if item["id"] == wide[-1])
        assert end["left"] >= panned["viewport"]["left"] + panned["staticWidth"] - 1 and end["right"] <= panned["viewport"]["right"] + 1, end
        assert end["alpha"] == 255 and end["topmost"], end
    for key in ("annotationHeaders", "annotationCells"):
        left = panned["viewport"]["left"]
        for item in panned[key]:
            assert item["position"] == "sticky" and item["alpha"] == 255 and item["topmost"], item
            assert abs(item["left"] - left) <= 1, item
            left += item["width"]
    keyboard = [_focus_column(web, index, column_id) for index, column_id in enumerate(wide)]
    # The panned DOM contains only the horizontal window. Tab follows the
    # configured source order, including columns currently outside that window.
    following = next(column for column in data["columns"].values() if column not in wide)
    keyboard.append(_focus_column(web, 4, following))
    _unchanged_query(web, checkpoint, before)
    checks["oversized_prefix"] = {"requested_frozen_columns": wide, "trusted_wheel": panned,
        "first_configured_scrolling_column": following,
        "first_mounted_scrolling_column": next(item["id"] for item in panned["headers"] if not item["pinned"]),
        "keyboard_reveals_each_frozen_and_next_scrolling_column": keyboard}
    web.screenshot(evidence / "columns-oversized-frozen-prefix.png")


def _focused_resize(web) -> dict:
    return web.script("""
      const handle=document.activeElement,view=document.querySelector('.virtual-viewport');
      const v=view.getBoundingClientRect(),r=handle.getBoundingClientRect();
      const heading=handle.parentElement?.getBoundingClientRect();
      const fixed=[...document.querySelectorAll('.data-header>.sticky:not([data-column-id])')]
        .reduce((width,e)=>width+e.getBoundingClientRect().width,0);
      const topmost=handle.contains(document.elementFromPoint((r.left+r.right)/2,(r.top+r.bottom)/2));
      return {name:handle.getAttribute('aria-label'),width:Number(handle.getAttribute('aria-valuenow')),
        visible:r.left>=v.left+fixed-1&&r.right<=v.left+view.clientWidth+1&&topmost&&Math.abs(r.right-heading?.right)<=1,
        aligned:new Set([view,document.querySelector('.table-header-scroll'),document.querySelector('.table-horizontal-scroll')]
          .map(e=>e.scrollLeft)).size===1};
    """)


def _wide_column_resize(web) -> dict:
    original = web.request("GET", web.route("window/rect"))
    try:
        _horizontal_to(web, 0)
        web.script("document.querySelector('.column-sort[aria-label=score]').focus({preventScroll:true});")
        _key(web, "\ue032")
        wait_for(lambda: _focused_resize(web), lambda item: item["name"] == "Resize column score", "F2 enters score column resizing")
        _key(web, "\ue010")
        wait_for(lambda: _focused_resize(web), lambda item: item["name"] == "Resize column score" and item["width"] == 932,
            "End makes the score column wider than a narrow viewport")
        _key(web, "\ue00c")
        web.request("POST", web.route("window/rect"), {"width": 640, "height": original["height"]})
        _settle(web)
        web.script("document.querySelector('.note-heading [role=slider]').focus({preventScroll:true});")
        _key(web, "\ue004", 2)
        assert web.script("return document.activeElement.getAttribute('aria-label');") == "score"
        _key(web, "\ue032")
        return wait_for(lambda: _focused_resize(web), lambda item: item["name"] == "Resize column score" and item["visible"] and item["aligned"],
            "F2 reveals the wide score column's resize handle")
    finally:
        _key(web, "\ue00c")
        web.request("POST", web.route("window/rect"), {"width": original["width"], "height": original["height"]})
        _settle(web)


def _narrow_note(web, project_id: str) -> dict:
    original = web.request("GET", web.route("window/rect"))
    measurements = {}

    def note():
        return web.script("""const e=document.querySelector('.note-heading');
          return {width:e.getBoundingClientRect().width,pinned:getComputedStyle(e).position==='sticky'};
        """)

    try:
        _horizontal_to(web, 0)
        web.script("document.querySelector('.note-heading [role=slider]').focus();")
        _key(web, "\ue010")  # End sets the largest user-selected Note width.
        _saved(web, project_id, lambda state: state.get("noteColumnWidth") == 600, "wide Note preference saved")
        for width, pinned in ((800, True), (320, False)):
            web.request("POST", web.route("window/rect"), {"width": width, "height": original["height"]})
            _settle(web)
            measurement = wait_for(note, lambda item: item["pinned"] == pinned and (not pinned or item["width"] < 600),
                                   "Note adjusts its pinning to leave evidence reachable")
            web.script("document.querySelector('.table-horizontal-scroll').focus();")
            _key(web, "\ue010")
            geometry = _geometry(web)
            assert geometry["scroll"] > 0, geometry
            assert any(item["visible"] and item["topmost"] for item in geometry["headers"]), geometry
            assert any(item["visible"] and item["topmost"] for item in geometry["cells"]), geometry
            assert len(geometry["annotationHeaders"]) == (4 if pinned else 3), geometry
            if not pinned:
                web.script("document.querySelector('.data-header [aria-label=\"Select visible rows\"]').focus({preventScroll:true});")
                assert web.script("return document.activeElement.getAttribute('aria-label');") == "Select visible rows"
                _key(web, "\ue004")
                for key, expected in ((None, 600), ("\ue012", 590), ("\ue014", 600)):
                    if key:
                        _key(web, key)
                    wait_for(lambda: _focused_resize(web), lambda item: item["name"] == "Resize column Note"
                        and item["width"] == expected and item["visible"] and item["aligned"],
                        f"The unpinned Note resize handle remains visible and aligned at width {expected}")
            measurements[width] = measurement
    finally:
        web.request("POST", web.route("window/rect"), {"width": original["width"], "height": original["height"]})
        _settle(web)
    wait_for(note, lambda item: item["pinned"] and item["width"] == 600, "widening restores the saved Note width")
    return measurements


def _narrow_row_note_focus(web) -> dict:
    original = web.request("GET", web.route("window/rect"))
    try:
        web.request("POST", web.route("window/rect"), {"width": 260, "height": original["height"]})
        _settle(web)
        web.script("document.querySelector('.virtual-viewport').scrollTop=0;")
        _horizontal_to(web, 1200)
        web.script("document.querySelector('.data-row[data-position=\"0\"] .flag-safe').focus({preventScroll:true});")
        _key(web, "\ue004")
        focused = wait_for(lambda: web.script("""
          const view=document.querySelector('.virtual-viewport'),root=view.getBoundingClientRect();
          const row=view.querySelector('.data-row[data-position="0"]'),note=row.querySelector('.memo-button');
          const bounds=note.getBoundingClientRect(),start=root.left+view.clientLeft;
          const fixed=[...row.querySelectorAll(':scope > .sticky:not([data-column-id])')]
            .reduce((width,e)=>width+e.getBoundingClientRect().width,0);
          const first=Math.max(start+fixed,bounds.left),last=Math.min(start+view.clientWidth,bounds.right);
          const x=Math.min(first+2,(first+last)/2);
          const hit=last>first&&note.contains(document.elementFromPoint(x,(bounds.top+bounds.bottom)/2));
          return {focused:document.activeElement===note,leading:bounds.left>=start+fixed-1,hit,
            unpinned:!note.parentElement.classList.contains('sticky'),
            aligned:new Set([view,document.querySelector('.table-header-scroll'),document.querySelector('.table-horizontal-scroll')]
              .map(e=>e.scrollLeft)).size===1};
        """), lambda item: all(item.values()), "Tab reveals the leading edge of a row Note beside the fixed controls")
        row_number = web.script("return Number(document.activeElement.closest('.data-row').dataset.rowIndex)+1;")
        _key(web, "\ue007")
        wait_for(lambda: web.script("return document.querySelector('.memo-dialog')?.closest('[role=dialog]').getAttribute('aria-label');"),
            lambda label: label == f"Edit note for row {row_number}", "Enter opens the focused row's Note editor")
        return {**focused, "enter_opens_note": True}
    finally:
        web.request("POST", web.route("window/rect"), {"width": original["width"], "height": original["height"]})
        _settle(web)
        if web.script("return !!document.querySelector('.memo-dialog');"):
            web.named("Cancel", ".memo-dialog")


def verify_column_pinning(web, data, root: Path, evidence: Path, report: dict) -> None:
    web.close_drawer()
    web.results(data["total"])
    _horizontal_to(web, 0)
    view = web.command("load_view_state", {"projectId": data["id"]}, request=True)
    original = {"version": 1} if view["status"] == "missing" else view["state"]
    assert original is not None, view
    columns = data["columns"]
    first, hidden, third, boundary = [columns[name] for name in ("source_id", "score", "cohort", "timestamp")]
    other = None
    checks = {}
    try:
        assert not original.get("hiddenColumns"), original
        assert original.get("frozenThrough") is None, "Existing views retain the original first-visible-column default"
        checks["default_prefix"] = _prefix(web, [first], "default view freezes first visible data column")
        _action(web, "source_id", "Unfreeze data columns")
        _prefix(web, [], "the default frozen first column offers unfreeze")
        _action(web, "source_id", "Freeze columns through this column")
        _prefix(web, [first], "the same menu toggles an unfrozen column back on")
        before, checkpoint = web.query(), web.checkpoint()
        _action(web, "score", "Hide this column")
        wait_for(lambda: {"headers": web.state()["headers"], "count": web.visible_column_count()},
            lambda state: "score" not in state["headers"] and state["count"] == 26,
            "header hide action removes only its column from the configured set")
        _unchanged_query(web, checkpoint, before)
        _saved(web, data["id"], lambda state: state.get("hiddenColumns") == [hidden], "hidden column persisted")

        checkpoint = web.checkpoint()
        _action(web, "cohort", "Freeze columns through this column")
        _prefix(web, [first, third], "arbitrary third source column freezes visible prefix")
        _horizontal_to(web, 700)
        checks["third_boundary_hidden_width_omitted"] = _prefix(web, [first, third], "hidden preceding column leaves no frozen gap")
        _unchanged_query(web, checkpoint, before)

        checkpoint = web.checkpoint()
        _action(web, "timestamp", "Freeze columns through this column")
        _saved(web, data["id"], lambda state: state.get("frozenThrough") == boundary, "fourth-column frozen boundary persisted")
        _horizontal_to(web, 700)
        checks["fourth_boundary"] = _prefix(web, [first, third, boundary], "timestamp and all visible predecessors remain fixed")
        moving = next(cell for cell in checks["fourth_boundary"]["headers"] if not cell["pinned"])
        assert moving["position"] != "sticky", moving
        _unchanged_query(web, checkpoint, before)
        web.screenshot(evidence / "columns-frozen-through-timestamp.png")

        _action(web, "cohort", "Unfreeze data columns")
        _prefix(web, [], "an earlier column inside the frozen prefix offers unfreeze")
        _action(web, "timestamp", "Freeze columns through this column")
        _prefix(web, [first, third, boundary], "the frozen prefix can be restored after toggling")

        checkpoint = web.checkpoint()
        _action(web, "timestamp", "Hide this column")
        checks["hidden_boundary"] = _prefix(web, [first, third], "hiding boundary retains its visible frozen predecessors")
        _saved(web, data["id"], lambda state: state.get("frozenThrough") == boundary and boundary in state.get("hiddenColumns", []),
            "hidden boundary is retained in saved settings")
        web.named("Choose visible columns")
        web.click(web.script("return document.getElementById('column-'+arguments[0]);", boundary))
        web.named("Close visible columns", "#visible-column-menu")
        _prefix(web, [first, third, boundary], "showing frozen boundary restores it without changing other pins")
        _unchanged_query(web, checkpoint, before)

        web.named("Workspace options"); web.named("Reload saved project")
        web.results(data["total"])
        checks["reload"] = _prefix(web, [first, third, boundary], "saved reload restores hidden column and frozen boundary")
        assert "score" not in web.state()["headers"]
        source = root / f"pin-switch-{uuid.uuid4().hex[:8]}.json"
        source.write_text('[{"other":"tab"}]', encoding="utf-8")
        other = web.command("create_project", {"path": str(source)})
        open_project(web, other["meta"]["name"])
        web.results(1)
        web.tab(data["id"])
        web.results(data["total"])
        checks["tab_restore"] = _prefix(web, [first, third, boundary], "tab session restores frozen prefix")
        assert "score" not in web.state()["headers"]

        checkpoint, before = web.checkpoint(), web.query()
        _action(web, "timestamp", "Unfreeze data columns")
        _horizontal_to(web, 700)
        checks["context_unfreeze"] = _prefix(web, [], "context menu unfreezes data while annotation columns remain fixed")
        assert checks["context_unfreeze"]["staticWidth"] > 0
        assert checks["context_unfreeze"]["headers"][0]["left"] < checks["context_unfreeze"]["viewport"]["left"] + checks["context_unfreeze"]["staticWidth"]
        _unchanged_query(web, checkpoint, before)

        _action(web, "timestamp", "Freeze columns through this column")
        web.named("Choose visible columns")
        web.named("Deselect all", "#visible-column-menu")
        wait_for(lambda: web.state()["headers"], lambda names: not names, "all data headers hidden")
        assert not web.script("return !!document.querySelector('#visible-column-menu [aria-label=\"Unfreeze data columns\"]');"), "The visibility picker only controls visibility"
        web.named("Select all", "#visible-column-menu")
        web.named("Close visible columns", "#visible-column-menu")
        _prefix(web, [first, hidden, third, boundary], "visibility changes preserve the frozen boundary")
        _action(web, "timestamp", "Unfreeze data columns")
        _saved(web, data["id"], lambda state: state.get("frozenThrough") == "", "column context menu persists the unfreeze choice")
        checks["visibility_and_unfreeze_separate"] = _prefix(web, [], "unfreezing stays available from the column context menu")
        assert web.visible_column_count() == 27
        checks["query_unchanged_by_visibility_and_freeze"] = True
        checks["wide_resize_handle_visible"] = _wide_column_resize(web)
        _oversized_prefix(web, data, evidence, checks)
        checks["narrow_note_keeps_data_reachable"] = _narrow_note(web, data["id"])
        checks["narrow_row_note_keeps_keyboard_focus_visible"] = _narrow_row_note_focus(web)
        report["column_pinning"] = checks
    finally:
        # Closing clears the tab snapshot; restore only synthetic fixture settings
        # through the real native APIs, then verify an ordinary reopen.
        web.close_drawer()
        if web.script("return !!document.querySelector('#visible-column-menu');"):
            web.named("Close visible columns", "#visible-column-menu")
        web.named(f"Close {data['filename']}")
        wait_for_tab_closed(web, data["id"])
        wait_for(lambda: [entry for entry in web.trace() if entry["name"] == "save_view_state"
            and entry["request"].get("projectId") == data["id"] and "result" not in entry and "error" not in entry],
            lambda pending: not pending, "closed case finishes its saved-view writes")
        web.command("save_view_state", {"projectId": data["id"], "state": original})
        if other:
            web.named(f"Close {source.name}")
            delete_fixture_project(web, other["meta"]["id"])
        open_project(web, data["name"])
        web.results(data["total"])
        _horizontal_to(web, 0)
