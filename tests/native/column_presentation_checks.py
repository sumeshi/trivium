"""Native column arrangement and datetime presentation preserve source evidence."""
from __future__ import annotations

import csv
import os
from pathlib import Path
import time
import uuid

from column_pin_checks import _key, _menu_items, _prefix, _saved
from feedback_checks import _horizontal_to, _settle
from fixture_cleanup import delete_fixture_project
from row_navigation import open_project, wait_for
from runtime import context_click


def _menu(web, column: str) -> list[str]:
    header = web.script("return document.querySelector('.data-header [data-column-id=\"'+arguments[0]+'\"] .column-sort');", column)
    assert header, column
    web.script("arguments[0].focus({preventScroll:true});", header)
    _settle(web)  # Focus can reveal an offscreen column; finish that scroll before opening its menu.
    _key(web, "\ue015")
    return _menu_items(web)


def _action(web, column: str, command: str) -> None:
    items = _menu(web, column)
    if command in ["Show ISO datetime", "Show original values"]:
        assert items[-1] == command, items
    web.named(command, ".column-context-menu")
    _settle(web)


def _order(web) -> list[str]:
    return web.script("return [...document.querySelectorAll('.data-header>[data-column-id]')].map(e=>e.dataset.columnId);")


def _width(web, column: str) -> dict:
    return web.script("""
      const id=arguments[0],header=document.querySelector('.data-header [data-column-id="'+id+'"]'),
        cell=document.querySelector('.data-row [data-column-id="'+id+'"]');
      return {header:header.getBoundingClientRect().width,cell:cell.getBoundingClientRect().width};
    """, column)


def _value(web, column: str, row: int = 0) -> str:
    return web.script("return document.querySelector('.data-row[data-row-index=\"'+arguments[1]+'\"] [data-column-id=\"'+arguments[0]+'\"] .cell-text').textContent.trim();", column, row)


def _unchanged(web, query: dict) -> None:
    time.sleep(.35)  # Beyond the real filter debounce, including accidental sort clicks.
    assert web.query() == query, (query, web.query())
    state = web.state()
    assert state["selectionTotal"] == 1 and state["selectedIds"] == [2], state


def _native_drag(web, start: dict, end: dict) -> None:
    # Match the context-click check: XTest delivers actual OS pointer input.
    from ctypes import CDLL, c_char_p, c_int, c_ulong, c_void_p
    x11, xtest = CDLL("libX11.so.6"), CDLL("libXtst.so.6")
    x11.XOpenDisplay.argtypes, x11.XOpenDisplay.restype = [c_char_p], c_void_p
    x11.XSync.argtypes, x11.XCloseDisplay.argtypes = [c_void_p, c_int], [c_void_p]
    xtest.XTestFakeMotionEvent.argtypes = [c_void_p, c_int, c_int, c_int, c_ulong]
    xtest.XTestFakeButtonEvent.argtypes = [c_void_p, c_int, c_int, c_ulong]
    display = x11.XOpenDisplay(None)
    assert display, "Native column dragging requires the owned Xvfb display"
    rect = web.request("GET", web.route("window/rect"))
    try:
        assert xtest.XTestFakeMotionEvent(display, -1, rect["x"] + start["x"], rect["y"] + start["y"], 0)
        assert xtest.XTestFakeButtonEvent(display, 1, 1, 0)
        x11.XSync(display, 0)
        time.sleep(.1)
        for step in range(1, 13):
            x = rect["x"] + round(start["x"] + (end["x"] - start["x"]) * step / 12)
            y = rect["y"] + round(start["y"] + (end["y"] - start["y"]) * step / 12)
            assert xtest.XTestFakeMotionEvent(display, -1, x, y, 0)
            x11.XSync(display, 0)
            time.sleep(.025)
        time.sleep(.15)  # Match the Windows pointer's final-target dwell before releasing.
    finally:
        xtest.XTestFakeButtonEvent(display, 1, 0, 0)
        x11.XSync(display, 0)
        x11.XCloseDisplay(display)


def _drag(web, source: str, target: str, after: bool = False) -> dict:
    _horizontal_to(web, 0)
    # Match the full heading's midpoint, while dropping on its sort button rather than the actions button.
    points = web.script("""
      const a=document.querySelector('.data-header [data-column-id="'+arguments[0]+'"] .column-sort'),
        b=document.querySelector('.data-header [data-column-id="'+arguments[1]+'"]'),
        sort=b.querySelector('.column-sort'),r=a.getBoundingClientRect(),t=b.getBoundingClientRect(),s=sort.getBoundingClientRect();
      const start={x:Math.round(r.left+r.width/2),y:Math.round(r.top+r.height/2)},
        end={x:arguments[2] ? Math.floor(s.right-2) : Math.round(t.left+t.width/4),y:Math.round(t.top+t.height/2)};
      return {start,end,midpoint:t.left+t.width/2,
        reachable:a.contains(document.elementFromPoint(start.x,start.y))&&sort.contains(document.elementFromPoint(end.x,end.y))};
    """, source, target, after)
    assert points["reachable"], points
    assert (points["end"]["x"] >= points["midpoint"]) == after, points
    web.script("""
      window.__columnDrag=[];window.__columnDragOver=null;
      window.__columnDragAudit=e=>{
        const h=document.elementFromPoint(e.clientX,e.clientY)?.closest('.column-heading'),r=h?.getBoundingClientRect(),
          overlay=document.querySelector('.file-drop-overlay');
        const item={type:e.type,trusted:e.isTrusted,columnId:h?.dataset.columnId??null,x:e.clientX,y:e.clientY,
          midpoint:r?r.left+r.width/2:null,fileOverlay:!!overlay&&overlay.getBoundingClientRect().width>0};
        if(e.type==='pointermove')window.__columnDragOver=item;
        window.__columnDrag.push(item);
      };
      for(const name of ['pointerdown','pointermove','pointerup','pointercancel','dragstart'])document.addEventListener(name,window.__columnDragAudit,true);
    """)
    start, end = points["start"], points["end"]
    try:
        if os.name != "nt":
            _native_drag(web, start, end)
            method = "XTest native drag"
        else:
            web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "presentation-drag",
                "parameters": {"pointerType": "mouse"}, "actions": [
                    {"type": "pointerMove", **start, "origin": "viewport", "duration": 0},
                    {"type": "pointerDown", "button": 0},
                    {"type": "pointerMove", "x": start["x"] - 12, "y": start["y"], "origin": "viewport", "duration": 150},
                    {"type": "pointerMove", **end, "origin": "viewport", "duration": 350},
                    {"type": "pause", "duration": 150}, {"type": "pointerUp", "button": 0},
                ]}]})
            method = "WebDriver pointer"
        _settle(web)
        events = web.script("return window.__columnDrag;")
        pressed = next((event for event in events if event["type"] == "pointerdown" and event["trusted"]), None)
        moved = pressed and any(event["type"] == "pointermove" and event["trusted"]
            and abs(event["x"] - pressed["x"]) + abs(event["y"] - pressed["y"]) >= 5 for event in events)
        released = any(event["type"] == "pointerup" and event["trusted"] for event in events)
        assert not any(event["type"] == "dragstart" for event in events), events
        assert not any(event["fileOverlay"] for event in events), "Internal column movement must not open the file-drop overlay"
        assert not web.script("const e=document.querySelector('.file-drop-overlay');return !!e&&e.getBoundingClientRect().width>0;"), events
        return {"events": events, "last_over": web.script("return window.__columnDragOver;"),
                "delivered": bool(pressed and moved and released), "input": method, "file_overlay_absent": True}
    finally:
        web.request("DELETE", web.route("actions"))
        web.script("for(const name of ['pointerdown','pointermove','pointerup','pointercancel','dragstart'])document.removeEventListener(name,window.__columnDragAudit,true);delete window.__columnDragAudit;delete window.__columnDrag;delete window.__columnDragOver;")


def _reorder(web, source: str, target: str, expected: list[str], after: bool = False) -> dict:
    drag = _drag(web, source, target, after)
    assert drag["delivered"], f"Native column reordering requires an actual trusted pointer gesture: {drag}"
    wait_for(lambda: _order(web), lambda order: order == expected, "the trusted drag changes the display order")
    return drag


def _focus_resize(web, column: str) -> None:
    web.script("document.querySelector('.data-header [data-column-id=\"'+arguments[0]+'\"] .column-sort').focus({preventScroll:true});", column)
    _key(web, "\ue032")  # F2 enters the same resize handle used by pointer dragging.
    wait_for(lambda: web.script("return document.activeElement.classList.contains('column-resize-handle')&&document.activeElement.closest('[data-column-id]')?.dataset.columnId;"),
             lambda value: value == column, "F2 focuses the column's resize handle")


def _fit_visible(web, column: str) -> dict:
    _focus_resize(web, column)
    _key(web, "\ue011")  # Home, followed by twenty 10px steps, starts at 280px.
    _key(web, "\ue014", 20)
    _horizontal_to(web, 0)
    web.script("const v=document.querySelector('.virtual-viewport'),h=document.querySelector('.data-row').getBoundingClientRect().height;v.scrollTop=Math.max(0,79*h-v.clientHeight);")
    overscan = wait_for(lambda: web.script("""
      const row=document.querySelector('.data-row[data-row-index="82"]'),v=document.querySelector('.virtual-viewport').getBoundingClientRect();
      if(!row)return null;const r=row.getBoundingClientRect();
      return {below:r.top-v.bottom,height:r.height,text:row.querySelector('[data-column-id="'+arguments[0]+'"] .cell-text')?.textContent};
    """, column), lambda value: value is not None and value["below"] >= value["height"] * 2
        and "offscreen-long" in value["text"], "the long cached value is mounted in overscan, below the visible viewport")
    _settle(web)
    before, checkpoint = web.query(), web.checkpoint()
    handle = web.node(f'.data-header [data-column-id="{column}"] .column-resize-handle')
    point = web.script("""
      const e=arguments[0],r=e.getBoundingClientRect(),x=Math.round(r.left+r.width/2),y=Math.round(r.top+r.height/2);
      window.__columnFit=[];window.__columnFitListener=event=>window.__columnFit.push({trusted:event.isTrusted,type:event.type});
      e.addEventListener('dblclick',window.__columnFitListener);
      return {x,y,hit:e.contains(document.elementFromPoint(x,y))};
    """, handle)
    assert point.pop("hit"), point
    try:
        web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "column-autofit",
            "parameters": {"pointerType": "mouse"}, "actions": [
                {"type": "pointerMove", **point, "origin": "viewport", "duration": 0},
                {"type": "pointerDown", "button": 0}, {"type": "pointerUp", "button": 0},
                {"type": "pause", "duration": 80},
                {"type": "pointerDown", "button": 0}, {"type": "pointerUp", "button": 0}]}]})
        widths = wait_for(lambda: _width(web, column), lambda value: 80 <= value["header"] < 240
                         and abs(value["header"] - value["cell"]) <= 1,
                         "double-click fits the short visible cells, excluding the long cached offscreen value")
        assert web.script("return window.__columnFit;") == [{"trusted": True, "type": "dblclick"}]
        visible = web.script("""
          const v=document.querySelector('.virtual-viewport').getBoundingClientRect();
          return [...document.querySelectorAll('.data-row:not(.loading)')].filter(e=>{
            const r=e.getBoundingClientRect();return r.bottom>v.top&&r.top<v.bottom;
          }).map(e=>({id:Number(e.dataset.rowIndex),fits:(()=>{
            const text=e.querySelector('[data-column-id="'+arguments[0]+'"] .cell-text');
            return text.scrollWidth<=text.clientWidth+1;
          })()}));
        """, column)
        assert visible and all(row["id"] < 82 and row["fits"] for row in visible), visible
        _settle(web)
        assert web.query() == before, "Auto-fit changes presentation only"
        assert not [entry for entry in web.trace(after=checkpoint)
                    if entry["name"] in {"query_project_rows", "get_cell", "locate_project_row"}], "Auto-fit must not scan or fetch source data"
        return {"trusted_double_click": True, "width": widths, "visible_rows": [row["id"] for row in visible],
                "offscreen_long_value_ignored": True, "mounted_overscan_value": overscan, "no_source_reads": True}
    finally:
        web.request("DELETE", web.route("actions"))
        web.script("arguments[0].removeEventListener('dblclick',window.__columnFitListener);delete window.__columnFit;delete window.__columnFitListener;", handle)


def _click_points(web, points: list[dict]) -> None:
    web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "column-visibility",
        "parameters": {"pointerType": "mouse"}, "actions": [action for point in points for action in (
            {"type": "pointerMove", **point, "origin": "viewport", "duration": 0},
            {"type": "pointerDown", "button": 0}, {"type": "pointerUp", "button": 0})]}]})


def _blocked_restore_actions(web, project_id: str, first: str) -> dict:
    checkpoint = web.checkpoint()
    points = web.script("""
      const point=e=>{const r=e.getBoundingClientRect();return {x:Math.round(r.left+r.width/2),y:Math.round(r.top+r.height/2)};};
      window.__columnRestoreEvents=[];
      window.__columnRestoreAudit=e=>window.__columnRestoreEvents.push({type:e.type,trusted:e.isTrusted,x:e.clientX,y:e.clientY});
      for(const name of ['contextmenu','pointerup','click'])document.addEventListener(name,window.__columnRestoreAudit,true);
      return {header:point(document.querySelector('.data-header [data-column-id="'+arguments[0]+'"] .column-sort')),
        picker:point(document.querySelector('[aria-label="Choose visible columns"]'))};
    """, first)
    try:
        method = context_click(web, points["header"])
        _settle(web)
        assert not web.script("return !!document.querySelector('.column-context-menu');"), \
            "A header must not open editable column actions while its saved view is restoring"
        _key(web, "\ue00c")  # Dismiss any platform context menu before the next real input.
        _click_points(web, [points["picker"]])
        _settle(web)
        assert not web.script("return !!document.querySelector('#visible-column-menu');"), \
            "The visibility picker must wait for saved-view restoration"
        events = web.script("return window.__columnRestoreEvents;")
        for point in points.values():
            assert any(event["trusted"] and event["x"] == point["x"] and event["y"] == point["y"]
                       for event in events), (point, events)
        assert not [entry for entry in web.trace(after=checkpoint)
                    if entry["name"] in {"set_hidden_columns", "save_view_state"}
                    and entry["request"].get("projectId") == project_id], "Early input must not persist an unrestored view"
        assert web.script("return document.querySelector('.project-view').inert&&document.querySelector('.project-view').getAttribute('aria-busy')==='true';")
        return {"input": method, "trusted_inputs": events, "menus_and_writes_blocked": True}
    finally:
        web.script("for(const name of ['contextmenu','pointerup','click'])document.removeEventListener(name,window.__columnRestoreAudit,true);delete window.__columnRestoreAudit;delete window.__columnRestoreEvents;")


def _wait_for_visibility_tab_closed(web, project_id: str) -> None:
    wait_for(lambda: web.script("""
      const shell = document.querySelector('.app-shell');
      return !!shell && !shell.inert && !document.getElementById('project-tab-'+arguments[0]);
    """, project_id), bool, "the tab is closed and the workspace is interactive")


def _hide_and_request_close(web, project_id: str, second: str) -> dict:
    points = web.script("""
      const checkbox=document.getElementById('column-'+arguments[1]),
        close=document.getElementById('project-tab-'+arguments[0]).parentElement.querySelector('.tab-close');
      if(!checkbox.checked)throw Error('The second source column must start visible');
      window.__columnCloseEvents=[];
      window.__columnCloseAudit=e=>{
        const kind=e.type==='change'&&e.target===checkbox?'hide':e.type==='click'&&close.contains(e.target)?'close':null;
        if(kind)window.__columnCloseEvents.push({kind,trusted:e.isTrusted,sequence:window.__workspaceIpcSequence});
      };
      for(const name of ['change','click'])document.addEventListener(name,window.__columnCloseAudit,true);
      return [checkbox,close].map(e=>{const r=e.getBoundingClientRect(),x=Math.round(r.left+r.width/2),y=Math.round(r.top+r.height/2);
        if(!e.contains(document.elementFromPoint(x,y)))throw Error('The visibility/close input must reach its real control');
        return {x,y};});
    """, project_id, second)
    try:
        # One native action stream has no polling, pause or driver round trip
        # between the final checkbox change and tab close.
        _click_points(web, points)
        events = web.script("return window.__columnCloseEvents;")
        assert [event["kind"] for event in events] == ["hide", "close"] and all(event["trusted"] for event in events), events
        assert not [entry for entry in web.trace(after=events[0]["sequence"])
                    if entry["sequence"] <= events[1]["sequence"] and entry["name"] == "save_view_state"
                    and entry["request"].get("projectId") == project_id], "Close must arrive before the final edit's view debounce fires"
        return {"trusted_events": events, "same_zero_pause_action_stream": True, "close_requested_before_view_debounce": True}
    finally:
        web.script("for(const name of ['change','click'])document.removeEventListener(name,window.__columnCloseAudit,true);delete window.__columnCloseAudit;delete window.__columnCloseEvents;")


def _hidden_columns_reopen(web, data: dict, root: Path, evidence: Path) -> dict:
    source = root / f"column-visibility-{uuid.uuid4().hex[:8]}.csv"
    source.write_text("first,second,next,last\na,b,c,d\ne,f,g,h\n", encoding="utf-8")
    original = source.read_bytes()
    case = web.command("create_project", {"path": str(source)})
    project_id = case["meta"]["id"]
    try:
        open_project(web, case["meta"]["name"])
        web.applied(projectId=project_id)
        web.results(2)
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        first, second, following, last = detail["columns"]
        _saved(web, project_id, lambda state: not state["hiddenColumns"] and state.get("frozenThrough") is None,
               "the existing visibility fixture starts with the default frozen first column")
        web.named(f"Close {source.name}")
        _wait_for_visibility_tab_closed(web, project_id)
        web.script("window.__workspaceHold={name:'load_view_state',projectId:arguments[0],ready:false};", project_id)
        open_project(web, case["meta"]["name"])
        wait_for(lambda: web.script("return !!window.__workspaceHold?.ready;"), bool, "the existing project's real saved view is held during restoration")
        blocked = _blocked_restore_actions(web, project_id, first)
        assert _order(web) == [first, second, following, last], "Early input cannot change the unrestored column set"
        web.script("window.__workspaceHold.release();delete window.__workspaceHold;")
        web.applied(projectId=project_id)
        web.results(2)
        wait_for(lambda: web.script("return !document.querySelector('.project-view').inert;"), bool, "saved-view restoration enables the workspace")

        checks = {}
        expected = {first, second}
        for held_name in ("set_hidden_columns", "save_view_state"):
            if held_name == "set_hidden_columns":
                web.script("window.__workspaceHold={name:arguments[0],projectId:arguments[1],ready:false};", held_name, project_id)
            _action(web, first, "Hide this column")
            web.named("Choose visible columns")
            if held_name == "save_view_state":
                _saved(web, project_id, lambda state: set(state["hiddenColumns"]) == {first}, "the first hide finishes saving before holding the close-time view")
                web.script("window.__workspaceHold={name:arguments[0],projectId:arguments[1],ready:false};", held_name, project_id)
            else:
                wait_for(lambda: web.script("return !!window.__workspaceHold?.ready;"), bool, "the first header hide's real metadata response is held")
            closed = _hide_and_request_close(web, project_id, second)
            wait_for(lambda: web.script("return !!window.__workspaceHold?.ready;"), bool, "the visibility fixture has a real save response pending")
            held = web.script("return window.__workspaceHold.request;")
            assert set(held["hidden_columns"] if held_name == "set_hidden_columns" else held["state"]["hiddenColumns"]) == ({first} if held_name == "set_hidden_columns" else expected), held
            if held_name == "save_view_state":
                assert web.script("""
                  return document.querySelector('.app-shell').inert
                    && !!document.getElementById('project-tab-'+arguments[0]);
                """, project_id), "The tab stays open until its final view save completes"
            else:
                _wait_for_visibility_tab_closed(web, project_id)
            web.script("window.__workspaceHold.release();delete window.__workspaceHold;")
            _wait_for_visibility_tab_closed(web, project_id)

            open_project(web, case["meta"]["name"])
            web.applied(projectId=project_id)
            web.results(2)
            mounted = web.script("""
              return {headers:[...document.querySelectorAll('.data-header>[data-column-id]')].map(e=>e.dataset.columnId),
                rows:[...document.querySelectorAll('.data-row')].map(row=>[...row.querySelectorAll('[data-column-id]')].map(e=>e.dataset.columnId))};
            """)
            assert mounted["headers"] == [following, last] and mounted["rows"] \
                and all(row == [following, last] for row in mounted["rows"]), mounted
            metadata = web.command("load_project", {"projectId": project_id}, request=True)["hidden_columns"]
            saved = _saved(web, project_id, lambda state: set(state["hiddenColumns"]) == expected, "reopening Recent retains the same hidden-column set in the saved view")
            assert set(metadata) == set(saved["hiddenColumns"]) == expected, (metadata, saved)
            assert saved.get("frozenThrough") is None, saved
            _prefix(web, [following], "the next visible data column retains the default sticky behavior")
            checks[held_name] = {**closed, "hidden_columns": sorted(expected), "mounted_columns": mounted,
                "metadata_matches_saved_view": True, "next_visible_column_sticky": following}
            if held_name == "set_hidden_columns":
                web.named("Choose visible columns")
                web.named("Select all", "#visible-column-menu")
                web.named("Done", "#visible-column-menu")
                _saved(web, project_id, lambda state: not state["hiddenColumns"], "the second pending-save scenario starts with visible columns")
        assert source.read_bytes() == original
        web.screenshot(evidence / "columns-hidden-existing-project-reopened.png")
        return {"restore_guard": blocked, "pending_save_reopen": checks, "source_unchanged": True}
    finally:
        web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;")
        web.request("DELETE", web.route("actions"))
        web.close_drawer()
        if web.script("return !!document.querySelector('.workspace-drawer');"):
            web.named("Close workspace menu", ".workspace-drawer")
        web.tab(data["id"])
        web.results(data["total"])
        if web.script("return !!document.getElementById('project-tab-'+arguments[0]);", project_id):
            web.named(f"Close {source.name}")
        delete_fixture_project(web, project_id)


def verify_column_presentation(web, data, root: Path, evidence: Path, report: dict) -> None:
    hidden_reopen = _hidden_columns_reopen(web, data, root, evidence)
    source = root / f"column-presentation-{uuid.uuid4().hex[:8]}.csv"
    timestamps = ["2024/04/01 09:02:03.123456789+09:00", "2024-04-01 00:02:04.000000001Z", "2024-04-01T00:03:00Z"]
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["record", "created", "message", "not_time"])
        writer.writerows(zip(["r1", "r2", "r3"], timestamps, ["alpha", "beta", "gamma"], [timestamps[0], "42", "wrong"]))
        writer.writerows((f"r{index + 1}", timestamps[-1], "ordinary" if index < 82 else "offscreen-long-" * 100, "wrong")
                         for index in range(3, 83))
    original = source.read_bytes()
    case = web.command("create_project", {"path": str(source)})
    project_id = case["meta"]["id"]
    try:
        open_project(web, case["meta"]["name"])
        web.results(83)
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        columns = {column["label"]: column["id"] for column in detail["columns_meta"]}
        assert not web.script("return !!document.querySelector('.data-header .column-type');"), "Column types belong in the context menu, not table headings"
        types = []
        for name, column in columns.items():
            _menu(web, column)
            item = web.script("""
              const heading=document.querySelector('.column-context-menu .column-menu-label'),
                name=heading.querySelector('.column-menu-name'),kind=heading.querySelector('.column-menu-type'),
                n=name.getBoundingClientRect(),k=kind.getBoundingClientRect();
              return {id:arguments[0],name:name.textContent.trim(),kind:kind.dataset.columnKind,label:kind.textContent.trim(),
                rightOfName:k.left>=n.right-1,sameLine:k.bottom>n.top&&n.bottom>k.top};
            """, column)
            assert item["name"] == name and item["kind"] == detail["column_kinds"][column], item
            expected_type = {"string": "Text", "int": "Int", "float": "Float", "datetime": "Datetime", "null": "Null"}[item["kind"]]
            assert item["label"] == f"[{expected_type}]", item
            assert item["rightOfName"] and item["sameLine"], item
            types.append(item)
            _key(web, "\ue00c")
        auto_fit = _fit_visible(web, columns["message"])
        # This scenario tests layout against an applied query. One input event
        # avoids debounce requests for unfinished operators on slower runners.
        web.script("""
          const search = document.querySelector('input[aria-label="Search rows"]');
          search.value = arguments[0];
          search.dispatchEvent(new Event("input", { bubbles: true }));
        """, "alpha | beta")
        query = web.applied(projectId=project_id, search="alpha | beta")
        web.results(2)
        query = web.query()
        web.click(web.element('input[aria-label="Select row 2"]'))

        moved = [columns[name] for name in ["record", "message", "created", "not_time"]]
        drag = _reorder(web, columns["message"], columns["created"], moved)
        _unchanged(web, query)
        desired = [columns[name] for name in ["created", "record", "message", "not_time"]]
        _reorder(web, columns["created"], columns["record"], desired)
        _reorder(web, columns["created"], columns["message"], moved, after=True)
        _reorder(web, columns["created"], columns["record"], desired)

        initial_width = _width(web, columns["created"])["header"]
        handle = web.script("const e=document.querySelector('[aria-label=\"Resize column created\"]'),r=e.getBoundingClientRect();return {x:Math.round(r.left+r.width/2),y:Math.round(r.top+r.height/2),hit:e.contains(document.elementFromPoint(r.left+r.width/2,r.top+r.height/2))};")
        assert handle.pop("hit"), handle
        web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "presentation-resize",
            "parameters": {"pointerType": "mouse"}, "actions": [
                {"type": "pointerMove", **handle, "origin": "viewport", "duration": 0}, {"type": "pointerDown", "button": 0},
                {"type": "pointerMove", "x": handle["x"] + 64, "y": handle["y"], "origin": "viewport", "duration": 200},
                {"type": "pointerUp", "button": 0}]}]})
        wait_for(lambda: _width(web, columns["created"]), lambda value: abs(value["header"] - initial_width - 64) <= 1, "drag resizes the source column")
        _focus_resize(web, columns["created"])
        _key(web, "\ue014")
        final_width = initial_width + 74
        widths = wait_for(lambda: _width(web, columns["created"]),
            lambda value: all(abs(width - final_width) <= 1 for width in value.values()), "header and body share keyboard-adjusted column width")
        _key(web, "\ue00c")
        wait_for(lambda: web.script("return document.activeElement.classList.contains('column-sort')&&document.activeElement.closest('[data-column-id]')?.dataset.columnId;"),
                 lambda value: value == columns["created"], "Escape returns from resizing to the same header")
        _focus_resize(web, columns["created"])
        _key(web, "\ue004")
        wait_for(lambda: web.script("return document.activeElement.closest('[data-column-id]')?.dataset.columnId;"),
                 lambda value: value == columns["record"], "Tab leaves resizing for the next logical header")
        _focus_resize(web, columns["record"])
        web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "presentation-resize-back", "actions": [
            {"type": "keyDown", "value": "\ue008"}, {"type": "keyDown", "value": "\ue004"},
            {"type": "keyUp", "value": "\ue004"}, {"type": "keyUp", "value": "\ue008"}]}]})
        wait_for(lambda: web.script("return document.activeElement.closest('[data-column-id]')?.dataset.columnId;"),
                 lambda value: value == columns["created"], "Shift+Tab leaves resizing for the previous logical header")
        assert _order(web) == desired, _order(web)
        _action(web, columns["record"], "Freeze columns through this column")
        frozen = _prefix(web, desired[:2], "frozen prefix follows the display order")
        _unchanged(web, query)

        _action(web, columns["created"], "Show ISO datetime")
        wait_for(lambda: _value(web, columns["created"]), lambda value: value == "2024-04-01T00:02:03.123456789Z", "ISO display preserves nine fractional digits and normalizes the offset")
        assert _value(web, columns["created"], 1) == "2024-04-01T00:02:04.000000001Z"
        raw = web.command("get_cell", {"projectId": project_id, "rowIndex": 0, "columnId": columns["created"]})
        assert raw["text"] == timestamps[0], raw
        exported = root / "column-presentation-source.csv"
        result = web.command("export_project", {**query, "destination": str(exported), "scope": "filtered", "columns": desired, "includeAnnotations": False})
        with exported.open(encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        assert result["rows"] == 2 and [row["created"] for row in rows] == timestamps[:2], rows
        assert list(rows[0]) == ["created", "record", "message", "not_time"], rows[0]
        _action(web, columns["created"], "Show original values")
        wait_for(lambda: _value(web, columns["created"]), lambda value: value == timestamps[0], "original display can be restored")
        _action(web, columns["created"], "Show ISO datetime")
        items = _menu(web, columns["not_time"])
        assert not any(item in ["Show ISO datetime", "Show original values"] for item in items), items
        _key(web, "\ue00c")
        saved = _saved(web, project_id, lambda state: state.get("columnOrder") == desired
            and abs(state.get("columnWidths", {}).get(columns["created"], 0) - final_width) <= 1
            and state.get("columnFormats", {}).get(columns["created"]) == "iso", "column presentation saved")
        assert columns["not_time"] not in saved.get("columnFormats", {}), saved
        _unchanged(web, query)

        web.tab(data["id"])
        web.results(data["total"])
        web.tab(project_id)
        web.results(2)
        _unchanged(web, query)
        web.named(f"Close {source.name}")
        wait_for(lambda: [entry for entry in web.trace() if entry["name"] == "save_view_state"
            and entry["request"].get("projectId") == project_id and "result" not in entry and "error" not in entry],
            lambda pending: not pending, "the closed view finishes saving before the stale format fixture")
        web.command("save_view_state", {"projectId": project_id,
            "state": {**saved, "columnFormats": {**saved.get("columnFormats", {}), columns["not_time"]: "iso"}}})
        open_project(web, case["meta"]["name"])
        web.results(2)
        _settle(web)
        assert _order(web) == desired and web.query() == query, (_order(web), web.query())
        assert all(abs(width - final_width) <= 1 for width in _width(web, columns["created"]).values())
        assert _value(web, columns["created"]) == "2024-04-01T00:02:03.123456789Z"
        assert _value(web, columns["not_time"]) == timestamps[0], "A saved ISO setting cannot convert a globally Text column"
        assert not web.script("return !!document.querySelector('.data-row [data-column-id=\"'+arguments[0]+'\"].datetime-error');", columns["not_time"])
        assert not any(item in ["Show ISO datetime", "Show original values"] for item in _menu(web, columns["not_time"]))
        _key(web, "\ue00c")
        _prefix(web, desired[:2], "saved reordered frozen prefix reopens")
        assert source.read_bytes() == original
        web.screenshot(evidence / "column-presentation.png")
        report["column_presentation"] = {"drag": drag, "display_order": desired, "widths": widths,
            "datetime_only_iso_action": True, "context_menu_types": types, "header_types_absent": True, "visible_auto_fit": auto_fit,
            "compact_menu_and_single_toggles": True, "keyboard_resize_f2_escape_tab": True,
            "frozen_prefix": [item["id"] for item in frozen["headers"] if item["pinned"]],
            "iso_nanoseconds_and_offset": True, "raw_get_cell_and_export_preserved": True,
            "non_datetime_iso_not_offered": True, "stale_text_iso_setting_ignored": True, "query_and_selection_unchanged": True,
            "saved_order_width_format_reopened": True, "hidden_columns_existing_project_reopened": hidden_reopen}
    finally:
        web.close_drawer()
        web.tab(data["id"])
        web.results(data["total"])
        if web.script("return !!document.querySelector(arguments[0]);", f"#project-tab-{project_id}"):
            web.named(f"Close {source.name}")
        delete_fixture_project(web, project_id)
