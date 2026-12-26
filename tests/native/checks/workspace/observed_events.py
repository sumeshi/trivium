"""Native group observation bounds, surrounding events, and UTC column display."""
from __future__ import annotations

import csv
from pathlib import Path
import uuid

from checks.analysis.extract import _close_generated
from checks.workspace.feedback import _settle
from checks.workspace.tab_menu import _active, _tabs
from fixture_cleanup import delete_fixture_project, wait_for_tab_closed
from checks.analysis.refinement_grouping import _row, _rows
from row_navigation import column_ids, open_project, wait_for
from runtime import context_click


ANCHOR = "2026-11-15T00:00:00.123456789Z"
FIRST_AUDIT_SECURITY = "2026-11-14T23:50:00.000000001Z"
SHIFTED_ANCHOR = "2026-11-15T05:30:00.123456789+05:30"
ANCHOR_ID = 2
MATCHES = 67


def _records():
    records = [
        ("2026-11-14T23:55:00.123456789Z", "Audit", "Security", "logon at the five-minute boundary"),
        ("2026-11-14T23:30:00.123456789Z", "Audit", "Security", "logon at the thirty-minute boundary"),
        (ANCHOR, "Audit", "Security", "powershell target"),
        ("2026-11-15T00:02:00.000000001Z", "Audit", "Security ", "service started"),
        ("2026-11-14T23:55:00.123456788Z", "Audit", "Security", "one nanosecond outside five minutes"),
        ("", "Audit", "Security", "powershell missing time"),
        ("2026-11-15T09:00:00.123456789+09:00", "Shell", "Operational", "powershell equal instant"),
        ("2026-11-15T09:00:00.123456789+09:00", "Audit", "Security", "powershell equal group instant"),
        ("2026-11-15T01:00:00.123456789Z", "Audit", "System", "event exactly one hour later"),
        (FIRST_AUDIT_SECURITY, "Audit", "Security", "powershell first in group"),
        ("2026-11-15T00:05:00.123456790Z", "Shell", "Operational", "one nanosecond outside five minutes"),
        ("", "Audit", "Diagnostic", "powershell also missing time"),
        ("2026-11-14T22:00:00Z", "Audit", "System", "outside every window"),
        ("2026-11-15T00:10:00.0000000Z", "Audit", "System", "powershell system event"),
    ]
    records.extend((f"2026-11-16T01:{minute:02d}:00Z", "Filler", "Operational", "powershell later event")
                   for minute in range(60))
    return records


def _row_visible(web, row_id):
    return web.script("""
      const row=document.querySelector('.data-row[data-row-index="'+arguments[0]+'"]:not(.loading)');
      const view=document.querySelector('.virtual-viewport');
      if(!row||!view)return false;
      const r=row.getBoundingClientRect(),v=view.getBoundingClientRect();
      return r.top>=v.top-1&&r.bottom<=v.top+view.clientHeight+1;
    """, row_id)


def _jump(web, row_id):
    web.navigation_idle()
    started = web.script("return performance.now();")
    web.input('input[aria-label="Original row number"]', str(row_id + 1), enter=True)
    web.wait_ipc("locate_project_row", started, {"rowIndex": row_id})
    web.navigation_idle()
    wait_for(lambda: _row_visible(web, row_id), bool, f"original row #{row_id + 1} is fully visible after lookup")
    _settle(web)


def _right_click(web, selector):
    target = web.node(selector)
    point = web.script("""
      const node=arguments[0],r=node.getBoundingClientRect();
      const x=Math.round(r.left+r.width/2),y=Math.round(r.top+r.height/2);
      return {x,y,reachable:node.contains(document.elementFromPoint(x,y))};
    """, target)
    assert point.pop("reachable"), (selector, point)
    context_click(web, point)


def _timestamp_cell(web, column, row_id):
    return web.script("""
      return document.querySelector('.data-row[data-row-index="'+arguments[0]+'"] [data-column-id="'+arguments[1]+'"] .cell-text')?.textContent??null;
    """, row_id, column)


def _cell_bounds(web, columns, project_id, evidence):
    _jump(web, ANCHOR_ID)
    start = web.checkpoint()
    web.click(web.node(f'.data-row[data-row-index="{ANCHOR_ID}"] [data-column-id="{columns["Provider"]}"]'))
    web.node('.row-detail-dialog [aria-label="First / Last Seen"]')
    assert not any(item["name"] == "group_tree" for item in web.trace(after=start))
    web.named("First / Last Seen for Channel", ".row-detail-dialog")

    def bounds():
        return web.script("""
          return [...document.querySelectorAll('.row-detail-dialog time')].map(e=>
            [e.dateTime, e.parentElement.textContent.trim().split('#').pop()]);
        """)

    wait_for(bounds, lambda values: values == [[FIRST_AUDIT_SECURITY, "10"], [ANCHOR, "8"]],
             "cell occurrences respect the search and break ties by source row")
    web.choose('[aria-label="Observation time column"]', columns["ReceivedAt"])
    received = [[ANCHOR, "8"], ["2026-11-15T03:00:00Z", "3"]]
    wait_for(bounds, lambda values: values == received, "cell occurrences follow the chosen time column")
    start = web.checkpoint()
    for bookmarked in (True, False):
        started = web.script("return performance.now()")
        web.named("Bookmark row", ".row-detail-dialog")
        web.wait_ipc("update_flag", started, {"projectId": project_id, "row_index": ANCHOR_ID, "bookmarked": bookmarked})
    assert bounds() == received, "Bookmarking a row must preserve the chosen time column"
    assert not any(item["name"] == "group_tree" for item in web.trace(after=start))
    web.screenshot(evidence / "first-last-seen.png")
    web.tap(web.node(".row-detail-dialog .bounds a"))
    wait_for(lambda: web.script("return document.querySelector('.row-detail-number')?.textContent.trim()"),
             lambda text: text == "#8", "First Seen opens the original row in the detail dialog")
    web.node(f'.row-detail-field.is-focus[data-column-id="{columns["Channel"]}"]')
    for bookmarked in (True, False):
        started = web.script("return performance.now()")
        web.named("Bookmark row", ".row-detail-dialog")
        web.wait_ipc("update_flag", started, {"projectId": project_id, "row_index": 7, "bookmarked": bookmarked})
        web.node(f'.row-detail-dialog [aria-label="Bookmark row"][aria-pressed="{str(bookmarked).lower()}"]')
        rows = web.command("query_project_rows", {"projectId": project_id, "bookmarkedOnly": True, "offset": 0, "limit": 2})["rows"]
        assert [row["row_index"] for row in rows] == ([7] if bookmarked else [])
        if bookmarked:
            web.screenshot(evidence / "first-seen-bookmark.png")
    web.named("Close", ".row-detail-dialog")
    _settle(web)


def _groups(web, project_id, columns, evidence):
    web.drawer("Groups")
    checkpoint = web.checkpoint()
    for column in ("Provider", "Channel"):
        web.choose('select[aria-label="Group column"]', columns[column])
    web.choose('select[aria-label="Group time column"]', columns["Timestamp"])
    wait_for(lambda: any(entry["name"] == "group_tree" and "result" in entry
                 and entry["request"].get("timeColumn") == columns["Timestamp"]
                 for entry in web.trace(after=checkpoint)), bool, "nested group time aggregation completes")
    audit = _row(web, 0, "Audit")
    web.click(web.script("return arguments[0].querySelector('.expand-group');", audit))
    security = _row(web, 1, "Security")

    def bound(name, row=security):
        return web.script("""
          const button=arguments[0].querySelector('[data-group-occurrence="'+arguments[1]+'"]');
          return button?{title:button.title,label:button.getAttribute('aria-label'),
            display:button.querySelector('time')?.textContent.trim()}:null;
        """, row, name)

    first = wait_for(lambda: bound("first"), lambda value: bool(value and FIRST_AUDIT_SECURITY in value["title"]),
                     "first observation reflects only the current search")
    last = wait_for(lambda: bound("last"), lambda value: bool(value and ANCHOR in value["title"]),
                    "last observation preserves the exact duplicate instant")
    assert first["label"].endswith("row #10") and last["label"].endswith("row #8"), (first, last)
    assert first["title"] == first["label"] and last["title"] == last["label"], "Full timestamp precision is available on hover and to assistive technology"
    assert (first["display"], last["display"]) == ("26-11-14 23:50", "26-11-15 00:00"), (first, last)
    layout = web.script("""
      return [...document.querySelectorAll('.group-row')].map(row=>{
        const column=row.querySelector('.group-value-column'),divider=row.querySelector('.group-value-divider');
        return {prefix:column.textContent,visible:getComputedStyle(column).display!=='none'
          &&getComputedStyle(divider).display!=='none'&&column.getBoundingClientRect().width>0,
          times:[...row.querySelectorAll('[data-group-occurrence]')].map(button=>{
            const text=button.querySelector('time').getBoundingClientRect(),box=button.getBoundingClientRect();
            return {left:box.left,slack:button.clientWidth-text.width};
          })};
      });
    """)
    assert layout and all(row["visible"] for row in layout), layout
    assert {row["prefix"] for row in layout} == {"Provider", "Channel"}, layout
    assert all(-1 <= time["slack"] <= 32 for row in layout for time in row["times"]), "Compact date columns fit the shown minute precision without excessive blank width"
    timed = [row["times"] for row in layout if row["times"]]
    assert timed and all(abs(times[index]["left"] - timed[0][index]["left"]) <= 1
                         for times in timed for index in range(2)), "Root and nested time columns remain aligned"
    assert any(row["depth"] == 1 and row["label"] == "Security" and row["count"] == 4 for row in _rows(web))
    assert web.script("""
      const row=arguments[0],items=['.group-count','[data-group-occurrence=first]','[data-group-occurrence=last]']
        .map(selector=>row.querySelector(selector).getBoundingClientRect());
      const centers=items.map(rect=>(rect.top+rect.bottom)/2);
      return Math.max(...centers)-Math.min(...centers)<=2
        &&items.every((rect,index)=>index===0||rect.left>=items[index-1].right-1);
    """, security), "Count, First and Last must fit beside one another on the same group row"
    unparseable = _row(web, 1, "Diagnostic")
    assert bound("first", unparseable) is None and bound("last", unparseable) is None
    assert "current" in web.script("return document.querySelector('.grouping-panel').textContent.toLowerCase();")
    web.screenshot(evidence / "group-observations.png")
    original_window = web.request("GET", web.route("window/rect"))
    try:
        web.request("POST", web.route("window/rect"), {"width": 420, "height": original_window["height"]})
        _settle(web)
        assert web.script("""
          const rows=[...document.querySelectorAll('.group-row')];
          return rows.length>0&&rows.every(row=>{
            const prefix=row.querySelector('.group-value-column'),divider=row.querySelector('.group-value-divider');
            return getComputedStyle(prefix).display!=='none'&&prefix.getBoundingClientRect().width>0
              &&getComputedStyle(divider).display!=='none';
          });
        """), "Narrow Groups views retain the column prefix and hierarchy separator"
    finally:
        web.request("POST", web.route("window/rect"), {"width": original_window["width"], "height": original_window["height"]})
        _settle(web)

    checkpoint = web.checkpoint()
    tabs = set(web.script("return [...document.querySelectorAll('.project-tabs [role=tab]')].map(e=>e.id);"))
    project_ids = {item["meta"]["id"] for item in web.saved_projects()}
    open_button = web.node('.grouping-panel button[aria-label="Open group results in a new tab"]:not(:disabled)')
    assert web.script("""
      const button=arguments[0],r=button.getBoundingClientRect(),drawer=button.closest('#analysis-drawer').getBoundingClientRect();
      return r.left>=drawer.left&&r.right<=drawer.right;
    """, open_button), "The full result-tab button must fit within the drawer"
    web.tap(open_button)
    new_tabs = wait_for(lambda: set(web.script(
        "return [...document.querySelectorAll('.project-tabs [role=tab]')].map(e=>e.id);")) - tabs,
        bool, "group results open in a new tab")
    assert len(new_tabs) == 1, new_tabs
    derived_id = new_tabs.pop().removeprefix("project-tab-")
    derived = None
    try:
        wait_for(lambda: web.state()["active"], lambda active: active == f"project-tab-{derived_id}",
                 "the newly opened Groups result tab is active")
        entry = next(item for item in web.trace(after=checkpoint) if item["name"] == "open_group_csv")
        assert entry["request"]["search"] == "powershell" and entry["request"]["timeColumn"] == columns["Timestamp"], entry
        assert entry["request"]["expectedDatetimeFormats"] == {columns["Timestamp"]: None}, entry
        assert {item["meta"]["id"] for item in web.saved_projects()} == project_ids

        detail = web.command("load_project", {"projectId": derived_id}, request=True)
        derived = {"id": derived_id, "meta": detail["project"]["meta"]}
        output = column_ids(detail)
        assert list(output) == ["Provider", "Channel", "Count", "First seen", "Last seen"], output
        web.results(5)
        result = web.command("query_project_rows", {"projectId": derived_id, "offset": 0, "limit": 20})
        values = {}
        for row in result["rows"]:
            provider, channel, count, first_seen, last_seen = [row["cells"][key]["text"] for key in output.values()]
            values[(provider, channel)] = (int(count), first_seen, last_seen)
        assert set(values) == {("Audit", "Security"), ("Audit", "Diagnostic"), ("Audit", "System"),
                               ("Filler", "Operational"), ("Shell", "Operational")}, values
        assert sum(record[0] for record in values.values()) == MATCHES
        assert values[("Audit", "Security")] == (4, FIRST_AUDIT_SECURITY, ANCHOR)
        assert values[("Audit", "System")] == (
            1, "2026-11-15T00:10:00.000000000Z", "2026-11-15T00:10:00.000000000Z")
        assert values[("Filler", "Operational")] == (
            60, "2026-11-16T01:00:00.000000000Z", "2026-11-16T01:59:00.000000000Z")
        assert values[("Audit", "Diagnostic")] == (1, "", "")
    finally:
        web.tab(project_id)
        if derived:
            _close_generated(web, derived)

    wait_for(lambda: web.script("return document.querySelector('.grouping-panel select[aria-label=\"Group time column\"]')?.value;"),
             lambda column: column == columns["Timestamp"], "returning preserves the source Groups panel and time column")
    web.script("window.__workspaceHold={name:'locate_project_row',projectId:arguments[0]};", project_id)
    try:
        web.click(web.node('[data-group-occurrence=first]:not(:disabled)'))
        wait_for(lambda: web.script("return window.__workspaceHold?.ready;"), bool, "hold the original observation jump")
        web.drawer("Conditions")
        web.drawer("Groups")
        web.script("document.querySelector('[aria-label=\"Group time column\"]').focus();")
    finally:
        web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;")
    wait_for(lambda: web.script("return document.querySelector('[aria-label=\"Original row number\"]')?.getAttribute('aria-busy');"),
             lambda busy: busy == "false", "the original jump finishes")
    assert web.script("return document.activeElement === document.querySelector('.grouping-panel [aria-label=\"Group time column\"]');"), \
        "An earlier jump must leave the reopened Groups panel and its focus in place"

    audit = _row(web, 0, "Audit")
    expand = web.script("return arguments[0].querySelector('.expand-group');", audit)
    if web.script("return arguments[0].getAttribute('aria-expanded');", expand) != "true":
        web.click(expand)
    security = _row(web, 1, "Security")
    first_button = wait_for(lambda: web.script(
        "return arguments[0].querySelector('[data-group-occurrence=first]:not(:disabled)');", security),
        bool, "the first observed event can be opened")
    web.click(first_button)
    wait_for(lambda: not web.script("return !!document.querySelector('#analysis-drawer');") and _row_visible(web, 9),
             bool, "clicking an observation returns to the original event")


def _verify_utc_grid_keyboard(web, heading):
    web.script("document.querySelector(arguments[0]).focus({preventScroll:true});", f"{heading} .column-sort")
    _settle(web)
    web.press("\ue015")
    trigger = wait_for(lambda: web.script("return document.querySelector('.column-context-menu .show-utc-offsets');"),
                       bool, "keyboard opens datetime column actions")
    web.script("arguments[0].focus();", trigger)
    web.press("\ue007")
    focused_offset = lambda: web.script("return document.activeElement.getAttribute('aria-label');")
    wait_for(focused_offset, lambda label: label == "UTC+00:00", "UTC grid focuses the default offset")
    row, column = web.script("""
        const origin = document.activeElement;
        const buttons = [...document.querySelectorAll('.utc-offset-list [role=menuitemradio]')];
        return ['offsetTop', 'offsetLeft'].map(axis => buttons
            .filter(button => button[axis] === origin[axis])
            .map(button => button.getAttribute('aria-label')));
    """)
    for line, backward, forward in [(column, "\ue013", "\ue015"), (row, "\ue012", "\ue014")]:
        index = line.index("UTC+00:00")
        assert len(line) > 1, line
        step = 1 if index + 1 < len(line) else -1
        web.press(forward if step == 1 else backward)
        assert focused_offset() == line[index + step], "Arrow keys follow the grid layout"
        web.press(backward if step == 1 else forward)
        assert focused_offset() == "UTC+00:00"


def _timezone(web, project, source, column, query, root):
    project_id = project["id"]
    _jump(web, ANCHOR_ID)
    heading = f'.data-header [data-column-id="{column}"]'
    _verify_utc_grid_keyboard(web, heading)
    web.node('.column-context-menu [role="menuitemradio"][aria-label="UTC-02:30"]')
    offset = web.node('.column-context-menu [role="menuitemradio"][aria-label="UTC+05:30"]')
    web.tap(offset)
    badge = lambda: web.script("return document.querySelector(arguments[0])?.textContent.trim()??null;",
                               f"{heading} .column-format-badge")
    wait_for(badge, lambda value: value == "+05:30", "column header indicates the display offset")
    wait_for(lambda: _timestamp_cell(web, column, ANCHOR_ID), lambda text: text == SHIFTED_ANCHOR,
             "offset display keeps all nine fractional digits")
    _jump(web, 13)
    wait_for(lambda: _timestamp_cell(web, column, 13),
             lambda text: text == "2026-11-15T05:40:00.0000000+05:30",
             "offset display keeps seven zero fractional digits")
    assert web.query() == query
    raw = web.command("get_cell", {"projectId": project_id, "rowIndex": ANCHOR_ID, "columnId": column})
    assert raw["text"] == ANCHOR, raw
    destination = root / "observed-original.csv"
    web.command("export_project", {**query, "destination": str(destination), "scope": "filtered",
                                    "columns": [column], "includeAnnotations": False})
    with destination.open(encoding="utf-8", newline="") as handle:
        timestamps = [row["Timestamp"] for row in csv.DictReader(handle)]
    assert ANCHOR in timestamps and SHIFTED_ANCHOR not in timestamps, timestamps
    web.wait_for_saved_view(project_id, lambda state: state.get("columnFormats", {}).get(column) == "+05:30",
           "display offset is persisted in the actual project view")
    web.named(f"Close {source.name}")
    wait_for_tab_closed(web, project_id)
    open_project(web, project["name"])
    web.applied(**query)
    web.results(MATCHES)
    _jump(web, ANCHOR_ID)
    assert badge() == "+05:30" and _timestamp_cell(web, column, ANCHOR_ID) == SHIFTED_ANCHOR


def _nearby(web, project_id, original, columns, evidence):
    _jump(web, ANCHOR_ID)
    selector = f'.data-row[data-row-index="{ANCHOR_ID}"]'
    web.tap(web.node(f'{selector} input[aria-label="Select row {ANCHOR_ID + 1}"]:not(:disabled):not(:checked)'))
    before = wait_for(web.state, lambda state: state["selectedIds"] == [ANCHOR_ID + 1],
                      "original event is selected")
    assert before["scrollTop"] > 32
    project_ids = {item["meta"]["id"] for item in web.saved_projects()}

    def open_window(minutes, timestamp, expected, check_menu=False):
        _settle(web)
        if check_menu:
            _right_click(web, f'{selector} button[data-column-id="{columns["Timestamp"]}"]')
            actions = wait_for(lambda: web.script("""
                const menu=document.querySelector('.cell-context-menu');
                return menu ? [...menu.querySelectorAll(':scope > button')].map(b=>b.textContent.trim()) : null;
            """), bool, "native cell menu opens")
            assert actions == ["Copy value", "Search", "Search across logs…", "Filter in", "Filter out",
                               "Create IOC rule…", "Show nearby events…"], actions
            separators = web.script("""
                return [...document.querySelectorAll('.cell-context-menu > [role=separator]')].map(line => {
                    const rect = line.getBoundingClientRect();
                    return [line.previousElementSibling.textContent.trim(),
                            line.nextElementSibling.textContent.trim(),
                            rect.height === 1 && rect.width > 0 && getComputedStyle(line).borderTopStyle === 'solid'];
                });
            """)
            assert separators == [["Search across logs…", "Filter in", True],
                                  ["Filter out", "Create IOC rule…", True]], separators
        else:
            _right_click(web, f"{selector} .cell.index")
        popup = ".nearby-events-dialog[open]"
        time_column = f'{popup} select[aria-label="Time column"]'
        checkpoint = web.checkpoint()
        web.named("Show nearby events…", ".cell-context-menu")
        column_options = web.node(time_column)
        assert web.script("return [...arguments[0].options].map(o=>o.textContent);", column_options) == ["Timestamp", "ReceivedAt"]
        assert not web.script("return !!document.querySelector('.cell-context-menu');")
        assert not any(entry["name"] == "open_nearby_csv" for entry in web.trace(after=checkpoint))
        if check_menu:
            web.named("Cancel", popup)
            wait_for(lambda: web.script("return !document.querySelector(arguments[0]);", popup),
                     bool, "cancelling closes Nearby options")
            assert not any(entry["name"] == "open_nearby_csv" for entry in web.trace(after=checkpoint))
            assert web.state()["active"] == f"project-tab-{project_id}"
            _right_click(web, f'{selector} button[data-column-id="{columns["Timestamp"]}"]')
            web.named("Show nearby events…", ".cell-context-menu")
        if timestamp != columns["Timestamp"]:
            web.choose(time_column, timestamp)
        web.choose(f'{popup} select[aria-label="Range"]', str(minutes))
        checkpoint = web.checkpoint()
        tabs = set(web.script("return [...document.querySelectorAll('.project-tabs [role=tab]')].map(e=>e.id);"))
        if check_menu:
            web.script("""
              const [checkpoint,sourceId]=arguments;
              window.__workspaceHold={name:'load_project',get projectId(){
                return window.__workspaceIpc.findLast(entry=>entry.sequence>checkpoint&&entry.name==='load_project'
                  &&entry.request.projectId!==sourceId)?.request.projectId;
              }};
            """, checkpoint, project_id)
        try:
            web.named("Open new tab", popup)
            tab = wait_for(lambda: web.state()["active"], lambda active: bool(active and active not in tabs),
                           "nearby events open in an ordinary new tab")
            derived_id = tab.removeprefix("project-tab-")
            if check_menu:
                wait_for(lambda: web.script("return window.__workspaceHold?.request?.projectId;"),
                         lambda held: held == derived_id, "the published Nearby tab has a pending detail read")
                assert web.script("""
                  return document.querySelector('.app-main')?.textContent.includes('Loading project…')
                    && !document.querySelector('[aria-label="Cancel opening nearby events"]');
                """), "The result tab finishes its own read after the generation Cancel action is retired"
        finally:
            if check_menu:
                web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;")
        entry = next(item for item in web.trace(after=checkpoint) if item["name"] == "open_nearby_csv")
        assert entry["request"] == {"projectId": project_id, "columnId": timestamp, "rowIndex": ANCHOR_ID,
                                    "minutes": minutes, "expectedDatetimeFormats": {timestamp: None}}, entry
        detail = web.command("load_project", {"projectId": derived_id}, request=True)
        output = column_ids(detail)
        web.results(len(expected))
        rows = web.command("query_project_rows", {"projectId": derived_id, "offset": 0, "limit": 20})["rows"]
        assert [int(row["cells"][output["Source row"]]["text"]) - 1 for row in rows] == expected
        assert {item["meta"]["id"] for item in web.saved_projects()} == project_ids
        assert web.script("return !!document.querySelector('.applied-filter-status .temporary-result');")
        web.screenshot(evidence / "nearby-observed-events.png")
        web.tab(project_id)
        web.applied(**original)
        web.results(MATCHES)
        restored = wait_for(web.state, lambda state: state["selectedIds"] == before["selectedIds"]
                            and abs(state["scrollTop"] - before["scrollTop"]) <= 1,
                            "source tab keeps its query, viewport row and selection")
        assert restored["search"] == "powershell" and _row_visible(web, ANCHOR_ID)
        _close_generated(web, {"id": derived_id, "meta": detail["project"]["meta"]})

    open_window(5, columns["Timestamp"], [0, 2, 6, 7, 3], check_menu=True)
    open_window(30, columns["Timestamp"], [1, 9, 4, 0, 2, 6, 7, 3, 10, 13])
    open_window(60, columns["Timestamp"], [1, 9, 4, 0, 2, 6, 7, 3, 10, 13, 8])
    open_window(5, columns["ReceivedAt"], [9, 2, 12])


def _mixed_nearby_from_row(web, root: Path) -> None:
    source = root / f"mixed-nearby-{uuid.uuid4().hex[:8]}.csv"
    source.write_text("timestamp\n2015-03-22T14:33:53.237Z\nnot a timestamp\n", encoding="utf-8")
    case = web.command("create_project", {"path": str(source)})
    project_id = case["meta"]["id"]
    generated = None
    try:
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        [column] = detail["columns"]
        assert detail["column_kinds"][column] == "string", detail["column_kinds"]
        open_project(web, case["meta"]["name"])
        web.results(2)
        web.named("Choose visible columns")
        web.named("Deselect all", "#visible-column-menu")
        web.named("Close visible columns", "#visible-column-menu")
        assert not web.script("return !!document.querySelector('.data-row button[aria-label^=\"Nearby events for row\"]');")
        web.named("Choose visible columns")
        web.tap(web.node(f'#column-{column}'))
        web.named("Close visible columns", "#visible-column-menu")
        web.named("Nearby events for row 1")
        assert not web.script("return !!document.querySelector('.data-row[data-row-index=\"1\"] button.index');")
        web.named("Show nearby events…", ".cell-context-menu")
        dialog = ".nearby-events-dialog[open]"
        assert web.script("""
          const select=document.querySelector('.nearby-events-dialog select[aria-label="Time column"]');
          return select?.value===arguments[0] && select.options.length===1;
        """, column)
        start = web.checkpoint()
        previous = set(_tabs(web))
        web.script("window.__workspaceHold={name:'open_nearby_csv',projectId:arguments[0]}", project_id)
        try:
            web.named("Open new tab", dialog)
            wait_for(lambda: web.script("return window.__workspaceHold.ready"), bool, "Nearby response held")
            web.drawer("Bulk annotation")
            web.write("#bulk-note", "Verify this event")
            web.write("#bulk-tag", "review")
        finally:
            web.script("window.__workspaceHold.release?.();delete window.__workspaceHold;")
        [result_id] = wait_for(lambda: [tab for tab in _tabs(web) if tab not in previous], bool, "Nearby tab opens in the background")
        assert _active(web) == project_id
        assert web.script("return ['#bulk-note','#bulk-tag'].map(id=>document.querySelector(id)?.value)") == [
            "Verify this event", "review"]
        web.named("Discard", ".bulk-form")
        web.close_drawer()
        web.tab(result_id)
        result = web.command("load_project", {"projectId": result_id}, request=True)
        generated = {"id": result_id, "meta": result["project"]["meta"]}
        request = next(item["request"] for item in web.trace(after=start) if item["name"] == "open_nearby_csv")
        assert request == {"projectId": project_id, "columnId": column, "rowIndex": 0,
                           "minutes": 5, "expectedDatetimeFormats": {column: None}}, request
        web.results(1)
    finally:
        if generated:
            _close_generated(web, generated)
        delete_fixture_project(web, project_id, close_tab=True)


def verify_observed_events(web, data, root: Path, evidence: Path, report: dict) -> None:
    source = root / f"event-observations-{uuid.uuid4().hex[:8]}.csv"
    records = _records()
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["Timestamp", "Provider", "Channel", "Message", "ReceivedAt"])
        received = {9: "2026-11-15T02:55:00Z", ANCHOR_ID: "2026-11-15T03:00:00Z", 12: "2026-11-15T03:05:00Z"}
        for row_id, record in enumerate(records):
            writer.writerow([*record, received.get(row_id, record[0])])
    source_bytes = source.read_bytes()
    case = web.command("create_project", {"path": str(source)})
    project_id = case["meta"]["id"]
    outer_query, outer_total = web.query(), web.state()["total"]
    try:
        web.close_drawer()
        open_project(web, case["meta"]["name"])
        web.results(len(records))
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        columns = column_ids(detail)
        timestamp = columns["Timestamp"]
        assert detail["column_kinds"][timestamp] == "datetime"
        web.input('[aria-label="Search rows"]', "powershell", enter=True)
        web.applied(projectId=project_id, search="powershell")
        web.results(MATCHES)
        header = web.node(f'.data-header [data-column-id="{timestamp}"] .column-sort')
        web.tap(header)
        if web.applied(projectId=project_id, sortKey=timestamp)["sortDirection"] != "desc":
            web.tap(header)
        web.applied(projectId=project_id, sortKey=timestamp, sortDirection="desc")
        query = web.query()

        _cell_bounds(web, columns, project_id, evidence)
        _groups(web, project_id, columns, evidence)
        _timezone(web, case["meta"], source, timestamp, query, root)
        _nearby(web, project_id, query, columns, evidence)
        _mixed_nearby_from_row(web, root)
        assert source.read_bytes() == source_bytes
        report["observed_events"] = {"groups_include_first_last": True, "temporary_nested_group_rows": 5,
            "group_endpoint_navigates": True, "utc_offset": "+05:30", "raw_timestamp_exported": True,
            "nearby_windows": [5, 30, 60], "nearby_selected_timestamp_and_new_tab": True,
            "nearby_preserves_source_view": True, "mixed_timestamp_row_number_opens_nearby": True}
    finally:
        web.close_drawer()
        open_project(web, data["name"])
        web.applied(**outer_query)
        web.results(outer_total)
        delete_fixture_project(web, project_id, close_tab=True)
