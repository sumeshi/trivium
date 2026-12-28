from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any

from fixture_cleanup import wait_for_tab_closed
from row_navigation import open_project, wait_for

if TYPE_CHECKING:
    from workspace_ui import WorkspaceView


def verify_tab_workspace(web: WorkspaceView, data: dict[str, Any], root: Path, evidence: Path, report: dict[str, Any]) -> None:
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
    web.named("Add group", ".condition-editor", keyboard=True)
    assert web.script("return document.activeElement.matches('.condition-group .condition-group .group-kind');")
    web.choose('select[aria-label="Combine conditions"]', "or", 1)
    for index, value in enumerate(["keep", "drop"], 1):
        web.named("Add condition", ".condition-group .condition-group")
        assert web.script("return document.activeElement===document.querySelectorAll('.condition-row .condition-column')[arguments[0]];", index)
        web.choose('.condition-row select[aria-label="Column"]', data["columns"]["cohort"], index)
        web.write('.condition-row .condition-value[aria-label="Value"]', value, index)
        web.choose('.condition-row select[aria-label="Operator"]', "eq", index)
    web.script("""document.querySelector('.condition-group .condition-group [aria-label="Move condition down"]').focus();""")
    for direction, position in [("up", 2), ("down", 1)]:
        web.press("\ue007")
        assert web.script("""
          const button=document.activeElement, value=document.querySelectorAll('.condition-value')[arguments[1]];
          return value.value==='keep' && button.closest('.condition-row')===value.closest('.condition-row')
            && button.getAttribute('aria-label')===arguments[0] && !button.disabled;
        """, f"Move condition {direction}", position), "Keyboard movement follows the same rule at either boundary"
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
    web.named("Close visible columns", "#visible-column-menu")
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
    web.named("Close visible columns", "#visible-column-menu")
    web.drawer("Conditions")
    restored = web.script("return {kinds:[...document.querySelectorAll('select[aria-label=\"Combine conditions\"]')].map(e=>e.value),values:[...document.querySelectorAll('.condition-value[aria-label=\"Value\"]')].map(e=>e.value)};")
    assert restored == conditions, restored
    web.screenshot(evidence / "tabs-restored-conditions.png")
    web.close_drawer()
    web.request("POST", web.route("window/rect"), {"width": 320, "height": 827})
    web.tap(web.element(f'#project-tab-{data["id"]}'))
    web.press("\ue014")
    wait_for(lambda: web.state()["active"], lambda value: value == f"project-tab-{second_id}", "ArrowRight switches to second narrow tab")
    narrow = wait_for(lambda: web.script("const p=document.querySelector('.project-tabs'),e=p.querySelector('[aria-selected=true]'),r=e.getBoundingClientRect();return {left:r.left,right:r.right,width:innerWidth,overflow:p.scrollWidth>p.clientWidth,scroll:p.scrollLeft};"),
                      lambda value: value["overflow"] and value["left"] >= -1 and value["right"] <= value["width"] + 1, "selected overflow tab is revealed")
    web.tap(web.element(f'#project-tab-{second_id}'))
    web.screenshot(evidence / "narrow-tabs.png")
    web.press("\ue012")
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
