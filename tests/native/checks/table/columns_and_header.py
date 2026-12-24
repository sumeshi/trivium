from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from row_navigation import wait_for

if TYPE_CHECKING:
    from workspace_ui import WorkspaceView


def verify_columns_and_header(web: WorkspaceView, data: dict[str, Any], root: Path, report: dict[str, Any]) -> None:
    web.write('[aria-label="Search rows"]', "cohort:keep")
    expected = sum(i % 5 != 0 for i in range(1, data["total"] + 1))
    web.applied(search="cohort:keep")
    web.results(expected)
    header = web.node('[aria-label="Select all matching rows"]')
    web.tap(header)
    assert web.state()["selectionTotal"] == expected < data["total"]
    compare = web.node('.table-meta a[aria-disabled="true"]')
    web.tap(compare)
    assert not web.script("return !!document.querySelector('.investigation')")
    web.script("const v=document.querySelector('.virtual-viewport');v.scrollTop=v.scrollHeight;")
    wait_for(lambda: web.state()["selectedIds"], lambda ids: data["total"] in ids, "last matching row is selected")
    web.tap(header)
    assert web.state()["selectionTotal"] == 0
    web.script("document.querySelector('.virtual-viewport').scrollTop=0;")
    web.node('[aria-label="Select row 1"]')
    assert not web.state()["selectedIds"], "clearing on the last page must clear the first page"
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
    web.named("Close visible columns", "#visible-column-menu")
    after = web.query()
    assert all(before.get(key) == after.get(key) for key in ["search", "searchColumns", "condition", "flagFilter"]), (before, after)
    sha = web.element('[aria-label="Copy full SHA-256"]')
    assert data["sha"] in web.script("return arguments[0].title;", sha)
    assert not web.script("return !!document.querySelector('.brand-icon');")
    header_geometry = "return [...document.querySelectorAll('.brand-name,.sha-button,.workspace-menu')].map(e=>e.getBoundingClientRect().toJSON());"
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
    web.named("Close visible columns", "#visible-column-menu")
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
    web.named("Close visible columns", "#visible-column-menu")
    # Exercise a classic scrollbar gutter on systems with overlay scrollbars, too.
    web.script("""
      const body=document.querySelector('.virtual-viewport');
      if(body.clientWidth===body.offsetWidth) body.style.maxWidth='calc(100% - 17px)';
    """)
    right = wait_for(lambda: web.script("""
      const body=document.querySelector('.virtual-viewport'), header=document.querySelector('.table-header-scroll'),
        footer=document.querySelector('.table-horizontal-scroll');
      const range=e=>e.scrollWidth-e.clientWidth;
      return {body:range(body), header:range(header), footer:range(footer), left:body.scrollLeft};
    """), lambda r: r["body"] == r["header"] == r["footer"] > 0, "matching scroll ranges with a vertical scrollbar")
    web.horizontal(right["body"] - right["left"])
    revealed = wait_for(lambda: web.script("const cell=document.querySelector('.data-row:not(.loading) [data-column-id=\"'+arguments[0]+'\"] .cell-text');return cell?{row:Number(cell.closest('.data-row').dataset.rowIndex),text:cell.textContent.trim()}:null;", reveal_column),
                        lambda value: bool(value and value["text"] and value["text"] != "Loading…"),
                        "revealed column displays its source value after reopening")
    original_cell = web.command("get_cell", {"projectId": data["id"], "rowIndex": revealed["row"], "columnId": reveal_column})
    assert revealed["text"] == original_cell["text"], (revealed, original_cell)
    assert web.state()["selectedIds"] == selected_before_reveal
    assert web.query() == before, (before, web.query())
    web.horizontal(-web.state()["scrollLeft"])
    web.script("document.querySelector('.virtual-viewport').style.removeProperty('max-width');")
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
    web.press("\ue004", 26)
    focused = wait_for(lambda: web.script("const e=document.activeElement;return {label:e?.querySelector('.header-label')?.textContent.trim(),body:document.querySelector('.virtual-viewport').scrollLeft,header:document.querySelector('.table-header-scroll').scrollLeft};"),
                       lambda value: value.get("label") == "col_27" and value["body"] > 0 and value["body"] == value["header"], "keyboard reveals last of27columns")
    web.horizontal(-focused["body"])
    report["columns_header"] = {"columns": 27, "hidden_all_then_restored": True, "search_preserved": True, "sha_copy": copy, "reload_without_source": True,
                                "actual_header_sort_clicks": ["source_id", "score", "cohort", "timestamp"], "actual_horizontal_scroll_sync": horizontal,
                                "keyboard_last_column": focused, "reopened_hidden_column_source_cell": revealed}
