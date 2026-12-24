"""Real search failures, negated phrases, note sizing and record navigation."""
from __future__ import annotations

import csv
from pathlib import Path
import time
import uuid

from checks.table.column_pin import _saved
from checks.workspace.feedback import _horizontal_to, _settle
from fixture_cleanup import delete_fixture_project, wait_for_tab_closed
from row_navigation import column_ids, open_project, wait_for


def _ids(web) -> list[int]:
    return web.script("return [...document.querySelectorAll('.data-row:not(.loading)')].map(e=>Number(e.dataset.rowIndex));")


def _search(web, query: str, expected: list[int]) -> None:
    web.write('[aria-label="Search rows"]', query)
    web.press("\ue007")
    web.applied(search=query)
    web.results(len(expected))
    wait_for(lambda: _ids(web), lambda value: value == expected, f"actual table rows for {query!r}")


def _query_failure(web, project_id: str, report: dict) -> None:
    previous = web.query()["search"]
    _saved(web, project_id, lambda state: state["search"] == previous, "last valid search is saved")
    checkpoint = web.checkpoint()
    web.write('[aria-label="Search rows"]', "|")
    web.press("\ue007")

    def failed():
        return web.script("""
          const error=document.querySelector('.table-query-state[role="alert"]');
          return {message:error?.textContent??'',meta:document.querySelector('.table-meta-left')?.textContent??'',
            flagged:document.querySelector('.table-meta-right')?.textContent??'',
            empty:!!document.querySelector('.empty-rows'),cells:document.querySelectorAll('.data-row:not(.loading) .cell-text').length,
            query:document.querySelector('[aria-label="Search rows"]').value};
        """)

    first = wait_for(failed, lambda value: "Could not load rows." in value["message"], "invalid query is a visible failure")
    assert "Invalid search query" in first["message"] and "Retry" in first["message"], first
    assert "Result unavailable" in first["meta"] and "8 source rows" in first["meta"], first
    assert not first["empty"] and first["cells"] == 0 and first["query"] == "|", first
    assert "Flagged —" in first["flagged"], first
    web.drawer("Conditions")
    web.tap(web.node('.analysis-drawer [aria-label="Add condition"]'))
    wait_for(lambda: web.script("return document.querySelectorAll('.condition-row').length;"),
        lambda count: count == 1, "Rules remain clickable above the query-error layer")
    web.close_drawer()
    before_retry = web.checkpoint()
    web.named("Retry", '.table-query-state[role="alert"]')
    wait_for(lambda: [entry for entry in web.trace(after=before_retry) if entry["name"] == "query_project_rows"
        and entry["request"].get("projectId") == project_id and entry["request"].get("search") == "|"],
        lambda entries: bool(entries and entries[-1].get("error")), "Retry repeats the same rejected query")
    retry = wait_for(failed, lambda value: "Could not load rows." in value["message"], "retry failure remains explicit")
    assert retry["query"] == "|" and not retry["empty"] and retry["cells"] == 0, retry
    errors = [entry for entry in web.trace(after=checkpoint) if entry["name"] == "query_project_rows"
        and entry["request"].get("projectId") == project_id and entry["request"].get("search") == "|"
        and "error" in entry]
    assert len(errors) >= 2 and all("Invalid search query" in entry["error"] for entry in errors), errors
    assert web.command("load_view_state", {"projectId": project_id}, request=True)["state"]["search"] == previous
    corrected = '-"powershell -enc"'
    _search(web, corrected, [1, 3, 4, 5, 7])
    _saved(web, project_id, lambda state: state["search"] == corrected, "autosave resumes after correction")
    # The debounce may fire while the invalid search is still on screen.
    saves = [entry for entry in web.trace(after=checkpoint) if entry["name"] == "save_view_state"
             and entry["request"].get("projectId") == project_id
             and entry["request"]["state"]["search"] == "|"]
    assert all(entry.get("rejected") and entry["error"] == errors[0]["error"] for entry in saves), saves
    report.setdefault("boundary_expected_errors", []).extend(
        {key: entry[key] for key in ("name", "request", "error")} for entry in errors + saves)
    assert not web.script("return !!document.querySelector('.table-query-state[role=alert]');")
    report["review_query_failure"] = {"explicit_failure": True, "same_query_retry": True,
        "no_false_zero_or_stale_rows": True, "recovered": True}


def _cancel_search(web, project_id: str, other_project_id: str, report: dict) -> None:
    query = "cohort:keep"
    checkpoint = web.checkpoint()
    web.script("""window.__workspaceHold={name:'query_project_rows',
      projectId:arguments[0],search:arguments[1],ready:false,release:null};""", project_id, query)
    try:
        web.write('[aria-label="Search rows"]', query)
        web.press("\ue007")
        wait_for(lambda: web.script("return window.__workspaceHold.ready;"), bool, "hold the native search response")
        search = next(entry for entry in web.trace(after=checkpoint)
                      if entry["name"] == "query_project_rows" and entry["request"].get("search") == query)
        web.named("Cancel search", ".table-query-state")
        wait_for(lambda: web.script("return document.querySelector('.table-query-state p')?.textContent;"),
                 lambda text: text == "Search canceled.", "cancellation has its own result state")
        wait_for(lambda: any(entry["name"] == "cancel_request_jobs" and entry["requestId"] == search["requestId"]
                            for entry in web.trace(after=checkpoint)), bool, "cancel the owned native search request")
    finally:
        web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;")
    assert _ids(web) == []
    assert web.script("return !document.querySelector('.empty-rows');")
    web.tab(other_project_id)
    web.tab(project_id)
    wait_for(lambda: web.script("return document.querySelector('.table-query-state p')?.textContent;"),
             lambda text: text == "Search canceled.", "switching tabs preserves the canceled search")
    assert web.script("return document.querySelector('[aria-label=\"Search rows\"]').value;") == query
    attempts = [entry for entry in web.trace(after=checkpoint) if entry["name"] == "query_project_rows"
                and entry["request"].get("projectId") == project_id and entry["request"].get("search") == query]
    assert len(attempts) == 1, attempts
    web.named("Retry", ".table-query-state")
    web.applied(search=query)
    web.results(4)
    wait_for(lambda: _ids(web), lambda value: value == [0, 2, 4, 6], "retry publishes the same query")
    report["review_query_cancel"] = {"owned_request": True, "late_result_ignored": True,
        "stays_canceled_across_tabs": True, "same_query_retry": True}


def _note_geometry(web) -> dict:
    return web.script("""
      const viewport=document.querySelector('.virtual-viewport'),v=viewport.getBoundingClientRect(),
        sample=e=>{const r=e.getBoundingClientRect(),s=getComputedStyle(e);return {
          left:r.left,width:r.width,position:s.position,cssLeft:parseFloat(s.left)};};
      return {scroll:viewport.scrollLeft,viewportLeft:v.left,
        header:sample(document.querySelector('.data-header .sticky-memo')),
        cells:[...document.querySelectorAll('.data-row:not(.loading) .sticky-memo')].map(sample),
        data:Object.fromEntries([...document.querySelectorAll('.data-header>[data-column-id]')]
          .map(e=>[e.dataset.columnId,e.getBoundingClientRect().width])),
        value:Number(document.querySelector('[aria-label="Resize column Note"]').getAttribute('aria-valuenow'))};
    """)


def _note_width(web, width: int) -> dict:
    value = wait_for(lambda: _note_geometry(web), lambda state: state["value"] == width
        and abs(state["header"]["width"] - width) <= 1
        and bool(state["cells"]) and all(abs(cell["width"] - width) <= 1 for cell in state["cells"]),
        f"note header and cells resize to {width} pixels")
    assert all(cell["position"] == "sticky" and abs(cell["left"] - value["header"]["left"]) <= 1
        and abs(cell["cssLeft"] - value["header"]["cssLeft"]) <= 1 for cell in value["cells"]), value
    return value


def _resize_note(web, case: dict, source: Path, report: dict) -> None:
    _search(web, "", list(range(8)))
    _horizontal_to(web, 0)
    query, before, checkpoint = web.query(), _note_width(web, 200), web.checkpoint()
    slider = web.node('[aria-label="Resize column Note"]')
    assert web.script("return [arguments[0].getAttribute('aria-valuemin'),arguments[0].getAttribute('aria-valuemax'),arguments[0].tabIndex];", slider) == ["120", "600", 0]
    web.script("arguments[0].focus({preventScroll:true});", slider)
    checks = []
    for key, width in [("\ue012", 190), ("\ue011", 120), ("\ue014", 130),
                       ("\ue010", 600), ("\ue011", 120), ("\ue014", 130),
                       ("\ue014", 140), ("\ue014", 150)]:
        web.press(key)
        current = _note_width(web, width)
        assert all(abs(current["data"][column] - value) <= 1 for column, value in before["data"].items()
            if column in current["data"]), (before, current)
        checks.append(width)
    time.sleep(.35)  # Beyond filter debounce: presentation changes must not query.
    assert web.query() == query, (query, web.query())
    assert not any(entry["name"] in {"query_project_rows", "locate_project_row"}
        for entry in web.trace(after=checkpoint)), "Resizing Note must not reload or re-sort rows"
    _horizontal_to(web, 300)
    panned = _note_width(web, 150)
    assert panned["scroll"] == 300 and abs(panned["header"]["left"] - before["header"]["left"]) <= 1, panned
    _saved(web, case["meta"]["id"], lambda state: state.get("noteColumnWidth") == 150, "Note width is saved")
    web.named(f"Close {source.name}")
    wait_for_tab_closed(web, case["meta"]["id"])
    open_project(web, case["meta"]["name"])
    web.results(8)
    _note_width(web, 150)
    assert web.query() == query, (query, web.query())
    _horizontal_to(web, 0)
    report["review_note_width"] = {"keyboard_widths": checks, "query_unchanged": True,
        "data_widths_unchanged": True, "sticky_alignment_after_horizontal_scroll": True, "reopened_width": 150}


def _detail_navigation(web, filename: str, columns: dict[str, str], report: dict) -> None:
    _search(web, "cohort:keep", [0, 2, 4, 6])
    for direction in ["asc", "desc"]:
        web.tap(web.node(f'.data-header [data-column-id="{columns["score"]}"] .column-sort'))
        web.applied(sortKey=columns["score"], sortDirection=direction)
        web.results(4)
    wait_for(lambda: _ids(web), lambda value: value == [6, 4, 2, 0], "filtered descending table order")
    query = web.query()
    web.tap(web.node('.data-row:not(.loading) .stickyData'))

    def at(original: int, position: int):
        return wait_for(lambda: web.script("""
          const d=document.querySelector('.row-detail-dialog');return d?{
            label:document.getElementById(d.getAttribute('aria-labelledby'))?.textContent.trim(),
            position:d.querySelector('.row-detail-position')?.textContent.trim()??'',
            previous:d.querySelector('[aria-label="Previous row"]').disabled,
            next:d.querySelector('[aria-label="Next row"]').disabled}:null;
        """), lambda value: value is not None and value["label"] == f"{filename} - #{original}"
            and value["position"] == f"{position}/4" and value["previous"] == (position == 1)
            and value["next"] == (position == 4), f"inspector original row {original} at result position {position}")

    at(7, 1)
    for original, position in [(5, 2), (3, 3), (1, 4)]:
        web.named("Next row", ".row-detail-dialog")
        at(original, position)
    web.named("Previous row", ".row-detail-dialog")
    at(3, 3)
    assert web.query() == query, (query, web.query())
    web.named("Close", ".row-detail-dialog")
    wait_for(lambda: web.script("return !document.querySelector('.row-detail-dialog');"), bool, "the inspector closes after navigation")
    assert _ids(web) == [6, 4, 2, 0]
    report["review_detail_navigation"] = {"filtered_descending_original_rows": [7, 5, 3, 1],
        "previous_returns_to_original_row": 3, "query_unchanged": True, "boundaries_disabled": True}


def verify_review_fixes(web, data, root: Path, evidence: Path, report: dict) -> None:
    web.close_drawer()
    source = root / f"review-fixes-{uuid.uuid4().hex[:8]}.csv"
    commands = ["powershell -enc AAA", "powershell -nop", "notepad", "-powershell",
                "cmd.exe", "powershell.exe -enc", "C:\\Windows\\powershell -enc", "blocked|literal"]
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["command", "detail", "score", "cohort"] + [f"extra_{i}" for i in range(6)])
        writer.writerows([command, "powershell -enc" if index == 2 else "allow", index + 1,
                          "keep" if index % 2 == 0 else "drop"] + [f"extra-{i}-{index}" for i in range(6)]
                         for index, command in enumerate(commands))
    original = source.read_bytes()
    case = web.command("create_project", {"path": str(source)})
    project_id = case["meta"]["id"]
    try:
        multiline = "command:notepad\ndetail:powershel"
        web.command("save_view_state", {"projectId": project_id, "state": {"version": 1, "search": multiline}})
        open_project(web, case["meta"]["name"])
        web.applied(projectId=project_id, search=multiline)
        web.results(1)
        web.script("""
          const search=document.querySelector('[aria-label="Search rows"]');
          search.focus();
          search.setSelectionRange(search.value.length,search.value.length);
        """)
        web.press("l")
        web.press("\ue007")
        web.applied(projectId=project_id, search=multiline + "l")
        web.results(1)
        wait_for(lambda: _ids(web), lambda value: value == [2], "editing a restored multiline query keeps the two terms")
        report["review_multiline_search_edit"] = True
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        columns = column_ids(detail)
        for query, expected in [('"-powershell"', [3]),
                                ('-command:"powershell -enc"', [1, 2, 3, 4, 5, 7]),
                                ('command:notepad|-"powershell -enc"', [1, 2, 3, 4, 5, 7])]:
            _search(web, query, expected)
        _query_failure(web, project_id, report)
        report["review_negated_phrases"] = {"unscoped": True, "quoted_minus_is_literal": True,
            "column_scope_preserved": True, "or_column_carry": True}
        _cancel_search(web, project_id, data["id"], report)
        _resize_note(web, case, source, report)
        _detail_navigation(web, source.name, columns, report)
        assert source.read_bytes() == original
        _settle(web)
        web.screenshot(evidence / "review-fixes.png")
    finally:
        if web.script("return !!document.querySelector('.row-detail-dialog');"):
            web.named("Close", ".row-detail-dialog")
        web.close_drawer()
        web.tab(data["id"])
        web.results(data["total"])
        delete_fixture_project(web, project_id, close_tab=True)
