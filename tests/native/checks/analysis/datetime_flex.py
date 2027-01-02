"""Flexible timestamp display and engine comparisons agree without rewriting evidence."""
from __future__ import annotations

import csv
import hashlib
from pathlib import Path
import uuid

from checks.table.column_presentation import _action, _value
from fixture_cleanup import delete_fixture_project, wait_for_tab_closed
from checks.files.import_recovery import _pick, _import
from row_navigation import open_project, wait_for


def _verify_custom_datetime_format(web, root: Path) -> None:
    source = root / f"datetime-custom-{uuid.uuid4().hex[:8]}.csv"
    raw = ["4/5/26 1:03:28 PM", "4/4/26 12:00:10 AM", "unknown"]
    original = f"Time,Message\n{raw[0]},second\n{raw[1]},first\n{raw[2]},unparsed\n"
    source.write_bytes(original.encode("utf-8"))
    meta = web.create_project_with_details(source)["meta"]
    project_id, column = meta["id"], meta["columns"][0]["id"]
    popup = ".datetime-format-dialog"
    pattern = "M/d/yy h:mm:ss a"
    first, second = "2026-04-05T13:03:28Z", "2026-04-04T00:00:10Z"

    def preview(cell=2):
        return web.script("""
          return [...document.querySelectorAll(arguments[0])].map(cell=>cell.textContent.trim());
        """, f"{popup} tbody td:nth-child({cell})")

    def header_focus():
        return web.script("""
          return document.activeElement.matches('.column-sort')
            &&document.activeElement.closest('[data-column-id]').dataset.columnId===arguments[0];
        """, column)

    try:
        open_project(web, meta["name"])
        web.results(3)
        web.write('[aria-label="Search rows"]', "no-such-value")
        web.results(0)
        assert web.script("return document.querySelector('.sticky-select input').disabled;")
        _action(web, column, "Parse date/time…")
        assert web.script("return document.querySelector('.datetime-format-dialog select').value;") == "auto"
        wait_for(preview, lambda values: values == ["No match"] * 3, "automatic detection previews all three source values")
        web.named("Cancel", popup)
        wait_for(header_focus, bool, "Cancel restores focus to the column header")
        web.named("Clear search")
        web.results(3)
        web.press("z", modifier="ctrl")
        web.applied(search="no-such-value")
        web.press("y", modifier="ctrl")
        web.applied(search="")
        web.results(3)

        _action(web, column, "Parse date/time…")
        web.choose(f"{popup} select", "custom")
        invalid = "M/d/yyy h:mm:ss a"
        web.fill(f"{popup} input", invalid)
        wait_for(lambda: web.script("return document.querySelector('.datetime-format-dialog .error')?.textContent.trim();"),
                 bool, "invalid year token shows an error")
        assert preview(1) == raw, "An invalid draft keeps all source values visible"
        field = web.node(f"{popup} input")
        web.script("arguments[0].setSelectionRange(4, 7);", field)
        web.named("yy", popup)
        web.press("z", modifier="ctrl")
        assert web.script("const f=arguments[0];return [f.value,f.selectionStart,f.selectionEnd];", field) == [invalid, 4, 7]
        web.press("y", modifier="ctrl")
        assert web.script("return arguments[0].value;", field) == pattern
        web.named("Clear", popup)
        assert web.script("return arguments[0].value;", field) == ""
        web.press("z", modifier="ctrl")
        wait_for(preview, lambda values: values == [first, second, "No match"], "custom format previews UTC results and unmatched source text")
        web.named("Apply", popup)
        wait_for(header_focus, bool, "applied format returns focus to the column header")
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        assert detail["project"]["meta"]["datetime_formats"] == {column: pattern}, detail
        assert detail["column_kinds"][column] == "datetime", detail
        web.results(3)
        assert _value(web, column) == raw[0]
        _action(web, column, "Show ISO datetime")
        wait_for(lambda: _value(web, column), lambda text: text == first, "ISO display uses the applied parser")
        assert _value(web, column, 1) == second
        assert _value(web, column, 2) == raw[2]

        _action(web, column, "Parse date/time…")
        assert web.script("return document.querySelector('.datetime-format-dialog input').value;") == pattern
        web.choose(f"{popup} select", "auto")
        wait_for(preview, lambda values: values == ["No match"] * 3, "Auto preview refreshes before Apply")
        web.named("Apply", popup)
        wait_for(header_focus, bool, "reset to Auto returns focus to the column header")
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        assert not detail["project"]["meta"].get("datetime_formats"), detail
        assert detail["column_kinds"][column] == "string", detail
        web.results(3)
        wait_for(lambda: _value(web, column), lambda text: text == raw[0], "reset restores source display")
        assert source.read_bytes() == original.encode("utf-8")
    finally:
        if web.script("return !!document.querySelector('.datetime-format-dialog[open]');"):
            web.named("Cancel", popup)
        if web.script("return !!document.querySelector(arguments[0]);", f"#project-tab-{project_id}"):
            web.named(f"Close {source.name}")
            wait_for_tab_closed(web, project_id)
        delete_fixture_project(web, project_id)
        source.unlink(missing_ok=True)


def verify_datetime_flex(web, data: dict, root: Path, evidence: Path, report: dict) -> None:
    values = [
        ("2026/11/14 12:4:5,123456789 +0900", "2026-11-14T03:04:05.123456789Z"),
        ("Sat, 14 Nov 2026 3:4:5,123456790 GMT", "2026-11-14T03:04:05.123456790Z"),
        ("2026.11.14t3:4:5.123456789 UTC", "2026-11-14T03:04:05.123456789Z"),
        ("2026-11-14T03:04Z", "2026-11-14T03:04:00Z"),
        ("2026/1/4 3:4:5,000000001 UTC", "2026-01-04T03:04:05.000000001Z"),
        ("2026/11/14 03:05:05,123456790 UTC", "2026-11-14T03:05:05.123456790Z"),
        ("14 Nov 2026 12:15:05.123456791 +0900", "2026-11-14T03:15:05.123456791Z"),
        ("\u2002" * 80 + "2026/11/14 03:15:05,123456792 UTC" + "\t" * 80, "2026-11-14T03:15:05.123456792Z"),
        (" " * 300 + "2026-11-14T03:15:05.123456793Z" + " " * 20, "2026-11-14T03:15:05.123456793Z"),
    ]
    source = root / f"datetime-flex-{uuid.uuid4().hex[:8]}.csv"
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["Timestamp", "Label"])
        writer.writerows((value, f"record-{index}") for index, (value, _) in enumerate(values))
    original = source.read_bytes()
    created: list[dict] = []
    try:
        web.close_drawer()
        _pick(web, source, csv=True)
        meta = _import(web, source, len(values), created)
        project_id, column = meta["id"], meta["columns"][0]["id"]
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        assert detail["column_kinds"][column] == "datetime", detail["column_kinds"]
        _action(web, column, "Show ISO datetime")
        wait_for(lambda: [_value(web, column, index) for index in range(len(values))],
                 lambda actual: actual == [iso for _, iso in values],
                 "real cells display every flexible timestamp at its exact UTC instant")
        for index, (value, _) in enumerate(values):
            cell = web.command("get_cell", {"projectId": project_id, "rowIndex": index, "columnId": column})
            assert cell["text"] == value, cell
            checked = web.command("validate_condition_values", {"kind": "datetime", "op": "ge", "values": [value]})
            assert cell["datetime_nanos"] == checked["values"][0]["parsedNanos"], cell

        web.tap(web.node(f'.data-header [data-column-id="{column}"] .column-sort'))
        web.applied(sortKey=column, sortDirection="asc")
        expected_order = [4, 3, 0, 2, 1, 5, 6, 7, 8]
        wait_for(lambda: web.script("return [...document.querySelectorAll('.data-row:not(.loading)')].map(e=>Number(e.dataset.rowIndex));"),
                 lambda order: order == expected_order,
                 "table sorting compares instants and preserves source order for equal timestamps")
        ordered = web.command("query_project_rows", {**web.query(), "offset": 0, "limit": 20})
        assert [row["row_index"] for row in ordered["rows"]] == expected_order, ordered

        lower = "2026/11/14 3:4:5,123456789 UTC"
        upper = "14 Nov 2026 03:04:05.123456790 +0000"
        checked = web.command("validate_condition_values", {"kind": "datetime", "op": "ge", "values": [lower, upper]})
        assert checked["valid"] and all(value["valid"] for value in checked["values"]), checked
        assert int(checked["values"][1]["parsedNanos"]) - int(checked["values"][0]["parsedNanos"]) == 1, checked
        condition = {"kind": "and", "children": [
            {"column": column, "op": op, "values": [value], "negated": False}
            for op, value in [("ge", lower), ("lt", upper)]]}
        filtered = web.command("query_project_rows", {"projectId": project_id, "condition": condition,
            "sortKey": column, "sortDirection": "asc", "offset": 0, "limit": 20})
        assert [row["row_index"] for row in filtered["rows"]] == [0, 2], filtered
        for row, index in zip(ordered["rows"], expected_order):
            cell, original_value = row["cells"][column], values[index][0]
            assert cell["length"] == len(original_value), cell
            if cell["truncated"]:
                assert len(cell["text"]) < len(original_value) and original_value.startswith(cell["text"]), cell
            else:
                assert cell["text"] == original_value, cell

        web.drawer("Time analysis")
        web.choose('select[aria-label="Time column"]', column)
        gaps = wait_for(lambda: web.script("return [...document.querySelectorAll('.time-section:first-of-type .span-row')].map(e=>({title:e.title,duration:e.querySelector('.span-measures').textContent.trim()}));"),
                        lambda rows: len(rows) == 3, "flexible source timestamps produce all three time gaps")
        assert all(row["duration"] != "—" for row in gaps), gaps
        assert [row["duration"] for row in gaps[1:]] == ["10m 0.000000001s", "1m"], gaps
        assert all(row["duration"] in row["title"] for row in gaps), gaps
        assert values[5][0] in gaps[1]["title"] and values[6][0] in gaps[1]["title"], gaps
        web.click(web.script("return document.querySelectorAll('.time-section:first-of-type .span-row')[1];"))
        expected_range = {"kind": "and", "children": [
            {"column": column, "op": op, "values": [value], "negated": False}
            for op, value in [("ge", "2026-11-14T03:05:05.123456790Z"),
                              ("le", "2026-11-14T03:15:05.123456791Z")]]}
        web.applied(condition=expected_range)
        web.results(2)
        matched = web.command("query_project_rows", {**web.query(), "offset": 0, "limit": 20})
        assert [row["row_index"] for row in matched["rows"]] == [5, 6], matched
        web.drawer("Time analysis")
        web.choose('select[aria-label="Time column"]', "")
        wait_for(lambda: web.script("return !document.querySelector('.time-panel .time-section');"),
                 bool, "clearing the datetime column removes Time analysis results")
        web.drawer("Timeline")
        before = web.checkpoint()
        web.drawer("Time analysis")
        assert web.script("return document.querySelector('[aria-label=\"Time column\"]').value;") == ""
        assert not any(entry["name"] == "time_analysis" for entry in web.trace(after=before))
        web.close_drawer()
        web.applied(condition=None)
        web.results(len(values))

        web.write('[aria-label="Search rows"]', "record-6")
        web.applied(search="record-6")
        web.results(1)
        web.drawer("Timeline")
        web.choose('select[aria-label="Timeline column"]', column)
        wait_for(lambda: web.script("return Number(document.querySelector('.timeline-chart')?.dataset.inWindow??-1);"),
                 lambda count: count == 1, "one timestamp produces a constant timeline")
        point = web.script("const r=document.querySelector('.timeline-svg').getBoundingClientRect();return {x:Math.round(r.left+1),to:Math.round(r.right-1),y:Math.round(r.top+r.height*.5)};")
        web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "datetime-constant-drag", "parameters": {"pointerType": "mouse"}, "actions": [
            {"type": "pointerMove", "x": point["x"], "y": point["y"], "duration": 0, "origin": "viewport"},
            {"type": "pointerDown", "button": 0},
            {"type": "pointerMove", "x": point["to"], "y": point["y"], "duration": 150, "origin": "viewport"},
            {"type": "pointerUp", "button": 0}]}]})
        instant = values[6][1].removesuffix("Z")
        web.applied(condition={"kind": "and", "children": [
            {"column": column, "op": op, "values": [value], "negated": False}
            for op, value in [("ge", instant), ("le", instant)]]})
        web.results(1)
        web.close_drawer()
        web.named("Clear all filters")
        web.results(len(values))
        assert source.read_bytes() == original
        assert meta["source_sha256"] == hashlib.sha256(original).hexdigest()
        web.screenshot(evidence / "flexible-datetime-display.png")
        report["flexible_datetime"] = {"formats": len(values), "shared_datetime_kind": True,
            "iso_display_exact": True, "raw_cells_unchanged": True, "chronological_source_ids": expected_order,
            "one_nanosecond_range_source_ids": [0, 2], "source_hash_and_bytes_preserved": True,
            "engine_normalized_time_ranges": True, "longest_gap_source_ids": [5, 6], "gap_durations": gaps,
            "constant_timeline_actual_pointer_selection": True, "full_and_truncated_padding_use_engine_keys": True}
    finally:
        web.close_drawer()
        open_project(web, data["name"])
        web.results(data["total"])
        for item in web.saved_projects():
            meta = item["meta"]
            if meta.get("source_file_name") == source.name:
                delete_fixture_project(web, meta["id"], close_tab=True)
        source.unlink(missing_ok=True)
    _verify_custom_datetime_format(web, root)
    report["custom_datetime"] = {"source_preview": True, "unmatched_value": True, "apply_and_reset": True,
                                 "invalid_draft_preserves_samples": True, "token_replaces_selection": True,
                                 "persistence": True, "header_focus_restored": True, "source_bytes_preserved": True}
