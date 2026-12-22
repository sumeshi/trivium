"""Exact raw-cell IOC drafts, application and portable CSV rules."""
from __future__ import annotations

import csv
import json
from pathlib import Path
import uuid

from fixture_cleanup import delete_fixture_project
from checks.workspace.feedback import _settle
from row_navigation import ELEMENT, open_project, wait_for
from runtime import IPC_COMMAND_JS, context_click


def _panel(web) -> None:
    web.drawer("IOC rules")
    wait_for(lambda: web.script("return !!document.querySelector('.ioc-panel');"), bool, "inline IOC panel opens")


def _notice(web, text: str, *, exact: bool = True) -> None:
    wait_for(lambda: web.script("return document.querySelector('.ioc-panel [role=status]')?.textContent;"),
             lambda value: value == text if exact else text in (value or ""), text)


def _apply_checkbox(index: int) -> str:
    return f'.ioc-rule-actions input[type="checkbox"][role="switch"][aria-label="Apply rule {index + 1} on save"]'


def _rule_can_apply(web, index: int) -> bool:
    return web.script("return !!document.querySelector(arguments[0]+':enabled');", _apply_checkbox(index))


def _rule_selected(web, index: int) -> bool:
    return web.script("return !!document.querySelector(arguments[0]+':checked');", _apply_checkbox(index))


def _assert_rule_switch(web, index: int, checked: bool) -> None:
    wait_for(lambda: web.script("""
      const input=document.querySelector(arguments[0]),label=input?.closest('label'),rect=label?.getBoundingClientRect();
      return input?{checked:input.checked,text:label?.innerText.trim(),visible:!!rect&&rect.width>0&&rect.height>0}:null;
    """, _apply_checkbox(index)),
             lambda state: bool(state and state["checked"] is checked and state["text"] == ("On" if checked else "Off") and state["visible"]),
             f"rule {index + 1} has a visible {'On' if checked else 'Off'} apply switch")


def _toggle_rule(web, index: int) -> None:
    target = web.script("return document.querySelector(arguments[0])?.closest('label');", _apply_checkbox(index))
    assert target, f"rule {index + 1} has an apply switch"
    web.script("arguments[0].scrollIntoView({block:'nearest'});", target)
    web.click(target)


def _assert_rule_saved(web, index: int) -> None:
    wait_for(lambda: web.script("""
      const row=document.querySelectorAll('.ioc-row')[arguments[0]],actions=row?.querySelector('.ioc-rule-actions');
      return !!actions&&!actions.querySelector('[aria-label^="Apply rule "]')&&[...actions.querySelectorAll('span')]
        .some(e=>e.textContent.trim()==='Saved'&&!e.closest('button,label,a,[role=button],[role=switch]'));
    """, index), bool, f"saved rule {index + 1} has a noninteractive Saved marker and no Apply control")


def _select_rule(web, index: int) -> None:
    button = web.node(f'.ioc-row [aria-label="Edit rule {index + 1}"]')
    web.script("""
      const button=arguments[0],list=button.closest('.ioc-table');
      const target=button.getBoundingClientRect(),viewport=list.getBoundingClientRect();
      list.scrollTop+=target.top-viewport.top+(target.height-list.clientHeight)/2;
    """, button)
    _settle(web)
    point = wait_for(lambda: web.script("""
      const button=arguments[0],r=button.getBoundingClientRect(),list=button.closest('.ioc-table');
      const bounds=list.getBoundingClientRect();
      const x=Math.floor((Math.max(r.left,bounds.left)+Math.min(r.right,bounds.right))/2);
      const top=Math.max(r.top,bounds.top),bottom=Math.min(r.bottom,bounds.top+list.clientHeight);
      const y=Math.floor(top+(bottom-top)*.75);
      const hit=document.elementFromPoint(x,y);
      return {x,y,hit:button.contains(hit),target:hit?.className,button:r.toJSON(),
              list:bounds.toJSON(),scrollTop:list.scrollTop,scrollHeight:list.scrollHeight};
    """, button), lambda point: point["hit"], f"rule {index + 1} is reachable within the rule list", timeout=6)
    web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "native-mouse",
        "parameters": {"pointerType": "mouse"}, "actions": [
            {"type": "pointerMove", "x": point["x"], "y": point["y"], "duration": 0, "origin": "viewport"},
            {"type": "pointerDown", "button": 0}, {"type": "pointerUp", "button": 0}]}]})
    wait_for(lambda: web.script("return !!document.querySelector(arguments[0]);",
                               f'.ioc-editor [aria-label="Rule tag {index + 1}"]'),
             bool, f"rule {index + 1} is selected in the shared editor")


def _editor_layout(web) -> dict:
    _settle(web)
    return web.script("""
      const editor=document.querySelector('.ioc-editor'),list=document.querySelector('.ioc-table'),
        status=editor.querySelector('.ioc-editor-status').getBoundingClientRect(),
        field=editor.querySelector('.ioc-cell-value,.ioc-query textarea'),e=editor.getBoundingClientRect(),f=field.getBoundingClientRect();
      return {top:e.top,height:e.height,left:f.left,width:f.width,listTop:list.getBoundingClientRect().top,
        statusHeight:status.height,overflow:editor.scrollWidth>editor.clientWidth};
    """)


def _assert_editor_layout(baseline: dict, observed: dict) -> None:
    measurements = ("top", "height", "left", "width", "listTop", "statusHeight")
    differences = [f"{name} {baseline[name]:.2f}→{observed[name]:.2f}"
                   for name in measurements if abs(baseline[name] - observed[name]) > 1]
    if observed["overflow"]:
        differences.append("horizontal overflow")
    if differences:
        message = "IOC editor geometry changed: " + ", ".join(differences)
        print(f"::error title=IOC editor layout::{message}", flush=True)
        raise AssertionError(message)


def _verify_severity_keyboard(web) -> None:
    selector = ".ioc-editor .flag-select-trigger"
    web.script("document.querySelector(arguments[0]).focus({preventScroll:true});", selector)

    def check(value: str, focus: str, expanded: bool) -> None:
        wait_for(lambda: web.script("""
          const active=document.activeElement, trigger=document.querySelector(arguments[0]);
          return {value:trigger?.closest('.flag-select').dataset.flag, expanded:!!document.querySelector('.flag-select-menu'),
            focus:active===trigger?'trigger':active.querySelector('.flag-label')?.textContent??active.getAttribute('aria-label')};
        """, selector), lambda state: state == {"value": value, "focus": focus, "expanded": expanded},
            f"severity value is {value} and focus is on {focus}")

    web.press("\ue007")  # Enter opens the selected severity.
    check("critical", "Critical", True)
    web.press("\ue015")  # ArrowDown previews the next option without editing the rule.
    check("critical", "Suspicious", True)
    web.press("\ue00c")
    check("critical", "trigger", False)
    web.press("\ue015")
    check("critical", "Critical", True)
    web.press("\ue010")
    check("critical", "Safe", True)
    web.press("\ue00d")  # Space commits the focused option.
    check("safe", "trigger", False)
    web.press("\ue007")
    check("safe", "Safe", True)
    web.press("\ue004")
    check("safe", "Rule tag 1", False)
    web.script("document.querySelector(arguments[0]).focus({preventScroll:true});", selector)
    web.press("\ue007")
    check("safe", "Safe", True)
    web.press("\ue004", modifier="shift")
    check("safe", "Export IOC rules", False)
    web.script("document.querySelector(arguments[0]).focus({preventScroll:true});", selector)
    web.press("\ue007")
    check("safe", "Safe", True)
    web.press("\ue011")
    check("safe", "Critical", True)
    web.press("\ue007")
    check("critical", "trigger", False)


def _verify_mixed_rule_roundtrip(web, owner: str, raw: str, ids: dict, original: list[dict],
                                root: Path, picker) -> dict:
    def check_refresh(start: int) -> None:
        web.refreshed(start)
        queries = [item for item in web.trace(after=start) if item["name"] == "query_project_rows"]
        assert len(queries) == 1, "Each IOC write should reload this single page once"

    query = "cohort:keep -source_id:r1"
    cell_tag, query_tag = 'z-cell,"証拠"', 'query,"調査"'
    _select_rule(web, 0)
    web.write('[aria-label="Rule tag 1"]', cell_tag)
    web.click(web.node(".ioc-editor .flag-select-trigger"))
    web.click(web.node(".flag-select-menu .flag-option.flag-suspicious"))
    web.named("Add rule", ".ioc-panel")
    web.write('[aria-label="Rule tag 2"]', query_tag)
    web.write('[aria-label="Rule query 2"]', query)
    start = web.checkpoint()
    web.named("Save & apply", ".ioc-panel")
    _notice(web, "2 rows annotated.", exact=False)
    expected = [
        {"flag": "suspicious", "tag": cell_tag, "query": "", "cell": {"column": ids["message"], "value": raw}},
        {"flag": "critical", "tag": query_tag, "query": query},
    ]
    pending = [{**entry, "pendingApply": True} for entry in expected]
    saved = lambda: web.command("load_project", {"projectId": owner}, request=True)["iocs"]
    rows = lambda: web.command("query_project_rows", {"projectId": owner, "offset": 0, "limit": 10})["rows"]
    assert saved() == [pending[0], expected[1]], "Editing a pending import keeps it eligible without applying it"
    _assert_rule_switch(web, 0, False)
    _assert_rule_saved(web, 1)
    updates = [item for item in web.trace(after=start) if item["name"] == "bulk_update"]
    assert len(updates) == 1 and updates[0]["request"]["search"] == query, "Only the new rule applies on save"
    check_refresh(start)
    applied = rows()
    assert [row["flag"] for row in applied] == ["critical", "", "critical", ""], applied
    assert applied[1] == original[1] and applied[3] == original[3]
    start = web.checkpoint()
    web.named("Undo", ".ioc-footer")
    _notice(web, "2 rows restored.")
    check_refresh(start)
    assert rows() == original
    export_path = root / "mixed-query-cell-iocs.csv"
    picker(web, export_path, output_kind="iocs", project_id=owner)
    web.named("Export IOC rules", ".ioc-panel")
    _notice(web, "Rules exported.")
    exported = export_path.read_bytes()
    with export_path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == ["flag", "tag", "query", "column", "value"]
        assert list(reader) == [
            {"flag": "suspicious", "tag": cell_tag, "query": "", "column": "message", "value": raw},
            {"flag": "critical", "tag": query_tag, "query": query, "column": "", "value": ""},
        ], "The mixed CSV preserves each rule kind and exact quoted, multiline Unicode content"

    # Make the saved set genuinely different before restoring it. Importing
    # the same file over unchanged definitions would miss a broken restore.
    _select_rule(web, 0)
    web.write('[aria-label="Rule value 1"]', "replaced source value")
    _select_rule(web, 1)
    web.write('[aria-label="Rule query 2"]', "cohort:hide")
    web.named("Save rules", ".ioc-panel")
    _notice(web, "Rules saved.")
    assert saved() != expected
    assert saved()[0]["cell"]["value"] == "replaced source value" and saved()[1]["query"] == "cohort:hide"
    assert rows() == original, "Editing existing rules does not apply annotations"
    picker(web, export_path)
    web.named("Import IOC rules", ".ioc-panel")
    _notice(web, "Rules imported.")
    assert saved() == pending
    visible_query = web.query()
    web.close_drawer()
    web.named("Workspace options")
    web.named("Reload saved project", ".workspace-options")
    web.results(1)
    _panel(web)
    assert saved() == pending and web.query() == visible_query
    assert web.script("return document.querySelectorAll('.ioc-row').length;") == 2
    assert not _rule_selected(web, 0) and not _rule_selected(web, 1), "Import does not select a rule to apply"
    _assert_rule_switch(web, 0, False)
    _assert_rule_switch(web, 1, False)
    _toggle_rule(web, 0)
    assert _rule_selected(web, 0) and not _rule_selected(web, 1)
    _assert_rule_switch(web, 0, True)
    _assert_rule_switch(web, 1, False)
    _toggle_rule(web, 1)
    assert not _rule_selected(web, 0) and _rule_selected(web, 1), "Only one rule may apply on save"
    _assert_rule_switch(web, 0, False)
    _assert_rule_switch(web, 1, True)
    for index, entry in enumerate(expected):
        _select_rule(web, index)
        assert web.script("return document.querySelector('.ioc-editor .flag-select').dataset.flag;") == entry["flag"]
        assert web.script("return document.querySelector(arguments[0]).value;", f'[aria-label="Rule tag {index + 1}"]') == entry["tag"]
        if entry.get("cell"):
            assert web.script("return document.querySelector(arguments[0]).value;", f'[aria-label="Rule value {index + 1}"]') == raw
            assert web.script("return document.querySelector(arguments[0]).value;", f'[aria-label="Rule column {index + 1}"]') == ids["message"]
        else:
            assert web.script("return document.querySelector(arguments[0]).value;", f'[aria-label="Rule query {index + 1}"]') == query
        assert _rule_can_apply(web, index), "Imported rules remain pending across a reload"
        _toggle_rule(web, index)
        assert _rule_selected(web, index)
        _assert_rule_switch(web, index, True)
        before = web.checkpoint()
        web.named("Save & apply", ".ioc-panel")
        _notice(web, "2 rows annotated.", exact=False)
        updates = [item for item in web.trace(after=before) if item["name"] == "bulk_update"]
        assert len(updates) == 1 and updates[0]["request"]["flag"] == entry["flag"]
        assert updates[0]["request"]["add_tags"] == [entry["tag"]]
        assert updates[0]["request"]["search"] == entry["query"]
        assert updates[0]["request"]["condition"] == ({"column": ids["message"], "op": "eq", "values": [raw], "negated": False} if entry.get("cell") else None)
        affected = [0, 3] if entry.get("cell") else [0, 2]
        rows = web.command("query_project_rows", {"projectId": owner, "offset": 0, "limit": 10})["rows"]
        for row_index, row in enumerate(rows):
            if row_index not in affected:
                assert row == original[row_index]
                continue
            assert row["flag"] == entry["flag"] and row["tags"] == original[row_index]["tags"] + [entry["tag"]]
            assert row["memo"] == original[row_index]["memo"] and row["bookmarked"] == original[row_index]["bookmarked"]
        assert web.query() == visible_query, "Restored IOC rules keep their own all-row scope"
        _assert_rule_saved(web, index)
        web.named("Undo", ".ioc-footer")
        _notice(web, "2 rows restored.")
        assert web.command("query_project_rows", {"projectId": owner, "offset": 0, "limit": 10})["rows"] == original
        _assert_rule_saved(web, index)
    assert saved() == expected and export_path.read_bytes() == exported
    return {"mixed_query_and_cell_rules": True, "special_characters_preserved": True,
            "replaced_saved_definitions_restored": True, "gui_reload_fields_verified": True,
            "restored_cell_source_rows": [0, 3], "restored_query_source_rows": [0, 2],
            "only_new_rule_applies_on_save": True, "both_restored_rules_apply_and_undo": True}


def _context(web, column: str) -> None:
    _settle(web)
    target = web.node(f'.data-row[data-row-index="0"] [data-column-id="{column}"]')
    point = web.script("const e=arguments[0],r=e.getBoundingClientRect(),v=document.querySelector('.virtual-viewport').getBoundingClientRect(),x=Math.round((Math.max(r.left,v.left)+Math.min(r.right,v.right))/2),y=Math.round((r.top+r.bottom)/2),hit=document.elementFromPoint(x,y);return {x,y,hit:e.contains(hit),target:hit?.outerHTML.slice(0,200)};", target)
    assert point.pop("hit"), point
    point.pop("target")
    context_click(web, point)
    wait_for(lambda: web.script("return !!document.querySelector('.cell-context-menu');"), bool, "trusted cell context menu opens")


def verify_compact_ioc_list(web, owner: str, root: Path, evidence: Path, report: dict, picker) -> None:
    saved = web.command("load_project", {"projectId": owner}, request=True)["iocs"]
    before = web.command("query_project_rows", {"projectId": owner, "offset": 0, "limit": 10})["rows"]
    source = root / "compact-ioc-list.csv"
    intended = [{"flag": flag, "tag": f"review-{index + 1}", "query": f"score:{index + 1}"}
                for index, flag in enumerate(["safe", "suspicious", "critical"] * 12)]
    with source.open("w", encoding="utf-8", newline="") as handle:
        out = csv.writer(handle)
        out.writerow(["flag", "tag", "query", "column", "value"])
        out.writerows((entry["flag"], entry["tag"], entry["query"], "", "") for entry in intended)
    picker(web, source)
    web.named("Import IOC rules", ".ioc-panel")
    _notice(web, "Rules imported.")
    canonical = web.command("load_project", {"projectId": owner}, request=True)["iocs"]
    fields = lambda entries: sorted((entry["flag"], entry["tag"], entry["query"]) for entry in entries)
    assert fields(canonical) == fields(intended), "Import must preserve every rule even when its canonical order changes"
    layout = web.script("""
      const panel=document.querySelector('.ioc-panel'),editor=panel.querySelector('.ioc-editor'),list=panel.querySelector('.ioc-table'),
        rows=[...list.querySelectorAll('.ioc-row')],e=editor.getBoundingClientRect(),l=list.getBoundingClientRect();
      return {rows:rows.length,editors:panel.querySelectorAll('.ioc-editor').length,
        rowHeights:rows.map(row=>row.getBoundingClientRect().height),listHeight:l.height,editorHeight:e.height,
        listOverflow:getComputedStyle(list).overflowY,scrollable:list.scrollHeight>list.clientHeight,
        editorFraction:e.height/(e.height+l.height),listEditorInputs:list.querySelectorAll('input:not([type=checkbox]),textarea,select').length,
        rowsWithApplySwitch:rows.filter(row=>row.querySelectorAll('input[type=checkbox][role=switch][aria-label^="Apply rule "]').length===1).length,
        applyStates:rows.map(row=>{const input=row.querySelector('input[role=switch]');return {checked:input?.checked,text:input?.closest('label')?.innerText.trim()};}),
        flags:rows.map(row=>row.querySelector('.ioc-list-flag').dataset.flag),
        queries:rows.map(row=>row.querySelector('.ioc-rule-text').textContent.trim())};
    """)
    assert layout["rows"] == 36 and layout["editors"] == 1 and layout["listEditorInputs"] == 0, layout
    assert layout["rowsWithApplySwitch"] == layout["rows"], layout
    assert all(state == {"checked": False, "text": "Off"} for state in layout["applyStates"]), layout
    assert layout["scrollable"] and layout["listOverflow"] in ["auto", "scroll"], layout
    assert .1 <= layout["editorFraction"] <= .5 and max(layout["rowHeights"]) <= 64, layout
    assert layout["flags"] == [entry["flag"] for entry in canonical], layout
    assert layout["queries"] == [entry["query"] for entry in canonical], layout
    _select_rule(web, 35)
    assert web.script("return document.querySelector('[aria-label=\"Rule query 36\"]').value;") == canonical[-1]["query"]
    web.write('[aria-label="Rule tag 36"]', "edited without saving")
    _select_rule(web, 0)
    assert web.script("return document.querySelector('[aria-label=\"Rule query 1\"]').value;") == canonical[0]["query"]
    _select_rule(web, 35)
    assert web.script("return document.querySelector('[aria-label=\"Rule tag 36\"]').value;") == "edited without saving"
    assert web.script("return document.querySelector('.ioc-table').scrollTop;") > 0
    _settle(web)
    web.screenshot(evidence / "ioc-compact-many-rules.png")
    web.named("Discard", ".ioc-panel")
    assert web.script("return document.querySelectorAll('.ioc-row').length;") == 36
    _select_rule(web, 35)
    assert web.script("return document.querySelector('[aria-label=\"Rule tag 36\"]').value;") == canonical[-1]["tag"]
    assert web.command("load_project", {"projectId": owner}, request=True)["iocs"] == canonical
    assert web.command("query_project_rows", {"projectId": owner, "offset": 0, "limit": 10})["rows"] == before
    web.command("save_iocs", {"projectId": owner, "entries": saved, "expected": canonical})
    web.close_drawer()
    web.named("Workspace options")
    web.named("Reload saved project", ".workspace-options")
    web.results(1)
    _panel(web)
    assert web.script("return document.querySelectorAll('.ioc-row').length;") == len(saved)
    report["compact_ioc_list"] = {**layout, "draft_survives_rule_switch": True,
        "discard_restores_definitions": True, "annotations_unchanged": True}


def verify_ioc_line_endings(web, root: Path, return_to: str, report: dict) -> None:
    source = root / f"ioc-line-endings-{uuid.uuid4().hex[:8]}.jsonl"
    original, expected, decoy = "first\r\nsecond", "first\r\nsecondx", "first\nsecondx"
    source.write_text("".join(json.dumps({"message": text}) + "\n" for text in [expected, decoy, original]))
    owner = web.command("create_project", {"path": str(source)})["meta"]
    project_id, column = owner["id"], owner["columns"][0]["id"]
    rule = {"flag": "critical", "tag": original, "query": "", "cell": {"column": column, "value": original}}
    web.command("save_iocs", {"projectId": project_id, "entries": [{**rule, "pendingApply": True}], "expected": []})
    web.close_drawer()
    open_project(web, owner["name"])
    web.results(3)
    try:
        _panel(web)
        _select_rule(web, 0)
        for name in ("tag", "value"):
            field = web.node(f'textarea[aria-label="Rule {name} 1"]')
            web.click(field)
            web.script("arguments[0].setSelectionRange(5, 6);", field)
            if name == "value":
                web.press("x", modifier="ctrl")
                web.press("\ue003")
                assert web.script("return arguments[0].value;", field) == "firssecond"
                web.press("z", count=2, modifier="ctrl")
                assert web.script("return arguments[0].value;", field) == "first\nsecond"
                for value in ("firstsecond", "firssecond"):
                    assert web.script("return document.execCommand('redo');")
                    assert web.script("return arguments[0].value;", field) == value
                web.press("z", modifier="ctrl")
            else:
                web.press("\ue003")
            assert web.script("return arguments[0].value;", field) == "firstsecond"
            assert web.script("return document.execCommand('undo');")
            web.script("const input=arguments[0];input.setSelectionRange(input.value.length,input.value.length);", field)
            web.request("POST", web.route(f"element/{field[ELEMENT]}/value"), {"text": "x"})
        tag = web.node('textarea[aria-label="Rule tag 1"]')
        web.click(tag)
        web.click(field)
        web.press("z", modifier="ctrl")
        assert web.script("return document.execCommand('redo');")
        web.click(tag)
        web.press("z", modifier="ctrl")
        assert web.script("return [arguments[0].value, arguments[1].value];", tag, field) == [
            "first\nsecond", "first\nsecondx"]
        web.press("y", modifier="ctrl")
        _toggle_rule(web, 0)
        web.named("Save & apply", ".ioc-panel")
        _notice(web, "1 row annotated.", exact=False)
        saved = web.command("load_project", {"projectId": project_id}, request=True)["iocs"]
        assert saved == [{**rule, "tag": expected, "cell": {"column": column, "value": expected}}], saved
        rows = web.command("query_project_rows", {"projectId": project_id, "limit": 10})["rows"]
        assert [row["flag"] for row in rows] == ["critical", "", ""], rows
        assert rows[0]["tags"] == [expected], rows[0]
        report["ioc_line_endings"] = {"preserved_after_edit": True, "lf_control_unannotated": True}
    finally:
        discard = web.script("return [...document.querySelectorAll('.ioc-footer button')].some(e=>e.textContent.trim()==='Discard'&&!e.disabled);")
        if discard:
            web.named("Discard", ".ioc-panel")
        web.close_drawer()
        web.tab(return_to)
        web.named(f"Close {source.name}")
        delete_fixture_project(web, project_id)


def verify_cell_iocs(web, data, root: Path, evidence: Path, report: dict, picker) -> None:
    raw = '  -literal:field | "quoted", C:\\Temp\\証拠\n' + "raw-evidence-" * 500 + "  "
    source = root / f"cell-ioc-{uuid.uuid4().hex[:8]}.csv"
    with source.open("w", encoding="utf-8", newline="") as handle:
        out = csv.writer(handle)
        out.writerow(["source_id", "message", "other", "cohort"])
        out.writerows([["r0", raw, "decoy", "keep"], ["r1", raw + " suffix", "decoy", "keep"],
                       ["r2", "ordinary", raw, "keep"], ["r3", raw, "decoy", "hide"]])
    case = web.command("create_project", {"path": str(source)})
    owner = case["meta"]["id"]
    ids = {column["source"]: column["id"] for column in case["meta"]["columns"]}
    rows = lambda: web.command("query_project_rows", {"projectId": owner, "offset": 0, "limit": 10})["rows"]
    saved_rules = lambda: web.command("load_project", {"projectId": owner}, request=True)["iocs"]
    selected = lambda: web.script("return [...document.querySelectorAll('.data-row input[aria-label^=\"Select row \"]:checked')].map(e=>e.getAttribute('aria-label'));")
    web.command("update_flag", {"projectId": owner, "row_index": 0, "flag": "safe", "memo": "<CommandLine>human note</CommandLine>", "tags": ["manual"], "bookmarked": True})
    try:
        web.close_drawer()
        open_project(web, case["meta"]["name"])
        web.results(4)
        original = rows()
        assert original[0]["cells"][ids["message"]]["truncated"], "The source action must resolve a truncated preview"
        web.write('[aria-label="Search rows"]', "cohort:keep")
        web.applied(search="cohort:keep")
        web.results(3)
        _context(web, ids["source_id"])
        web.named("Filter in", '[aria-label="Cell actions"]')
        web.results(1)
        web.click(web.node('.data-row input[aria-label="Select row 1"]'))
        query, selection = web.query(), selected()
        checkpoint = web.checkpoint()
        _context(web, ids["message"])
        web.named("Create IOC rule…", '[aria-label="Cell actions"]')
        wait_for(lambda: web.script("return document.querySelector('[aria-label=\"Rule value 1\"]')?.value;"),
                 lambda value: value == raw, "cell action resolves the complete original spelling")
        _verify_severity_keyboard(web)
        assert web.script("return document.querySelector('.ioc-editor .flag-select').dataset.flag;") == "critical"
        assert web.script("return document.querySelector('[aria-label=\"Rule column 1\"]').value;") == ids["message"]
        assert any(e["name"] == "get_cell" and e["request"].get("columnId") == ids["message"] for e in web.trace(after=checkpoint))
        assert saved_rules() == [] and rows() == original, "Creating a draft neither saves rules nor annotates"
        _assert_rule_switch(web, 0, True)
        _toggle_rule(web, 0)
        _assert_rule_switch(web, 0, False)
        assert web.script("return [...document.querySelectorAll('.ioc-footer button')].some(e=>e.textContent.trim()==='Save rules'&&!e.disabled);"), "An Off draft saves without applying"
        _toggle_rule(web, 0)
        _assert_rule_switch(web, 0, True)
        assert web.script("return [...document.querySelectorAll('.ioc-footer button')].some(e=>e.textContent.trim()==='Save & apply'&&!e.disabled);"), "An On draft saves and applies"
        cell_layout = _editor_layout(web)
        assert web.script("return [...document.querySelectorAll('.ioc-controls button')].find(button=>button.getAttribute('aria-label')==='Add rule')?.disabled;"), "A second new rule cannot replace an unsaved draft"
        web.write('[aria-label="Rule tag 1"]', "cell-review")
        web.close_drawer()
        _panel(web)
        assert web.script("return document.querySelector('[aria-label=\"Rule value 1\"]').value;") == raw, "Hiding the panel preserves its draft"
        web.close_drawer()
        web.named(f"Close {source.name}")
        wait_for(lambda: web.view().get("toast", ""), lambda text: "Save or discard your IOC rules" in text, "dirty IOC blocks closing its tab")
        assert web.state()["active"] == f"project-tab-{owner}"
        checkpoint = web.checkpoint()
        web.named("Workspace options")
        web.named("Reload saved project", ".workspace-options")
        wait_for(lambda: web.view().get("toast", ""), lambda text: "Save or discard your IOC rules" in text, "dirty IOC blocks reload")
        assert not any(e["name"] == "load_project" for e in web.trace(after=checkpoint))
        _panel(web)
        web.screenshot(evidence / "ioc-cell-draft-panel.png")
        checkpoint = web.checkpoint()
        web.named("Save & apply", ".ioc-panel")
        _notice(web, "2 rows annotated.", exact=False)
        expected = [{"flag": "critical", "tag": "cell-review", "query": "", "cell": {"column": ids["message"], "value": raw}}]
        assert saved_rules() == expected
        operations = [e for e in web.trace(after=checkpoint) if e["name"] in {"save_iocs", "bulk_preview", "bulk_update"}]
        assert [e["name"] for e in operations] == ["save_iocs", "bulk_preview", "bulk_update", "save_iocs"], operations
        assert all(e["request"]["search"] == "" and e["request"]["condition"] == {"column": ids["message"], "op": "eq", "values": [raw], "negated": False} for e in operations[1:3])
        applied = rows()
        assert [row["flag"] for row in applied] == ["critical", "", "", "critical"], "Match exact values in the selected column across all source rows"
        assert applied[0]["memo"] == original[0]["memo"] and applied[0]["tags"] == ["manual", "cell-review"] and applied[0]["bookmarked"]
        wait_for(selected, lambda value: value == selection, "saving and applying a rule preserves selection")
        assert web.query() == query, "Saving and applying a rule preserves the active filters"
        _assert_rule_saved(web, 0)
        web.named("Undo", ".ioc-footer")
        _notice(web, "2 rows restored.")
        assert rows() == original
        _assert_rule_saved(web, 0)
        web.named("Add rule", ".ioc-panel")
        wait_for(lambda: web.script("return !!document.querySelector('.ioc-query textarea');"), bool,
                 "adding a query rule selects the shared editor")
        query_layout = _editor_layout(web)
        _assert_editor_layout(cell_layout, query_layout)
        _select_rule(web, 0)
        assert web.script("return document.querySelector('[aria-label=\"Rule value 1\"]').value;") == raw
        saved_layout = _editor_layout(web)
        _assert_editor_layout(cell_layout, saved_layout)
        web.named("Discard", ".ioc-panel")
        web.screenshot(evidence / "ioc-cell-inline-panel.png")
        exported = root / "exact-cell-iocs.csv"
        picker(web, exported, output_kind="iocs", project_id=owner)
        web.named("Export IOC rules", ".ioc-panel")
        _notice(web, "Rules exported.")
        with exported.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            assert reader.fieldnames == ["flag", "tag", "query", "column", "value"]
            records = list(reader)
        assert len(records) == 1 and records[0]["value"] == raw and records[0]["column"] == "message" and records[0]["query"] == ""
        web.write('[aria-label="Rule value 1"]', "temporary unsaved edit")
        web.script("""
          const previous=window.fetch;
          const state=window.__iocImportDecision={answer:'Keep changes',messages:[],restore:()=>{window.fetch=previous;}};
          window.fetch=(input,options,...rest)=>{
        """ + IPC_COMMAND_JS + """
            if(name==='plugin:dialog|message'){
              const args=JSON.parse(typeof options.body==='string'?options.body:new TextDecoder().decode(options.body));
              if(args.title==='Replace IOC rules?'){
                state.messages.push(args.message);
                return Promise.resolve(new Response(JSON.stringify(state.answer),
                  {headers:{'Tauri-Response':'ok','Content-Type':'application/json'}}));
              }
            }
            return previous.call(window,input,options,...rest);
          };
        """)
        try:
            start = web.checkpoint()
            picker(web, exported)
            web.named("Import IOC rules", ".ioc-panel")
            wait_for(lambda: web.script("""
              const button=document.querySelector('[aria-label="Import IOC rules"]');
              return window.__iocImportDecision.messages.length===1&&button&&!button.disabled;
            """), bool, "keeping unsaved rules cancels the replacement")
            assert not any(entry["name"] == "import_iocs" for entry in web.trace(after=start))
            assert web.script("return document.querySelector('[aria-label=\"Rule value 1\"]').value;") == "temporary unsaved edit"
            assert saved_rules() == expected
            web.script("window.__iocImportDecision.answer='Replace rules';")
            picker(web, exported)
            web.named("Import IOC rules", ".ioc-panel")
            _notice(web, "Rules imported.")
            messages = web.script("return window.__iocImportDecision.messages;")
            assert len(messages) == 2 and all("unsaved IOC rule changes" in message for message in messages)
        finally:
            web.script("window.__iocImportDecision.restore();delete window.__iocImportDecision;")
        pending = [{**expected[0], "pendingApply": True}]
        assert saved_rules() == pending and rows() == original
        assert web.script("return document.querySelector('[aria-label=\"Rule value 1\"]').value;") == raw
        web.close_drawer()
        web.click(web.node(f'.data-row[data-row-index="0"] [data-column-id="{ids["source_id"]}"]'))
        _settle(web)
        web.tap(web.node('.row-detail-dialog [aria-label="Create IOC rule for source_id"]'))
        wait_for(lambda: web.script("return document.querySelector('[aria-label=\"Rule value 2\"]')?.value;"), lambda value: value == "r0", "row detail creates a second Critical cell draft")
        assert not web.script("return !!document.querySelector('.row-detail-dialog');")
        assert web.script("return document.querySelector('.ioc-editor .flag-select').dataset.flag;") == "critical"
        assert web.script("return document.querySelectorAll('.ioc-row .ioc-list-flag')[1].dataset.flag;") == "critical"
        web.named("Discard", ".ioc-panel")
        assert web.script("return document.querySelectorAll('.ioc-row').length;") == 1
        assert saved_rules() == pending and rows() == original
        roundtrip = _verify_mixed_rule_roundtrip(web, owner, raw, ids, original, root, picker)
        report["cell_iocs"] = {"full_raw_value_characters": len(raw), "truncated_preview_resolved": True,
            "critical_draft_only": True, "save_applies_cell_rule": True,
            "save_keeps_query_and_selection": True, "exact_column_matching_rows": [0, 3],
            "manual_annotations_preserved": True, "undo_restores_original": True, "extended_csv_roundtrip": True,
            "hidden_draft_retained": True, "dirty_close_and_reload_blocked": True, "row_detail_flag_action": True}
        report["cell_iocs"]["mixed_rule_saved_csv_roundtrip"] = roundtrip
        report["cell_iocs"]["editor_geometry_stable_when_adding_and_switching_rules"] = True
        verify_ioc_line_endings(web, root, owner, report)
    except Exception:
        web.screenshot(evidence / "cell-ioc-failure.png")
        raise
    finally:
        if web.script("return !!document.querySelector('.row-detail-dialog');"):
            web.named("Close", ".row-detail-dialog")
        _panel(web)
        if web.script("return ![...document.querySelectorAll('.ioc-footer button')].find(e=>e.textContent.trim()==='Discard').disabled;"):
            web.named("Discard", ".ioc-panel")
        web.close_drawer()
        web.tab(data["id"])
        web.results(data["total"])
        web.named(f"Close {source.name}")
        delete_fixture_project(web, owner)
