"""Preset portability and IOC annotation through the real bulk engine."""
from __future__ import annotations

import json
import csv
from contextlib import closing
from pathlib import Path
import sqlite3
import uuid

from checks.table.column_presentation import _focus_resize, _order, _reorder, _width
from checks.workspace.feedback import _settle
from fixture_cleanup import delete_fixture_project, wait_for_tab_closed
from native_file_picker import approve_test_input, approve_test_output
from row_navigation import open_project, wait_for
from runtime import IPC_COMMAND_JS
from checks.analysis.preset_state import verify_preset_state, verify_preset_filter_snapshot
from checks.annotations.cell_ioc import _assert_rule_saved, _assert_rule_switch, _notice, _rule_can_apply, _rule_selected, _select_rule, _toggle_rule, verify_cell_iocs, verify_compact_ioc_list
from checks.workspace.storage_responsiveness import _case_database


def _picker(web, path: Path, *, output_kind: str | None = None, project_id: str | None = None,
            answer: str = "Replace rules", input_kind: str = "preset") -> None:
    if output_kind:
        chosen = approve_test_output(web, path, output_kind, project_id)
        command = "choose_save_destination"
    else:
        chosen = approve_test_input(web, path, input_kind)
        command = "choose_import_files"
    web.script("Object.assign(window.__presetIocPicker,{path:arguments[0],command:arguments[1],answer:arguments[2],messages:[]});",
               str(chosen), command, answer)


def _open_iocs(web) -> None:
    web.drawer("IOC rules")
    wait_for(lambda: web.script("return !!document.querySelector('.ioc-panel');"), bool, "IOC editor opens")


def _rows(web, project_id: str) -> list[dict]:
    return web.command("query_project_rows", {"projectId": project_id, "offset": 0, "limit": 10})["rows"]


def _load_preset(web, source: Path) -> None:
    _picker(web, source)
    web.named("Load preset file", "#analysis-drawer")
    web.named("Apply", ".preset-panel")
    wait_for(lambda: web.script("return document.querySelector('#analysis-drawer').textContent;"),
             lambda text: "Preset applied." in text, "preset application completes")
    _settle(web)


def _invalid_ioc_flags(web, data, case: dict, source: Path, root: Path, original: list[dict]) -> dict:
    project_id = case["meta"]["id"]
    saved = web.command("load_project", {"projectId": project_id}, request=True)["iocs"]
    invalid = root / "invalid-ioc.csv"
    invalid.write_bytes(b"flag,tag,query,column,value\r\nsafe,valid,message:clear,,\r\ncritcal,bad,message:beacon,,\r\n")
    _picker(web, invalid, input_kind="iocs")
    web.named("Import IOC rules", ".ioc-panel")
    csv_error = wait_for(lambda: web.script("return document.querySelector('.ioc-panel [role=alert]')?.textContent??'';"),
             lambda text: "line 3" in text and "critcal" in text, "invalid IOC import reports the CSV line and original flag")
    assert web.command("load_project", {"projectId": project_id}, request=True)["iocs"] == saved
    assert web.script("return document.querySelectorAll('.ioc-row').length;") == 1
    assert _rows(web, project_id) == original
    web.close_drawer()

    # Seed a malformed saved definition in this test's isolated case.
    # Reopening must preserve it for correction rather than choosing Safe.
    web.tab(data["id"])
    web.named(f"Close {source.name}")
    wait_for_tab_closed(web, project_id)
    invalid_saved = [*saved, {"flag": "critcal", "tag": "invalid", "query": "message:clear"}]
    with closing(sqlite3.connect(_case_database(root, project_id))) as database, database:
        database.execute("UPDATE settings SET value=? WHERE key='iocs'", (json.dumps(invalid_saved).encode(),))
    open_project(web, case["meta"]["name"])
    web.results(1)  # The previously saved text search remains active.
    _open_iocs(web)
    flags = web.script("return [...document.querySelectorAll('.ioc-row .ioc-list-flag')].map(e=>({flag:e.dataset.flag,label:e.getAttribute('aria-label')??'',title:e.title}));")
    assert flags[0]["flag"] == "critical" and "Critical" in flags[0]["label"], flags
    assert flags[1]["flag"] == "critcal" and "Invalid" in flags[1]["label"] and "critcal" in flags[1]["title"], flags
    assert _rule_can_apply(web, 0), "The previously imported rule is still pending"
    _assert_rule_switch(web, 0, False)
    _assert_rule_saved(web, 1)
    _select_rule(web, 1)
    web.write('[aria-label="Rule tag 2"]', "needs correction")
    web.named("Save rules", ".ioc-panel")
    wait_for(lambda: web.script("return document.querySelector('.ioc-panel [role=alert]')?.textContent??'';"),
             lambda text: "rule 2" in text and "critcal" in text, "invalid stored flags require an explicit correction before saving")
    assert web.command("load_project", {"projectId": project_id}, request=True)["iocs"] == invalid_saved
    assert _rows(web, project_id) == original

    # Correcting the invalid definition keeps the valid definition intact.
    web.click(web.node(".ioc-editor .flag-select-trigger"))
    web.click(web.node(".flag-select-menu .flag-option.flag-suspicious"))
    web.named("Save rules", ".ioc-panel")
    wait_for(lambda: web.script("return document.querySelector('.ioc-panel [role=status]')?.textContent;"), lambda text: text == "Rules saved.", "corrected IOC rules save")
    corrected = web.command("load_project", {"projectId": project_id}, request=True)["iocs"]
    assert sorted(rule["flag"] for rule in corrected) == ["critical", "suspicious"], corrected
    assert _rows(web, project_id) == original
    return {"project_id": project_id, "csv_path": str(invalid),
            "csv_error_line": 3, "csv_error": csv_error, "rejected_import_preserves_rules": True,
            "invalid_stored_visible": True, "invalid_stored_rule_has_no_apply_control": True,
            "explicit_correction_preserves_valid_rules": True, "annotations_unchanged": True}


def _layout_presets(web, project_id: str, ids: dict[str, str], plain_path: Path, root: Path) -> dict:
    web.close_drawer()
    original_query = web.query()
    defaults = {column: _width(web, column)["header"] for column in ids.values()}
    source_order = [ids[name] for name in ["host", "message", "score"]]
    custom_order = [ids[name] for name in ["score", "host", "message"]]
    _reorder(web, ids["score"], ids["host"], custom_order)
    _focus_resize(web, ids["host"])
    web.press("\ue014", 2)
    custom_width = defaults[ids["host"]] + 20
    wait_for(lambda: _width(web, ids["host"]),
             lambda widths: all(abs(width - custom_width) <= 1 for width in widths.values()),
             "custom width affects both header and data cells")
    assert _order(web) == custom_order, _order(web)
    web.drawer("Presets")
    changed_path = root / "changed-layout-preset.json"
    _picker(web, changed_path, output_kind="preset", project_id=project_id)
    web.named("Save preset file", "#analysis-drawer")
    wait_for(changed_path.exists, bool, "the custom-layout preset is written")
    saved = json.loads(changed_path.read_text(encoding="utf-8"))
    assert saved["columnOrder"] == custom_order, saved
    assert saved["columnWidths"] == {ids["host"]: custom_width}, saved

    web.close_drawer()
    _reorder(web, ids["score"], ids["message"], source_order, after=True)
    _focus_resize(web, ids["host"])
    web.press("\ue014")
    wait_for(lambda: _width(web, ids["host"])["header"],
             lambda width: abs(width - custom_width - 10) <= 1, "the current layout differs from the saved preset")
    assert _order(web) == source_order, _order(web)
    web.drawer("Presets")
    _load_preset(web, changed_path)
    wait_for(lambda: _order(web), lambda order: order == custom_order, "loading the preset restores column order")
    wait_for(lambda: _width(web, ids["host"]),
             lambda widths: all(abs(width - custom_width) <= 1 for width in widths.values()),
             "loading the preset restores column width")

    _load_preset(web, plain_path)
    assert _order(web) == custom_order, "Omitted order preserves the destination layout"
    assert all(abs(width - custom_width) <= 1 for width in _width(web, ids["host"]).values())
    reset_path = root / "reset-layout-preset.json"
    reset_path.write_text(json.dumps({**saved, "columnOrder": [], "columnWidths": {}, "resetLayout": True}), encoding="utf-8")
    _load_preset(web, reset_path)
    wait_for(lambda: _order(web), lambda order: order == source_order, "explicit empty order restores source order")
    wait_for(lambda: _width(web, ids["host"]),
             lambda widths: all(abs(width - defaults[ids["host"]]) <= 1 for width in widths.values()),
             "explicit empty widths restore automatic widths")
    host_label = web.script("""
      const label=document.querySelector('.column-heading[data-column-id="'+arguments[0]+'"] .header-label');
      return {text:label.textContent.trim(),width:label.clientWidth,needed:label.scrollWidth};
    """, ids["host"])
    assert host_label["text"] == "host" and host_label["needed"] <= host_label["width"] + 1, host_label
    assert web.query() == original_query, "Column layout presets do not change the search scope"
    return {"custom_order": custom_order, "changed_widths_only": saved["columnWidths"],
            "save_modify_load_restores_layout": True,
            "omitted_layout_preserves_destination": True, "empty_layout_restores_defaults": True}


def verify_presets_iocs(web, data, root: Path, evidence: Path, report: dict) -> None:
    source = root / f"preset-ioc-{uuid.uuid4().hex[:8]}.csv"
    source.write_text("host,message,score\nalpha,beacon,1\nbeta,clear,2\ngamma,beacon,3\n", encoding="utf-8")
    original_source = source.read_bytes()
    case = web.command("create_project", {"path": str(source)})
    project_id = case["meta"]["id"]
    columns = case["meta"]["columns"]
    ids = {column["source"]: column["id"] for column in columns}
    web.command("update_flag", {"projectId": project_id, "row_index": 0, "flag": "safe", "memo": "human note", "tags": ["manual"], "bookmarked": True})
    open_project(web, case["meta"]["name"])
    web.results(3)
    assert web.script("""
      const previous=window.fetch;
      const picker=window.__presetIocPicker={path:null,calls:[],restore:()=>{window.fetch=previous;}};
      const reply=value=>Promise.resolve(new Response(JSON.stringify(value),{headers:{'Tauri-Response':'ok','Content-Type':'application/json'}}));
      window.fetch=function(input,options,...rest){
    """ + IPC_COMMAND_JS + """
        if(name==='plugin:dialog|message'||(name===picker.command&&picker.path!==null)){
          let args={};try{args=JSON.parse(typeof options.body==='string'?options.body:new TextDecoder().decode(options.body));}catch{}
          if(name===picker.command){
            picker.calls.push({name,args});
            const path=picker.path;picker.path=null;
            return reply(path);
          }
          if(args.title==='Replace IOC rules?'){
            picker.messages.push(args.message);
            return reply(picker.answer);
          }
        }
        return previous.call(window,input,options,...rest);
      };return true;
    """), "Only native picker responses are substituted"
    try:
        web.drawer("Presets")
        preset_path = root / "portable-preset.json"
        _picker(web, preset_path, output_kind="preset", project_id=project_id)
        web.named("Save preset file", "#analysis-drawer")
        wait_for(lambda: preset_path.exists(), bool, "preset is written by the native engine")
        wait_for(lambda: web.script("return document.querySelector('#analysis-drawer').textContent;"), lambda text: "Preset saved." in text, "preset save completes in the editor")
        saved = json.loads(preset_path.read_text(encoding="utf-8"))
        picker = web.script("return window.__presetIocPicker.calls[0];")
        assert picker["name"] == "choose_save_destination" and picker["args"] == {
            "kind": "preset", "suggestedName": f"trivium-preset-{source.stem}.json", "projectId": project_id}, picker
        assert saved["version"] == case["meta"]["created_with_version"] and [item["source"] for item in saved["columns"]] == ["host", "message", "score"], saved
        assert "columnOrder" not in saved and "columnWidths" not in saved, "Unchanged layout must be omitted"
        assert saved["filters"] == {"search": "", "searchColumns": [], "flagFilter": "all", "bookmarkedOnly": False}
        layout = _layout_presets(web, project_id, ids, preset_path, root)
        preset_state = verify_preset_state(web, data, case, source, ids, saved, preset_path, root)
        filter_snapshot = verify_preset_filter_snapshot(web, data, case, source, ids, saved, preset_path, root, report)
        # A reference the file cannot identify must not partially replace the view.
        invalid = {**saved, "condition": {"column": "not-known", "op": "eq", "values": ["alpha"], "negated": False},
            "hiddenColumns": [ids["score"]], "sortKey": ids["message"], "sortDirection": "desc"}
        invalid_path = root / "unknown-preset.json"
        invalid_path.write_text(json.dumps(invalid), encoding="utf-8")
        before = web.query()
        _picker(web, invalid_path)
        web.named("Load preset file", "#analysis-drawer")
        wait_for(lambda: web.script("return document.querySelector('#analysis-drawer').textContent;"),
            lambda text: "Unknown columns: not-known" in text, "unknown preset reference is rejected before applying")
        assert web.query() == before and web.visible_column_count() == 3
        valid = {**invalid, "condition": {"column": ids["host"], "op": "contains", "values": ["alpha"], "negated": False}}
        valid_path = root / "valid-preset.json"
        valid_path.write_text(json.dumps(valid), encoding="utf-8")
        _picker(web, valid_path)
        web.named("Load preset file", "#analysis-drawer")
        panel = ".preset-panel"
        preview = web.node('[aria-label="Preset preview"]')
        text = web.script("return arguments[0].textContent", preview)
        assert "alpha" in text and "message" in text and "score" in text, text
        assert web.query() == before and web.visible_column_count() == 3
        web.screenshot(evidence / "preset-preview.png")
        web.named("Cancel", panel)
        assert web.query() == before and web.visible_column_count() == 3
        _picker(web, valid_path)
        web.named("Load preset file", panel)
        web.named("Apply", panel)
        web.applied(condition=valid["condition"], sortKey=ids["message"], sortDirection="desc")
        web.results(1)
        assert web.visible_column_count() == 2
        # Reset query through the ordinary clear-all control. IOC scope is
        # deliberately all rows, even while the table has a narrower search.
        web.close_drawer()
        web.named("Clear all filters")
        web.results(3)
        web.write('[aria-label="Search rows"]', "clear")
        web.applied(search="clear")
        web.results(1)
        original = _rows(web, project_id)
        assert [row["flag"] for row in original] == ["safe", "", ""], original
        _open_iocs(web)
        web.named("Add rule", ".ioc-panel")
        web.write('[aria-label="Rule tag 1"]', "IOC")
        web.write('[aria-label="Rule query 1"]', "message:beacon")
        assert _rule_selected(web, 0), "A new rule is selected for application on save"
        _assert_rule_switch(web, 0, True)
        assert not web.script("return [...document.querySelectorAll('.ioc-panel button')].some(e=>e.textContent.trim()==='Preview');")
        help_text = web.script("return document.querySelector('[aria-label=\"Rule query 1\"]').title;")
        assert help_text and help_text == web.script("return document.querySelector('[aria-label=\"Search rows\"]').title;"), "IOC queries share the main search's full help"
        start = web.checkpoint()
        web.named("Save & apply", ".ioc-panel")
        _notice(web, "2 rows annotated.", exact=False)
        operations = [entry for entry in web.trace(after=start) if entry["name"] in {"save_iocs", "bulk_preview", "bulk_update"}]
        assert [entry["name"] for entry in operations] == ["save_iocs", "bulk_preview", "bulk_update", "save_iocs"], operations
        assert operations[0]["request"]["entries"][0]["pendingApply"] is True
        assert not operations[-1]["request"]["entries"][0].get("pendingApply")
        assert all(entry["request"]["target"] == "filtered" and entry["request"]["search"] == "message:beacon"
                   for entry in operations[1:3]), "A new rule uses its own all-row query, independent of the current table search"
        assert operations[1]["result"]["count"] == 2
        _assert_rule_saved(web, 0)
        applied = _rows(web, project_id)
        assert [row["flag"] for row in applied] == ["critical", "", "critical"], applied
        assert applied[0]["memo"] == "human note" and applied[0]["tags"] == ["manual", "IOC"] and applied[0]["bookmarked"], applied[0]

        web.close_drawer()
        start = web.checkpoint()
        web.named("Workspace options")
        web.named("Reload saved project", ".workspace-options")
        wait_for(lambda: any(entry["name"] == "load_project" and entry["request"].get("projectId") == project_id
                             and "result" in entry for entry in web.trace(after=start)),
                 bool, "the saved project reloads before undo")
        web.results(1)
        _open_iocs(web)
        assert web.script("return document.querySelector('[aria-label=\"Rule query 1\"]').value;") == "message:beacon"
        assert _rows(web, project_id) == applied
        _assert_rule_saved(web, 0)
        web.named("Undo", ".ioc-footer")
        _notice(web, "2 rows restored.")
        assert _rows(web, project_id) == original
        _assert_rule_saved(web, 0)
        web.named("Run on save", ".ioc-editor")
        _assert_rule_switch(web, 0, True)
        _toggle_rule(web, 0)
        _assert_rule_saved(web, 0)
        assert _rows(web, project_id) == original
        export_path = root / "ioc-draft.csv"
        _picker(web, export_path, output_kind="iocs", project_id=project_id)
        web.named("Export IOC rules", ".ioc-panel")
        wait_for(lambda: export_path.exists(), bool, "native IOC export writes a guarded CSV")
        wait_for(lambda: web.script("return document.querySelector('.ioc-panel').textContent;"), lambda text: "Rules exported." in text, "IOC export completes before closing")
        assert "critical,IOC,message:beacon" in export_path.read_text(encoding="utf-8")
        with export_path.open(encoding="utf-8", newline="") as handle:
            assert csv.DictReader(handle).fieldnames == ["flag", "tag", "query", "column", "value"], "Query and cell rules share one CSV format"
        _picker(web, export_path, input_kind="iocs")
        web.named("Import IOC rules", ".ioc-panel")
        wait_for(lambda: web.script("return document.querySelector('.ioc-panel [role=status]')?.textContent;"),
                 lambda text: text == "Rules imported.", "query CSV imports without changing annotations")
        assert web.script("return window.__presetIocPicker.messages;") == ["Replace the saved IOC rules with this CSV?"]
        assert _rows(web, project_id) == original
        assert _rule_can_apply(web, 0) and not _rule_selected(web, 0), "Choose an imported rule before applying it"
        _assert_rule_switch(web, 0, False)
        web.write('[aria-label="Rule query 1"]', "")
        assert not _rule_can_apply(web, 0), "A blank rule cannot apply"
        web.named("Discard", ".ioc-panel")
        assert source.read_bytes() == original_source
        web.screenshot(evidence / "ioc-save-apply-undo.png")
        invalid_flags = _invalid_ioc_flags(web, data, case, source, root, original)
        verify_compact_ioc_list(web, project_id, root, evidence, report, _picker)
        verify_cell_iocs(web, data, root, evidence, report, _picker)
        report["presets_iocs"] = {"preset_default_name": picker["args"]["suggestedName"], "portable_column_metadata": True,
            "layout": layout,
            "state": preset_state,
            "filter_snapshot": filter_snapshot,
            "unknown_reference_leaves_view_unchanged": True, "preset_rules_columns_sort_applied": True,
            "new_rule_applied_on_save": True, "auto_apply_matches_all_rows": 2, "no_visible_preview": True,
            "applied_rule_and_annotations_persist_after_reload": True, "imported_rules_require_explicit_apply": True,
            "query_help": help_text,
            "apply_preserves_other_fields": True, "undo_restores_complete_annotations": True, "native_csv_export": True,
            "invalid_flags": invalid_flags}
    finally:
        web.script("window.__presetIocPicker?.restore();delete window.__presetIocPicker;")
        if web.script("return !!document.querySelector('.ioc-panel');"):
            if web.script("return ![...document.querySelectorAll('.ioc-footer button')].find(e=>e.textContent.trim()==='Discard').disabled;"):
                web.named("Discard", ".ioc-panel")
            web.close_drawer()
        web.close_drawer()
        web.tab(data["id"])
        web.results(data["total"])
        if web.script("return !!document.getElementById(arguments[0]);", f"project-tab-{project_id}"):
            web.named(f"Close {source.name}")
        delete_fixture_project(web, project_id)
