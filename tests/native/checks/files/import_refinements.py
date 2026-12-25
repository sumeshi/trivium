"""Real preview, persistent import settings, full diagnostics and encoded rescue.

Native picker paths alone are supplied by the harness; previews, importing,
reports and report writes use the actual Rust implementation.
"""
from __future__ import annotations

import json
from pathlib import Path
import uuid

from fixture_cleanup import delete_fixture_project, wait_for_tab_closed
from checks.files.import_recovery import _install_picker, _pick, _set_checkbox, _import, _values
from row_navigation import open_project, wait_for
from runtime import IPC_COMMAND_JS
from checks.workspace.storage_responsiveness import _case_database


def _open_report(web) -> dict:
    web.named("Workspace options")
    web.named("Import report…", ".workspace-options")
    wait_for(lambda: web.script("return !!document.querySelector('.import-report-dialog');"),
             bool, "saved import settings open")
    return web.script("""
      return Object.fromEntries([...document.querySelectorAll('.import-report-dialog dt')]
        .map(node=>[node.textContent,node.nextElementSibling.textContent]));
    """)


def _close_report(web) -> None:
    web.named("Close import report", ".import-report-dialog")
    wait_for(lambda: web.script("return !document.querySelector('.import-report-dialog');"),
             bool, "saved import settings close")


def _verify_import_report_keyboard_return(web) -> None:
    summary = web.node('.workspace-menu summary')
    indicator = web.node('[aria-label="View import report"]')
    for trigger in (summary, indicator):
        web.script("arguments[0].focus();", trigger)
        web.press("\ue007")
        if trigger == summary:
            web.script("""
              [...document.querySelectorAll('.workspace-options button')]
                .find(button=>button.textContent.trim()==='Import report…').focus();
            """)
            web.press("\ue007")
        wait_for(lambda: web.script("""
          return document.activeElement===document.querySelector('.import-report-dialog .dialog-close');
        """), bool, "opening Import report focuses its Close button")
        web.press("\ue004")
        assert web.script("return document.activeElement.id === 'import-report-body';")
        web.press("\ue004", modifier="shift")
        web.press("\ue004", modifier="shift")
        assert web.script("return document.activeElement.textContent.trim() === 'Export JSONL';")
        web.press("\ue004")
        assert web.script("return document.activeElement.matches('.import-report-dialog .dialog-close');")
        web.press("\ue00c")
        wait_for(lambda: web.script("""
          return !document.querySelector('.import-report-dialog')&&document.activeElement===arguments[0];
        """, trigger), bool, "Escape closes Import report and restores its visible control")


def _dismiss_report_from_outside(web) -> None:
    point = {"x": 8, "y": 8}
    assert web.script("""
      const dialog = document.querySelector('.import-report-dialog:modal');
      const rect = dialog.getBoundingClientRect();
      return arguments[0] < rect.left || arguments[1] < rect.top;
    """, point["x"], point["y"]), "The pointer must hit the backdrop outside the dialog"
    web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "native-mouse",
        "parameters": {"pointerType": "mouse"}, "actions": [
            {"type": "pointerMove", **point, "origin": "viewport", "duration": 0},
            {"type": "pointerDown", "button": 0}, {"type": "pointerUp", "button": 0},
        ]}]})
    wait_for(lambda: web.script("return !document.querySelector('.import-report-dialog');"),
             bool, "outside click closes the import report popup")


def _check_skipped_preview(web, evidence: str) -> None:
    buttons = web.script("""
      return [...document.querySelectorAll('.import-report-dialog footer button')]
        .map(button=>({text:button.textContent.trim(),left:button.getBoundingClientRect().left}));
    """)
    assert [button["text"] for button in buttons][-2:] == ["Preview skipped", "Export JSONL"], buttons
    assert buttons[-2]["left"] < buttons[-1]["left"], buttons
    web.named("Preview skipped", ".import-report-dialog")
    snippet = wait_for(lambda: web.read_only_script("""
      const pre=document.querySelector('.import-report-dialog pre');
      return pre&&{text:pre.textContent,markup:pre.childElementCount};
    """), bool, "the real importer shows the readable skipped record")
    assert snippet["text"].startswith(evidence) and snippet["markup"] == 0, snippet
    web.click(web.node(".import-report-dialog pre"))
    assert web.script("return !!document.querySelector('.import-report-dialog pre');"), "An inside click must leave the preview open"
    _dismiss_report_from_outside(web)


def _check_incomplete_skipped_preview(web, root: Path, project: dict) -> None:
    journal = _case_database(root, project["id"]).with_name("import-issues.jsonl")
    assert journal.is_file(), "The owned case import diagnostic journal was not found"
    saved = journal.read_bytes()
    try:
        journal.write_bytes(b"".join(saved.splitlines(keepends=True)[:22]))
        _open_report(web)
        web.named("Preview skipped", ".import-report-dialog")
        wait_for(lambda: web.script("return document.querySelectorAll('.skipped-records pre').length;"),
                 lambda count: count == 20, "first page of retained skipped records")
        assert not web.script("return !!document.querySelector('.import-report-dialog .report-warning');")
        web.named("Next", ".import-report-dialog")
        wait_for(lambda: web.script("return document.querySelector('.import-report-dialog .report-warning')?.textContent;"),
                 lambda warning: warning == "Only 22 of 35 skipped records are available.",
                 "terminal skipped-record preview reports missing journal entries")
        assert web.script("return document.querySelectorAll('.skipped-records pre').length;") == 2
        _close_report(web)
    finally:
        journal.write_bytes(saved)


def _save_picker(web) -> None:
    web.script("""
      const previous=window.fetch;
      window.__refinementSave={path:null,restore:()=>{window.fetch=previous;}};
      window.fetch=function(input,options,...rest){
    """ + IPC_COMMAND_JS + """
        if(name==='choose_save_destination'&&window.__refinementSave.path!==null){
          const path=window.__refinementSave.path;window.__refinementSave.path=null;
          return Promise.resolve(new Response(JSON.stringify(path),
            {headers:{'Tauri-Response':'ok','Content-Type':'application/json'}}));
        }
        return previous.call(window,input,options,...rest);
      };
    """)


def verify_import_refinements(web, data: dict, root: Path, evidence: Path, report: dict) -> None:
    token = uuid.uuid4().hex[:8]
    tabbed = root / f"preview-tab-{token}.csv"
    annotated = root / f"preview-annotations-{token}.csv"
    broken = root / f"full-diagnostics-{token}.jsonl"
    unicode_lines = root / f"encoded-recovery-{token}.jsonl"
    exported = root / f"import-report-{token}.jsonl"
    tabbed.write_bytes(b"name\traw\tvalue\nalpha\tunused\t00123\nbeta\tunused\t00045\n")
    annotated.write_bytes(
        b"trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked,id\n"
        b"0,0,0,,[],0,keep\n0,0,2,,[],0,excluded\n0,0,0,,[],0,last\n"
    )
    rejected = "not-json <b>preview evidence</b>"
    broken.write_bytes(b'{"message":"first"}\n' + f"{rejected}\n".encode("utf-8")
                       + b"not-json\n" * 34 + b'{"message":"last"}\n')
    readable_prefix = '{"message":"読める部分'
    unicode_lines.write_bytes(b"\xff\xfe" + '{"message":"日本語"}\n'.encode("utf-16le")
                             + readable_prefix.encode("utf-16le") + b"\x00\xd8"
                             + '"}\n{"message":"last"}\n'.encode("utf-16le"))
    paths = [tabbed, annotated, broken, unicode_lines]
    originals = {path: path.read_bytes() for path in paths}
    created: list[dict] = []
    _install_picker(web)
    _save_picker(web)
    try:
        web.close_drawer()
        start = web.checkpoint()
        _pick(web, tabbed, csv=True)
        assert not web.script("return document.querySelector('.import-preview').open;"), "Preview is opt-in"
        web.async_script("const done=arguments[arguments.length-1];requestAnimationFrame(()=>requestAnimationFrame(()=>done(true)));")
        assert not any(entry["name"] == "preview_import" for entry in web.trace(after=start)), "Disabled preview must not read a file"
        web.named("Preview import", ".workspace-drawer")
        wait_for(lambda: web.script("return document.querySelector('.preview-table tbody')?.textContent;"),
                 bool, "enabled preview displays actual sampled values")
        wait_for(lambda: web.script("return [...document.querySelectorAll('.delimiter-suggestion')].map(node=>node.textContent.trim());"),
                 lambda labels: labels == ["Use tab delimiter"], "quoted CSV sample suggests tab without applying it")
        assert web.script("return document.querySelector('[aria-label=\"CSV delimiter\"]').value;") == ""
        web.named("Use tab delimiter", ".import-preview")
        wait_for(lambda: web.script("return document.querySelector('[aria-label=\"CSV delimiter\"]').value;"),
                 lambda value: value == "\t", "explicit suggestion click selects the delimiter")
        wait_for(lambda: web.script("return [...document.querySelectorAll('.preview-table thead th')].map(node=>node.textContent);"),
                 lambda labels: labels == ["name", "raw", "value"], "preview reflects the selected tab delimiter")
        web.named("Preview import", ".workspace-drawer")
        wait_for(lambda: web.script("return !document.querySelector('.import-preview').open && !document.querySelector('[aria-label=\"Import preview\"]');"),
                 bool, "collapsing preview removes sampled rows")
        before_reopen = web.checkpoint()
        web.named("Preview import", ".workspace-drawer")
        wait_for(lambda: [entry for entry in web.trace(after=before_reopen)
                         if entry["name"] == "preview_import" and "result" in entry],
                 bool, "reopening preview reads the current import settings")
        wait_for(lambda: web.script("return [...document.querySelectorAll('.preview-table thead th')].map(node=>node.textContent);"),
                 lambda labels: labels == ["name", "raw", "value"], "reopened preview displays the current delimiter")
        web.screenshot(evidence / "import-preview-opt-in.png")
        web.named("Choose columns to import", ".workspace-drawer")
        before_selection = web.checkpoint()
        web.named("Deselect all", "#import-columns")
        assert web.script("return document.querySelector('.import-panel .primary').disabled")
        web.tap(web.node('#import-columns label[title="name"]'))
        web.tap(web.node('#import-columns label[title="value"]'))
        assert not any(entry["name"] == "preview_import" for entry in web.trace(after=before_selection))
        web.press("\ue00c")
        wait_for(lambda: web.script("return [...document.querySelectorAll('.preview-table th')].map(th=>th.textContent)"),
                 lambda labels: labels == ["name", "value"], "Escape closes the picker and refreshes only selected columns")
        previewed = _import(web, tabbed, 2, created)
        assert _values(web, previewed) == [["alpha", "00123"], ["beta", "00045"]]
        settings = previewed["import_report"]
        assert settings["excludedColumnCount"] == 1
        assert settings["delimiter"] == "\t" and settings["recover"] is False and settings["restoreAnnotations"] is False, settings
        fields = _open_report(web)
        assert fields["Excluded columns"] == "1"
        assert fields["CSV delimiter"] == "tab" and fields["Mode"] == "Strict" and fields["Restore annotations"] == "Off", fields
        assert not web.script("return [...document.querySelectorAll('.import-report-dialog button')].some(button=>button.textContent.trim()==='Preview skipped');"), "A clean import has no skipped record preview"
        _dismiss_report_from_outside(web)

        _pick(web, annotated, csv=True)
        _set_checkbox(web, "Recover readable records", True)
        web.named("Preview import", ".workspace-drawer")
        def sampled_ids():
            return web.script("return [...document.querySelectorAll('.preview-table tbody tr')].map(row=>row.cells[6].textContent);")
        wait_for(sampled_ids, lambda ids: ids == ["keep", "excluded", "last"],
                 "preview includes raw CSV rows when annotation restoration is off")
        _set_checkbox(web, "Restore Trivium annotations", True)
        wait_for(sampled_ids, lambda ids: ids == ["keep"],
                 "toggling annotation restoration refreshes the preview")
        warning = web.script("return document.querySelector('.preview-warning')?.textContent;")
        restored = _import(web, annotated, 2, created)
        assert [row[6] for row in _values(web, restored)] == ["keep", "last"]
        restored_report = restored["import_report"]
        assert restored_report["restoreAnnotations"] and restored_report["skippedRecords"] == 1
        issue = restored_report["issues"][0]
        assert issue["sourceRecord"] == 3 and "CSV line 3" in warning, (warning, issue)

        _pick(web, broken, csv=False)
        assert not web.script("return document.querySelector('.import-preview').open;"), "A new drawer starts with preview disabled"
        _set_checkbox(web, "Recover readable records", True)
        recovered = _import(web, broken, 2, created)
        assert _values(web, recovered) == [["first"], ["last"]]
        diagnostics = recovered["import_report"]
        assert diagnostics["issueCount"] == 35 and len(diagnostics["issues"]) == 30, diagnostics
        assert diagnostics["recover"] is True
        _verify_import_report_keyboard_return(web)
        fields = _open_report(web)
        assert fields["Mode"] == "Recovery", fields
        assert web.script("return document.querySelectorAll('.import-report-dialog tbody tr').length;") == 30
        from native_file_picker import approve_test_output
        approve_test_output(web, exported, "importReport", recovered["id"])
        web.script("window.__refinementSave.path=arguments[0];", str(exported))
        web.named("Export JSONL", ".import-report-dialog")
        wait_for(exported.is_file, bool, "real engine exports every import diagnostic")
        wait_for(lambda: web.script("return document.querySelector('.import-report-dialog [role=status]')?.textContent;"),
                 lambda text: text == "Report exported.", "report export reports completion")
        assert web.script("return !!document.activeElement.closest('.import-report-dialog');")
        entries = [json.loads(line) for line in exported.read_text(encoding="utf-8").splitlines()]
        summary, issues = entries[0], entries[1:]
        assert summary["type"] == "summary" and summary["diagnosticsComplete"] is True, summary
        assert summary["report"]["issues"] == [] and summary["report"]["issueCount"] == 35
        assert summary["report"]["recover"] is True and summary["project"]["sourceSha256"] == recovered["source_sha256"]
        assert len(issues) == 35 and [issue["sourceRecord"] for issue in issues] == list(range(2, 37)), issues
        assert all(issue["type"] == "issue" and issue["action"] == "skipped" and issue["reason"] for issue in issues)
        (evidence / "complete-import-report.jsonl").write_bytes(exported.read_bytes())
        _close_report(web)
        web.tab(data["id"])
        web.named(f"Close {broken.name}")
        wait_for_tab_closed(web, recovered["id"])
        open_project(web, recovered["name"])
        web.results(2)
        reopened = web.command("load_project", {"projectId": recovered["id"]}, request=True)
        assert reopened["project"]["meta"]["import_report"] == diagnostics
        _open_report(web)
        _check_skipped_preview(web, rejected)
        _check_incomplete_skipped_preview(web, root, recovered)
        assert _values(web, recovered) == [["first"], ["last"]], "Skipped preview data does not enter the investigation table"

        _pick(web, unicode_lines, csv=False)
        _set_checkbox(web, "Recover readable records", True)
        encoded = _import(web, unicode_lines, 2, created)
        assert _values(web, encoded) == [["日本語"], ["last"]]
        encoded_report = encoded["import_report"]
        assert encoded_report["encoding"] == "utf-16le" and encoded_report["bom"] is True
        assert encoded_report["skippedRecords"] == 1 and encoded_report["importedRecords"] == 2
        assert encoded_report["issues"][0]["sourceRecord"] == 2 and encoded_report["issues"][0]["action"] == "skipped", encoded_report
        _open_report(web)
        _check_skipped_preview(web, readable_prefix)
        assert all(path.read_bytes() == before for path, before in originals.items())
        report["import_refinements"] = {"preview_default_off_no_reads": True, "preview_expands_and_collapses": True,
            "delimiter_suggestion_requires_explicit_click": True, "preview_uses_real_engine": True,
            "preview_matches_annotation_restore_diagnostics": True,
            "actual_import_settings_persist": True, "all_35_diagnostics_exported": True,
            "ui_examples_remain_bounded_at_30": True, "settings_and_report_survive_reopen": True,
            "skipped_preview_after_reopening": True, "skipped_text_displays_as_plain_text": True,
            "outside_click_dismisses_report_and_preview": True, "incomplete_skipped_preview_keeps_readable_text": True,
            "utf16_bad_middle_line_recovers_valid_records": True, "original_bytes_and_hashes_preserved": True}
    finally:
        if web.script("return !!document.querySelector('.import-report-dialog');"):
            _close_report(web)
        web.close_drawer()
        web.script("window.__refinementSave?.restore();delete window.__refinementSave;window.__recoveryPicker?.restore();delete window.__recoveryPicker;")
        open_project(web, data["name"])
        web.results(data["total"])
        saved = [item["meta"] for item in web.saved_projects()
                 if item["meta"].get("source_file_name") in {path.name for path in paths}]
        for meta in saved:
            delete_fixture_project(web, meta["id"], close_tab=True)
        for path in paths + [exported]:
            path.unlink(missing_ok=True)
