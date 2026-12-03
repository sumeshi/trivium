"""Lossless note editing in the real app and synthetic IME event-order checks.

CompositionEvent/KeyboardEvent probes exercise WebView handlers, not a native
Japanese input method. Actual OS IME operation remains an explicit manual check.
"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
import shutil
import uuid

from column_pin_checks import _key
from feedback_checks import _settle
from fixture_cleanup import delete_fixture_project
from row_navigation import open_project, wait_for
from runtime import IPC_COMMAND_JS, native_driver_default, native_workspace


def _draft(web, selector: str, value: str) -> None:
    # A pasted multiline note must not turn each newline into a save shortcut.
    web.script("const e=document.querySelector(arguments[0]);e.value=arguments[1];e.dispatchEvent(new Event('input',{bubbles:true}));", selector, value)


def _stored(web, owner: str, row: int = 0):
    return web.command("query_project_rows", {"projectId": owner, "offset": row, "limit": 1})["rows"][0]


def _editor(web, row: int = 0) -> None:
    web.tap(web.node(f'.data-row[data-row-index="{row}"] .memo-button'))
    wait_for(lambda: web.script("return !!document.querySelector('.memo-dialog textarea');"), bool, "note editor opens")


def _saved(web) -> None:
    wait_for(lambda: web.script("return !document.querySelector('.memo-dialog');"), bool, "note save completes")


def _verify_note_keyboard_owner(web, message_column: str) -> None:
    web.drawer("Conditions")
    web.named("Add condition", "#analysis-drawer")
    web.choose('select[aria-label="Column"]', message_column)
    web.choose('.condition-row select[aria-label="Operator"]', "eq")
    web.write('.condition-value[aria-label="Value"]', "second")
    condition = {"column": message_column, "op": "eq", "values": ["second"], "negated": False}
    web.applied(condition=condition)
    web.results(1)
    web.close_drawer()

    opener = web.node('.data-row[data-row-index="1"] .memo-button')
    web.script("arguments[0].focus({preventScroll:true});", opener)
    _key(web, "\ue007")
    wait_for(lambda: web.script("return document.activeElement===document.querySelector('.memo-dialog textarea');"),
             bool, "keyboard opens Note and focuses the draft")
    web.script("document.querySelector('.memo-dialog .tag-chip-remove').focus();")
    _key(web, "\ue007")
    wait_for(lambda: web.script("""
      return !document.querySelector('.memo-dialog .tag-chip-remove')
        &&document.activeElement===document.querySelector('.memo-dialog [aria-label="Add tags"]');
    """), bool, "removing the last tag focuses the Add tags field")

    _key(web, "\ue004", 3)
    assert web.script("return document.activeElement===document.querySelector('.memo-dialog .primary');")
    back = web.node('.history-buttons [aria-label="Back"]')
    assert not web.script("return arguments[0].disabled;", back)
    web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "note-history-key", "actions": [
        {"type": "keyDown", "value": "\ue00a"}, {"type": "keyDown", "value": "\ue012"},
        {"type": "keyUp", "value": "\ue012"}, {"type": "keyUp", "value": "\ue00a"},
    ]}]})
    _settle(web)
    assert not web.script("return arguments[0].disabled;", back), "Note owns the background history shortcut"
    assert web.query()["condition"] == condition

    _key(web, "\ue00c")
    wait_for(lambda: web.script("""
      return !document.querySelector('.memo-dialog')&&document.activeElement===arguments[0];
    """, opener), bool, "Escape closes Note and restores the original row button")
    _key(web, "\ue004")
    assert web.script("return document.activeElement===arguments[0].parentElement.querySelector('.row-tags-button');", opener)
    web.named("Clear all filters")
    web.applied(condition=None)
    web.results(3)


def _verify_note_focus(web, owner: str) -> dict:
    _editor(web)
    _draft(web, '.memo-dialog textarea', "Retain this note if saving fails")
    web.script("document.querySelector('.memo-dialog .primary').focus();")
    _key(web, "\ue004")
    assert web.script("return document.activeElement===document.querySelector('.memo-dialog [aria-label=\"Close note editor\"]');"), "Tab must wrap inside the note editor"
    web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "note-reverse-tab", "actions": [
        {"type": "keyDown", "value": "\ue008"}, {"type": "keyDown", "value": "\ue004"},
        {"type": "keyUp", "value": "\ue004"}, {"type": "keyUp", "value": "\ue008"},
    ]}]})
    assert web.script("return document.activeElement===document.querySelector('.memo-dialog .primary');"), "Shift+Tab must wrap to Save"
    # Reject one delayed IPC write; retries still use the real engine. This
    # exercises the dialog's failure path without changing the case database.
    web.script("""
      const previous=window.fetch,owner=arguments[0];
      window.__noteFocus={previous,release:null};
      window.fetch=(input,options,...rest)=>{
    """ + IPC_COMMAND_JS + """
        let args={};try{args=JSON.parse(typeof options?.body==='string'?options.body:new TextDecoder().decode(options.body));}catch{}
        if(name==='update_flag'&&args.payload?.projectId===owner){
          return new Promise(resolve=>window.__noteFocus.release=()=>resolve(new Response(JSON.stringify('Synthetic note save failure'),
            {headers:{'Content-Type':'application/json','Tauri-Response':'error'}})));
        }
        return previous.call(window,input,options,...rest);
      };
    """, owner)
    try:
        web.named("Save", ".memo-dialog")
        wait_for(lambda: web.script("return !!window.__noteFocus.release;"), bool, "note write waits before its injected failure")
        for _ in range(3):
            _key(web, "\ue004")
            assert web.script("return document.activeElement===document.querySelector('.memo-dialog').parentElement;"), "All-disabled note controls must not let Tab reach the table"
        web.script("window.__noteFocus.release();")
        wait_for(lambda: web.script("return !!document.querySelector('.memo-error')&&document.activeElement===document.querySelector('.memo-dialog textarea');"), bool, "failed save restores focus to the retained draft")
        assert web.script("return document.querySelector('.memo-dialog textarea').value;") == "Retain this note if saving fails"
    finally:
        web.script("window.__noteFocus?.release?.();window.fetch=window.__noteFocus.previous;delete window.__noteFocus;")
    web.named("Save", ".memo-dialog")
    _saved(web)
    assert _stored(web, owner)["memo"] == "Retain this note if saving fails"
    return {"trusted_tab_and_shift_tab_wrap": True, "pending_save_focus_retained": True,
            "failed_save_refocuses_draft": True, "real_retry_persisted": True}


def verify_memo_ime(app, data: dict, root: Path, evidence: Path, report: dict) -> None:
    web = app.web
    # Earlier full-suite stages may intentionally leave this case filtered to
    # zero rows. Restore its real investigation state, not its source row count.
    if web.state()["active"] != f'project-tab-{data["id"]}':
        open_project(web, data["name"])
    web.applied(projectId=data["id"])
    _settle(web)
    outer_query = web.query()
    outer_total = web.state()["total"]
    web.results(outer_total)
    source = root / f"memo-plain-text-{uuid.uuid4().hex[:8]}.csv"
    source.write_text("id,message\n1,first\n2,second\n3,third\n", encoding="utf-8")
    original = source.read_bytes()
    case = web.command("create_project", {"path": str(source)})
    owner = case["meta"]["id"]
    web.command("update_flag", {"projectId": owner, "row_index": 1, "tags": ["review"]})
    samples = [
        "Sender: <alice@example.org>",
        "<alice@example.org>",
        '<CommandLine>whoami & "hostname"</CommandLine>',
        '<img src=x onerror="window.__memoUnsafe=true"><script>window.__memoUnsafe=true</script>',
        '  first line\n\tsecond line, "quoted"\n \t',
        ' \t\n ',
    ]
    try:
        open_project(web, case["meta"]["name"])
        web.results(3)
        detail = web.command("load_project", {"projectId": owner}, request=True)
        message_column = next(column["id"] for column in detail["columns_meta"] if column["label"] == "message")
        _verify_note_keyboard_owner(web, message_column)
        focus = _verify_note_focus(web, owner)
        for note in samples:
            _editor(web)
            _draft(web, '.memo-dialog textarea', note)
            web.named("Save", ".memo-dialog")
            _saved(web)
            assert _stored(web, owner)["memo"] == note
            displayed = web.script("const e=document.querySelector('.data-row[data-row-index=\"0\"] .memo-button');return {text:e.querySelector('.memo-text')?.textContent,title:e.title,hasMemo:e.classList.contains('has-memo'),label:e.getAttribute('aria-label'),unsafe:!!window.__memoUnsafe,markup:e.querySelectorAll('img,script').length};")
            assert displayed == {"text": note, "title": note, "hasMemo": True,
                "label": f"Edit note for row 1: {note}", "unsafe": False, "markup": 0}, displayed
            _editor(web)
            assert web.script("return document.querySelector('.memo-dialog textarea').value;") == note
            web.named("Save", ".memo-dialog")
            _saved(web)
            assert _stored(web, owner)["memo"] == note, "Editing again must not remove XML or whitespace"

        # Textareas normalize line endings for display. No-op saves and edits
        # outside those line breaks must preserve the stored note's bytes.
        original_note = '  remote <alice@example.org>\r\n\t<XML>value</XML> \rfinal'
        web.command("update_flag", {"projectId": owner, "row_index": 1, "memo": original_note})
        app.end_session()
        web = app.start()
        open_project(web, case["meta"]["name"])
        web.results(3)
        _editor(web, 1)
        displayed_note = original_note.replace("\r\n", "\n").replace("\r", "\n")
        assert web.script("return document.querySelector('.memo-dialog textarea').value;") == displayed_note
        web.named("Save", ".memo-dialog")
        _saved(web)
        assert _stored(web, owner, 1)["memo"] == original_note

        _editor(web, 1)
        wait_for(lambda: web.script("return document.activeElement===document.querySelector('.memo-dialog textarea');"),
                 bool, "the reopened note owns the next typed character")
        _key(web, "x")
        assert web.script("return document.querySelector('.memo-dialog textarea').value;") == displayed_note + "x"
        web.named("Save", ".memo-dialog")
        _saved(web)
        edited_note = original_note + "x"
        assert _stored(web, owner, 1)["memo"] == edited_note

        _editor(web)
        _draft(web, '.memo-dialog textarea', "日本語 <alice@example.org>")
        before = web.checkpoint()
        probes = web.script("""
          const e=document.querySelector('.memo-dialog textarea');
          const key=options=>{const k=new KeyboardEvent('keydown',{key:'Enter',bubbles:true,cancelable:true,...options});e.dispatchEvent(k);return k.defaultPrevented;};
          const results=[key({isComposing:true}),key({keyCode:229})];
          e.dispatchEvent(new CompositionEvent('compositionstart',{bubbles:true}));results.push(key({}));
          const escape=new KeyboardEvent('keydown',{key:'Escape',bubbles:true,cancelable:true});e.dispatchEvent(escape);
          e.dispatchEvent(new CompositionEvent('compositionend',{bubbles:true,data:'日本語'}));results.push(key({}));
          return {prevented:results,editor:!!document.querySelector('.memo-dialog'),text:e.value};
        """)
        assert probes == {"prevented": [False] * 4, "editor": True, "text": "日本語 <alice@example.org>"}, probes
        assert not any(entry["name"] == "update_flag" for entry in web.trace(after=before))
        assert _stored(web, owner)["memo"] == samples[-1]

        tag_input = '.memo-dialog .tag-input'
        hint = web.script("const e=document.querySelector(arguments[0]);return [e.getAttribute('aria-label'),e.placeholder];", tag_input)
        assert hint == ["Add tags", "Add tags (Enter to add)"], hint
        _draft(web, tag_input, "調査中")
        tag_probes = web.script("""
          const e=document.querySelector('.memo-dialog .tag-input');e.focus();
          const key=options=>{const k=new KeyboardEvent('keydown',{key:'Enter',bubbles:true,cancelable:true,...options});e.dispatchEvent(k);return k.defaultPrevented;};
          const results=[key({isComposing:true}),key({keyCode:229})];
          e.dispatchEvent(new CompositionEvent('compositionstart',{bubbles:true}));results.push(key({}));
          const comma=new KeyboardEvent('keydown',{key:',',isComposing:true,bubbles:true,cancelable:true});e.dispatchEvent(comma);
          e.dispatchEvent(new CompositionEvent('compositionend',{bubbles:true,data:'調査中'}));results.push(key({}));
          return {prevented:results,tags:document.querySelectorAll('.memo-dialog .tag-chip').length,draft:e.value};
        """)
        assert tag_probes == {"prevented": [False] * 4, "tags": 0, "draft": "調査中"}, tag_probes
        web.async_script("const done=arguments[arguments.length-1];setTimeout(()=>done(true),100);")
        _key(web, "\ue007")
        wait_for(lambda: web.script("return [...document.querySelectorAll('.memo-dialog .tag-chip')].map(e=>e.firstChild.textContent.trim());"),
                 lambda tags: tags == ["調査中"], "normal Enter commits one tag without saving the note")
        assert web.script("return !!document.querySelector('.memo-dialog');")

        # Trusted Shift+Enter inserts a newline; a later Enter saves normally.
        web.script("const e=document.querySelector('.memo-dialog textarea');e.focus();e.setSelectionRange(e.value.length,e.value.length);")
        web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "memo-enter", "actions": [
            {"type": "keyDown", "value": "\ue008"}, {"type": "keyDown", "value": "\ue007"},
            {"type": "keyUp", "value": "\ue007"}, {"type": "keyUp", "value": "\ue008"},
        ]}]})
        final = "日本語 <alice@example.org>\n"
        assert web.script("return document.querySelector('.memo-dialog textarea').value;") == final
        assert not any(entry["name"] == "update_flag" for entry in web.trace(after=before))
        _key(web, "\ue007")
        _saved(web)
        assert _stored(web, owner)["memo"] == final and _stored(web, owner)["tags"] == ["調査中"]

        app.end_session()
        web = app.start()
        open_project(web, case["meta"]["name"])
        web.results(3)
        assert _stored(web, owner)["memo"] == final
        assert _stored(web, owner, 1)["memo"] == edited_note
        _editor(web)
        assert web.script("return document.querySelector('.memo-dialog textarea').value;") == final
        web.screenshot(evidence / "memo-plain-text.png")
        web.named("Cancel", ".memo-dialog")
        destination = root / "notes-export.csv"
        web.command("export_project", {"projectId": owner, "destination": str(destination), "scope": "all", "includeAnnotations": True})
        with destination.open(encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        assert rows[0]["trivium-memo"] == final and rows[1]["trivium-memo"] == edited_note
        assert source.read_bytes() == original
        report["memo_ime"] = {"plain_text_cases": len(samples), "markup_not_executed": True,
            "keyboard_focus": focus,
            "native_restart": True, "remote_line_endings_preserved_on_save_and_edit": True, "csv_exact": True,
            "synthetic_composition_orders": ["isComposing", "keyCode229", "compositionstart", "compositionend-before-keydown"],
            "normal_enter_and_shift_enter": True, "real_os_japanese_ime": "unverified"}
    finally:
        if web.script("return !!document.querySelector('.memo-dialog');"):
            web.named("Cancel", ".memo-dialog")
        open_project(web, data["name"])
        web.applied(**outer_query)
        web.results(outer_total)
        if web.script("return !!document.querySelector(arguments[0]);", f'#project-tab-{owner}'):
            web.named(f"Close {source.name}")
        delete_fixture_project(web, owner)


def main() -> None:
    from workspace_ui import NativeApp, fixture

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--driver", default=shutil.which("tauri-driver") or "/workspace/.trivium-tools/bin/tauri-driver")
    parser.add_argument("--native-driver", default=native_driver_default())
    parser.add_argument("--output", type=Path, default=Path("target/native-memo-ime"))
    args = parser.parse_args()
    evidence = args.output.resolve() / uuid.uuid4().hex[:12]
    evidence.mkdir(parents=True)
    report = {"passed": False, "unverified": ["Actual Linux and Windows Japanese IME operation", "Native export destination picker"]}
    with native_workspace(prefix="trivium-native-memo-") as temporary:
        root = Path(temporary)
        app = NativeApp(args, root, evidence)
        try:
            web = app.start()
            data = fixture(web, root, total=12)
            verify_memo_ime(app, data, root, evidence, report)
            assert not any(session["js_errors"] for session in app.sessions + [app.web.diagnostics()])
        finally:
            try:
                app.close()
            finally:
                (evidence / "report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    report["passed"] = True
    (evidence / "report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
