"""One direct bulk form: optional fields, atomic patches and owned writes."""
from __future__ import annotations

from pathlib import Path
import uuid

from fixture_cleanup import delete_fixture_project
from row_navigation import open_project, wait_for


_UNDO = '.bulk-actions button[title="Undo the last bulk annotation"]'


def _rows(web, project_id: str) -> list[dict]:
    return web.command("query_project_rows", {"projectId": project_id, "offset": 0, "limit": 10})["rows"]


def _bulk_status(action: str, count: int) -> str:
    return f"{count} {'row' if count == 1 else 'rows'} {'applied' if action == 'Apply' else 'restored'}"


def _bulk_action(web, action: str, count: int) -> int:
    expected = _bulk_status(action, count)
    start = web.checkpoint()
    web.named(action, ".bulk-form")
    wait_for(lambda: web.script("return document.querySelector('.bulk-form [role=status]')?.textContent;"),
        lambda text: text == expected, expected)
    if count:
        # For changed rows, wait for the table update before independent readback.
        web.refreshed(start)
    return start


def _calls(web, start: int, project_id: str, name: str) -> list[dict]:
    return [entry for entry in web.trace(after=start) if entry["name"] == name and entry["request"].get("projectId") == project_id]


def _bulk_keyboard_action(web, owner: str, action: str, count: int, *, enabled_after: bool = True) -> None:
    button = web.node('.bulk-actions .primary' if action == 'Apply' else _UNDO)
    command = 'bulk_update' if action == 'Apply' else 'bulk_undo'
    expected = _bulk_status(action, count)
    assert web.script("return document.activeElement===arguments[0];", button)
    start = web.checkpoint()
    web.script("window.__workspaceHold={name:arguments[0],projectId:arguments[1],ready:false};", command, owner)
    try:
        web.press("\ue007")
        wait_for(lambda: web.script("return !!window.__workspaceHold?.ready;"), bool, "real bulk response is held")
        assert web.script("""
          return document.activeElement===arguments[0]&&arguments[0].getAttribute('aria-disabled')==='true';
        """, button), "the pending operation keeps its focused button"
        web.press("\ue007")
        assert len(_calls(web, start, owner, command)) == 1, "Enter while busy must not request another write"
        if action == 'Apply':
            assert len(_calls(web, start, owner, 'bulk_preview')) == 1, "Enter while busy must not start another preview"
    finally:
        web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;")
    wait_for(lambda: web.script("""
      return document.querySelector('.bulk-form [role=status]')?.textContent===arguments[0]
        &&document.activeElement===arguments[1]&&arguments[1].getAttribute('aria-disabled')===arguments[2];
    """, expected, button, "false" if enabled_after else "true"), bool, "bulk result retains the focused action")
    if count:
        web.refreshed(start)


def verify_bulk_form(web, data, root: Path, evidence: Path, report: dict) -> None:
    source = root / f"bulk-form-{uuid.uuid4().hex[:8]}.csv"
    source.write_text("source_id,message\nfirst,match\nsecond,other\nthird,match\n", encoding="utf-8")
    case = web.command("create_project", {"path": str(source)})
    project_id = case["meta"]["id"]
    distinct = ["first\nsecond", "first second", "x" * 210]
    for row, flag, note, tags, bookmarked in [(0, "critical", "human note", ["manual"], True), (1, "safe", "outside", distinct, False), (2, "suspicious", "keep note", [], False)]:
        web.command("update_flag", {"projectId": project_id, "row_index": row, "flag": flag, "memo": note, "tags": tags, "bookmarked": bookmarked})
    original = _rows(web, project_id)
    open_project(web, case["meta"]["name"])
    web.results(3)
    try:
        web.tap(web.node('.data-row[data-row-index="1"] .memo-button'))
        dialog = web.node(".memo-dialog")
        assert web.script("""
          const dialog = arguments[0];
          return dialog.scrollWidth <= dialog.clientWidth &&
            [...dialog.querySelectorAll('.tag-chip-remove')].every(button =>
              button.getBoundingClientRect().right <= dialog.getBoundingClientRect().right) &&
            new Set([...dialog.querySelectorAll('.tag-name')].map(e => e.innerText)).size === 3;
        """, dialog), "Distinct tags stay identifiable and their remove buttons remain reachable"
        web.named("Cancel", ".memo-dialog")
        web.drawer("Bulk annotation")
        web.choose('select[aria-label="Bulk tag action"]', "remove")
        # WebKit's send-keys command drops a literal LF. Send Enter instead.
        web.write('[aria-label="Bulk tag"]', distinct[0].replace("\n", "\ue007"))
        _bulk_action(web, "Apply", 1)
        assert _rows(web, project_id)[1]["tags"] == distinct[1:]
        _bulk_action(web, "Undo", 1)
        web.close_drawer()

        web.write('[aria-label="Search rows"]', "match")
        web.applied(search="match"); web.results(2)
        web.drawer("Bulk annotation")
        actions = web.script("""
          return [...document.querySelectorAll('.bulk-actions > button')].map(button => {
            const style = getComputedStyle(button);
            return {height: style.height, radius: style.borderTopLeftRadius, font: style.fontSize,
              left: style.paddingLeft, right: style.paddingRight, fits: button.scrollWidth <= button.clientWidth};
          });
        """)
        assert actions == [{"height": "27px", "radius": "4px", "font": "11px",
            "left": "9px", "right": "9px", "fits": True}] * 3, actions
        assert not web.script("return !!document.querySelector('[aria-label=\"Bulk flag\"] [aria-pressed=true]');")
        assert not web.script("return [...document.querySelectorAll('.bulk-form button')].some(e=>e.textContent.trim()==='Preview');")
        assert not web.script("return [...document.querySelectorAll('.bulk-form input')].some(e=>e.placeholder==='Keep');")
        assert web.script("return [...document.querySelectorAll('[aria-label=\"Bulk flag\"] button')].map(e=>e.getAttribute('aria-label'));") == [
            "Set bulk flag Critical", "Set bulk flag Suspicious", "Set bulk flag Safe", "Clear bulk flags"]
        assert web.script("""
          return [...document.querySelectorAll('.bulk-flag span')].every(label => {
            const symbol = document.createRange();
            symbol.selectNodeContents(label.parentElement);
            symbol.setEndBefore(label);
            return label.getBoundingClientRect().left > symbol.getBoundingClientRect().right;
          });
        """), "Bulk flag symbols and labels have a visible gap"
        assert web.script("""
          const rect = selector => document.querySelector(selector).getBoundingClientRect();
          const controls = ['[aria-label="Bulk target"]', '.bulk-flag-buttons', '.bulk-tag', '.bulk-clear'].map(rect);
          return controls.every((r,i) => Math.abs(r.left - controls[0].left) < 1 && (!i || r.top > controls[i-1].bottom))
            && rect('#bulk-note').top > controls[3].bottom && rect('#bulk-note').height > rect('#bulk-tag').height;
        """), "Bulk controls align above a multiline note"
        assert web.script("return document.querySelector('.bulk-actions .primary').getAttribute('aria-disabled')==='true';")
        web.named("Set bulk flag Safe", ".bulk-form")
        assert web.script("return document.querySelector('[aria-label=\"Set bulk flag Safe\"]').getAttribute('aria-pressed');") == "true"
        web.named("Set bulk flag Safe", ".bulk-form")
        assert not web.script("return !!document.querySelector('[aria-label=\"Bulk flag\"] [aria-pressed=true]');"), "Clicking an active optional flag removes the requested flag change"
        assert web.script("return document.querySelector('.bulk-actions .primary').getAttribute('aria-disabled')==='true';")
        web.write('[aria-label="Bulk tag"]', "review, exact")
        undo_point = web.script("""
          const r = arguments[0].getBoundingClientRect();
          return [r.left + r.width / 2, r.top + r.height / 2];
        """, web.node(_UNDO))
        start = _bulk_action(web, "Apply", 2)
        assert web.script("return document.elementFromPoint(...arguments[0])?.closest('button') === arguments[1];",
                          undo_point, web.node(_UNDO)), "Apply must never move under the pointer resting on Undo"
        assert len(_calls(web, start, project_id, "bulk_preview")) == len(_calls(web, start, project_id, "bulk_update")) == 1
        tag_only = _rows(web, project_id)
        for index in [0, 2]:
            assert tag_only[index]["flag"] == original[index]["flag"] and tag_only[index]["memo"] == original[index]["memo"]
            assert tag_only[index]["tags"] == original[index]["tags"] + ["review, exact"], tag_only[index]
            assert tag_only[index]["bookmarked"] == original[index]["bookmarked"]
        assert tag_only[1] == original[1]
        start = _bulk_action(web, "Apply", 0)
        updates = _calls(web, start, project_id, "bulk_update")
        assert len(updates) == 1 and updates[0]["result"]["updated"] == 0, updates
        assert _rows(web, project_id) == tag_only, "Reapplying an identical patch changes no rows"
        _bulk_action(web, "Undo", 2)
        assert _rows(web, project_id) == original

        web.choose('select[aria-label="Bulk tag action"]', "clear")
        assert web.script("return document.querySelector('[aria-label=\"Bulk tag\"]').disabled;"), "Clear tags does not require or consume a tag name"
        start = _bulk_action(web, "Apply", 1)
        updates = _calls(web, start, project_id, "bulk_update")
        assert len(updates) == 1 and updates[0]["request"]["tags"] == [], updates
        assert not {"flag", "memo", "add_tags", "remove_tags"}.intersection(updates[0]["request"]), updates
        cleared_tags = _rows(web, project_id)
        for index in [0, 2]:
            assert cleared_tags[index]["tags"] == []
            assert {key: value for key, value in cleared_tags[index].items() if key != "tags"} == {key: value for key, value in original[index].items() if key != "tags"}
        assert cleared_tags[1] == original[1]
        _bulk_action(web, "Undo", 1)
        assert _rows(web, project_id) == original
        web.choose('select[aria-label="Bulk tag action"]', "add")

        web.named("Set bulk flag Critical", ".bulk-form")
        web.write('textarea[aria-label="Bulk note"]', "combined note\ue007second line")
        web.write('[aria-label="Bulk tag"]', "combined tag")
        web.named(f"Close {source.name}")
        wait_for(lambda: web.view().get("toast", ""), lambda text: "bulk edit" in text, "pending edit blocks tab close")
        web.drawer("Groups")
        web.close_drawer()
        web.tab(data["id"]); web.results(data["total"])
        web.tab(project_id); web.results(2)
        web.drawer("Bulk annotation")
        assert web.script("""
          return [document.querySelector('#bulk-note').value, document.querySelector('#bulk-tag').value,
            document.querySelector('.bulk-flag[aria-pressed=true]')?.getAttribute('aria-label')];
        """) == ["combined note\nsecond line", "combined tag", "Set bulk flag Critical"]
        assert _rows(web, project_id) == original
        start = _bulk_action(web, "Apply", 2)
        updates = _calls(web, start, project_id, "bulk_update")
        assert len(updates) == 1 and updates[0]["request"]["flag"] == "critical" and updates[0]["request"]["memo"] == "combined note\nsecond line", updates
        assert updates[0]["request"]["add_tags"] == ["combined tag"]
        combined = _rows(web, project_id)
        for index in [0, 2]:
            assert combined[index]["flag"] == "critical" and combined[index]["memo"] == "combined note\nsecond line"
            assert combined[index]["tags"] == original[index]["tags"] + ["combined tag"]
            assert combined[index]["bookmarked"] == original[index]["bookmarked"]
        assert combined[1] == original[1]
        web.results(2)
        # Keep selection target selected after clearing the selection: Undo
        # still refers to the previous durable operation, not the form target.
        web.click(web.element('input[aria-label="Select all matching rows"]'))
        wait_for(web.state, lambda state: state["selectionTotal"] == 2, "the two matching rows are selected")
        web.choose('select[aria-label="Bulk target"]', "selection")
        web.click(web.element('input[aria-label="Select all matching rows"]'))
        wait_for(web.state, lambda state: state["selectionTotal"] == 0, "selection becomes empty")
        assert web.script("return arguments[0].getAttribute('aria-disabled')==='false';", web.node(_UNDO))
        _bulk_action(web, "Undo", 2)
        assert _rows(web, project_id) == original

        web.choose('select[aria-label="Bulk target"]', "filtered")
        web.named("Clear bulk flags", ".bulk-form")
        web.click(web.element('.bulk-clear input'))
        web.write('[aria-label="Bulk tag"]', "manual")
        web.choose('select[aria-label="Bulk tag action"]', "remove")
        _bulk_action(web, "Apply", 2)
        cleared = _rows(web, project_id)
        for index in [0, 2]:
            assert cleared[index]["flag"] == "" and cleared[index]["memo"] is None and cleared[index]["tags"] == []
            assert cleared[index]["bookmarked"] == original[index]["bookmarked"]
        assert cleared[1] == original[1]
        _bulk_action(web, "Undo", 2)
        assert _rows(web, project_id) == original

        web.named("Clear bulk flags", ".bulk-form")
        assert not web.script("return !!document.querySelector('[aria-label=\"Bulk flag\"] [aria-pressed=true]');")
        web.click(web.element('.bulk-clear input'))
        web.choose('select[aria-label="Bulk tag action"]', "add")
        web.write('[aria-label="Bulk tag"]', "closed panel")
        web.script("window.__workspaceHold={name:'bulk_preview',projectId:arguments[0],ready:false};", project_id)
        start = web.checkpoint()
        web.named("Apply", ".bulk-form")
        wait_for(lambda: web.script("return !!window.__workspaceHold?.ready;"), bool, "the direct Apply's actual internal preview response is held")
        web.close_drawer()
        web.write('[aria-label="Search rows"]', "other")
        web.applied(search="other"); web.results(1)
        web.tab(data["id"]); web.results(data["total"])
        web.script("window.__workspaceHold.release();delete window.__workspaceHold;")
        wait_for(lambda: _calls(web, start, project_id, "bulk_update"), lambda entries: bool(entries and "result" in entries[-1]), "the captured Apply completes after its panel closes")
        after_close = _rows(web, project_id)
        for index in [0, 2]:
            assert after_close[index]["tags"] == original[index]["tags"] + ["closed panel"]
            assert after_close[index]["flag"] == original[index]["flag"] and after_close[index]["memo"] == original[index]["memo"]
        assert after_close[1] == original[1], "Closing and changing the visible query cannot retarget a requested mutation"
        web.tab(project_id); web.applied(projectId=project_id, search="other"); web.results(1)
        web.drawer("Bulk annotation")
        assert web.script("return document.querySelector('#bulk-tag').value;") == "", "A submitted edit is no longer a draft"
        _bulk_action(web, "Undo", 2)
        assert _rows(web, project_id) == original

        web.write('[aria-label="Bulk tag"]', "stale target")
        web.script("window.__workspaceHold={name:'bulk_preview',projectId:arguments[0],ready:false};", project_id)
        start = web.checkpoint()
        web.named("Apply", ".bulk-form")
        wait_for(lambda: web.script("return !!window.__workspaceHold?.ready;"), bool, "a second direct preview is held while the panel remains open")
        web.write('[aria-label="Search rows"]', "match")
        web.applied(search="match"); web.results(2)
        web.script("window.__workspaceHold.release();delete window.__workspaceHold;")
        wait_for(lambda: web.script("return document.querySelector('.bulk-form [role=alert]')?.textContent;"),
            lambda value: value == "Target changed. Apply again.", "an in-panel target change cancels the pending pre-commit Apply")
        assert not _calls(web, start, project_id, "bulk_update")
        assert _rows(web, project_id) == original

        web.flags(["critical"])
        web.results(1)
        web.drawer("Bulk annotation")
        assert web.script("return document.querySelector('#bulk-tag').value;") == "stale target"
        web.named("Set bulk flag Safe", ".bulk-form")
        web.script("document.querySelector('.bulk-actions .primary').focus();")
        _bulk_keyboard_action(web, project_id, "Apply", 1, enabled_after=False)
        web.results(0)
        assert web.script("return document.activeElement===document.querySelector('.bulk-actions .primary');")
        web.press("\ue004", modifier="shift")
        _bulk_keyboard_action(web, project_id, "Undo", 1)
        web.results(1)
        assert _rows(web, project_id) == original
        web.screenshot(evidence / "bulk-direct-apply.png")
        report["bulk_form"] = {"direct_apply": True, "default_flag_kept": True, "single_exact_tag": "review, exact",
            "combined_single_operation": True, "preview_hidden": True, "optional_flag_toggles": True,
            "identical_reapply_keeps_previous_undo": True,
            "undo_with_empty_selection": True, "clear_flag_note_remove_tag_atomic": True,
            "clear_tags_preserves_other_annotations_and_undo": True, "note_clear_action_inline": True,
            "closed_panel_and_case_apply_keeps_captured_scope": True, "alive_target_change_aborts_precommit": True}
    finally:
        web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;")
        web.close_drawer()
        web.tab(data["id"]); web.results(data["total"])
        web.named(f"Close {source.name}")
        delete_fixture_project(web, project_id)
