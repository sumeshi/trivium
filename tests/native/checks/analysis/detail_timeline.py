"""Native row-detail and sparse timeline regressions for investigation refinements."""
from __future__ import annotations

import json
from pathlib import Path
import uuid

from checks.table.column_pin import _key
from checks.workspace.feedback import _clear, _settle
from fixture_cleanup import delete_fixture_project
from checks.workspace.refinement import _scope
from row_navigation import open_project, wait_for
from runtime import context_click


CELL_SEARCH_QUERY = 'evidence-alpha | "evidence\nkeep"'


def _field(web, column_id: str):
    return web.node(f'.row-detail-field[data-column-id="{column_id}"]')


def _open_detail(web) -> None:
    web.click(web.script("return document.querySelector('.data-row .stickyData');"))
    wait_for(lambda: web.script("return !!document.querySelector('.row-detail-dialog');"), bool, "actual row detail opens")


def _detail_position(web, filename: str, position: int, total: int, source_row: int) -> None:
    expected = f"{position}/{total}"
    expected_title = f"{filename} - #{source_row}"
    observed = wait_for(lambda: web.script(r"""
      const counter=document.querySelector('.row-detail-position');
      if(!counter)return null;
      const dialog=counter.closest('.row-detail-dialog');
      const previous=counter.previousElementSibling,next=counter.nextElementSibling;
      const [left,center,right]=[previous,counter,next].map(element=>element.getBoundingClientRect());
      return {counter:counter.textContent.replace(/\s/g,''),
        title:document.getElementById(dialog.getAttribute('aria-labelledby'))?.textContent.trim(),
        previous:previous.getAttribute('aria-label'), next:next.getAttribute('aria-label'),
        aligned:left.right<=center.left+1&&center.right<=right.left+1,
        previousDisabled:previous.disabled, nextDisabled:next.disabled};
    """), lambda value: value and value["counter"] == expected and value["title"] == expected_title,
         f"row detail shows source row #{source_row} at result {expected}")
    assert web.script("return document.querySelector('.row-detail-title a')?.textContent") == f"#{source_row}"
    assert observed["previous"] == "Previous row" and observed["next"] == "Next row" and observed["aligned"], observed
    assert observed["previousDisabled"] == (position == 1) and observed["nextDisabled"] == (position == total), observed


def _open_cell_menu(web, column_id: str):
    cell = web.node(f'.data-row[data-row-index="0"] button[data-column-id="{column_id}"]')
    point = web.script("""
      const cell=arguments[0], r=cell.getBoundingClientRect(), v=document.querySelector('.virtual-viewport').getBoundingClientRect();
      const x=Math.round((Math.max(r.left,v.left)+Math.min(r.right,v.right))/2), y=Math.round((r.top+r.bottom)/2);
      return {x,y,hit:cell.contains(document.elementFromPoint(x,y))};
    """, cell)
    assert point.pop("hit"), "The source cell must be reachable for a trusted context click"
    method = context_click(web, point)
    wait_for(lambda: web.script("return !!document.querySelector('.cell-context-menu');"), bool, "right-click opens the real cell menu")
    return method


def _copy_audit(web) -> None:
    assert web.script("""
      const clip=navigator.clipboard,write=clip?.writeText,exec=document.execCommand;
      window.__detailCopyAudit={values:[],restore(){if(clip&&write)Object.defineProperty(clip,'writeText',{value:write,configurable:true,writable:true});document.execCommand=exec;}};
      if(clip&&write)Object.defineProperty(clip,'writeText',{configurable:true,writable:true,value:function(text){window.__detailCopyAudit.values.push(text);return write.call(clip,text);}});
      document.execCommand=function(command,...args){
        if(command!=='copy')return exec.call(document,command,...args);
        const fallback=document.activeElement?.value??[...document.querySelectorAll('textarea')].at(-1)?.value??getSelection().toString();
        let text;
        // The textarea normalizes CRLF in its value. The target's copy handler
        // writes the exact text before this event bubbles to the document.
        const observe=event=>{if(event.defaultPrevented)text=event.clipboardData?.getData('text/plain');};
        document.addEventListener('copy',observe);
        try{return exec.call(document,command,...args);}
        finally{document.removeEventListener('copy',observe);window.__detailCopyAudit.values.push(text??fallback);}
      };
      return true;
    """), "Copy audit must forward to the actual clipboard implementation"


def _copy_notice(web, message: str) -> None:
    notice = wait_for(lambda: web.script("""
      const toast=document.querySelector('.background-notices .toast.success[role=status]');
      if(!toast)return null;
      const host=toast.parentElement,rect=toast.getBoundingClientRect();
      return {message:toast.textContent.trim(),fixed:getComputedStyle(host).position==='fixed',
        right:rect.left>=innerWidth/2,bottom:rect.top>=innerHeight/2};
    """), lambda value: value and value["message"] == message, "copy succeeds in the existing bottom-right notification")
    assert notice["fixed"] and notice["right"] and notice["bottom"], notice
    assert not web.script("return !!document.querySelector('.row-detail-copy-status');"), "Clipboard feedback must not add a status row to the dialog"


def _detail_layout(web) -> dict:
    return web.script("""
      return Object.fromEntries(['.row-detail-dialog','.cell-dialog-header','.row-detail-scroll','.row-fields']
        .map(selector=>{const r=document.querySelector(selector).getBoundingClientRect();
          return [selector,[r.x,r.y,r.width,r.height].map(n=>Math.round(n*100)/100)];}));
    """)


def _field_action_affordance(web, column_id: str) -> None:
    point = web.script("const r=document.querySelector('.cell-dialog-header h3').getBoundingClientRect();document.querySelector('.row-detail-dialog [aria-label=Close]').focus();return {x:Math.round(r.left+r.width/2),y:Math.round(r.top+r.height/2)};")
    web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "detail-action-hover",
        "parameters": {"pointerType": "mouse"}, "actions": [{"type": "pointerMove", **point, "duration": 0, "origin": "viewport"}]}]})
    initial = web.script("""
      return {accessible:matchMedia('(hover: none), (pointer: coarse), (prefers-contrast: more), (forced-colors: active)').matches,
        opacity:[...document.querySelectorAll('.row-field-actions button:not(:disabled)')].map(e=>Number(getComputedStyle(e).opacity))};
    """)
    assert initial["opacity"] and all(value == 1 if initial["accessible"] else 0 < value < 1 for value in initial["opacity"]), initial
    button = web.script("return arguments[0].querySelector('.row-field-actions button:not(:disabled)');", _field(web, column_id))
    web.script("arguments[0].focus();", button)
    assert web.script("return Number(getComputedStyle(arguments[0]).opacity);", button) == 1, "Keyboard focus reveals the field action clearly"
    web.script("document.querySelector('.row-detail-dialog [aria-label=Close]').focus();")
    point = web.script("const r=arguments[0].getBoundingClientRect();return {x:Math.round(r.left+r.width/2),y:Math.round(r.top+r.height/2)};", button)
    web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "detail-action-hover",
        "parameters": {"pointerType": "mouse"}, "actions": [{"type": "pointerMove", **point, "duration": 0, "origin": "viewport"}]}]})
    assert web.script("return Number(getComputedStyle(arguments[0]).opacity);", button) == 1, "Hover reveals the field action clearly"


def _missing_cell_actions(web, project_id: str, filename: str, column_id: str, total: int) -> None:
    before = web.query()

    def context(row_index: int) -> None:
        cell = web.node(f'.data-row[data-row-index="{row_index}"] button[data-column-id="{column_id}"]')
        web.script("""
          const cell=arguments[0],rect=cell.getBoundingClientRect();
          cell.dispatchEvent(new MouseEvent('contextmenu', {
            bubbles:true,cancelable:true,button:2,clientX:rect.left+2,clientY:rect.top+2
          }));
        """, cell)
        _settle(web)

    context(1)
    nearby = "Show nearby events…"
    assert web.script("""
      return [...document.querySelectorAll('[aria-label="Row actions"] [role=menuitem]:not(:disabled)')]
        .map(button=>button.textContent.trim());
    """) == [nearby], "A missing value can expose row actions when the row has a datetime column"
    assert not web.script("return !!document.querySelector('.row-detail-dialog');")
    assert web.query() == before

    context(2)
    actions = web.script("return [...document.querySelectorAll('.cell-context-menu [role=menuitem]')].map(e=>({label:e.textContent.trim(),disabled:e.disabled}));")
    assert actions and [action["label"] for action in actions if not action["disabled"]] == ["Copy value", nearby], actions
    assert web.query() == before, "Inspecting NULL must not add a filter or replace the search"
    def focused_item():
        return web.script("return document.activeElement?.closest('.cell-context-menu')&&document.activeElement.textContent.trim();")

    def press_menu_key(key):
        web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "cell-menu", "actions": [
            {"type": "keyDown", "value": key}, {"type": "keyUp", "value": key}]}]})

    wait_for(focused_item, lambda text: text == "Copy value", "the NULL menu focuses its first enabled action")
    for key, label in [("\ue015", nearby), ("\ue013", "Copy value"), ("\ue010", nearby), ("\ue011", "Copy value")]:
        press_menu_key(key)
        wait_for(focused_item, lambda text: text == label, "menu navigation skips disabled actions")
    _copy_audit(web)
    selector = f'.data-row[data-row-index="2"] button[data-column-id="{column_id}"]'
    try:
        press_menu_key("\ue007")
        _copy_notice(web, "Copied cell value.")
        copied = web.script("return window.__detailCopyAudit.values;")
        assert copied and all(value == "null" for value in copied), "Enter copies the exact explicit null spelling"
        wait_for(lambda: web.script("""
          return !document.querySelector('.cell-context-menu') && document.activeElement===document.querySelector(arguments[0]);
        """, selector), bool, "Keyboard copy closes its menu and restores its source cell")
        assert web.query() == before, "Keyboard copy must not change the investigation query"
    finally:
        web.script("window.__detailCopyAudit?.restore();delete window.__detailCopyAudit;")

    web.drawer("Groups")
    context(2)
    press_menu_key("\ue00c")
    wait_for(lambda: web.script("""
      return !document.querySelector('.cell-context-menu')
        && !!document.querySelector('#analysis-drawer')
        && document.activeElement === document.querySelector(arguments[0]);
    """, selector), bool, "Escape closes the cell menu and restores its source cell while Groups stays open")
    web.close_drawer()

    context(2)
    web.click(web.node(f'.data-row[data-row-index="1"] button[data-column-id="{column_id}"]'))
    _detail_position(web, filename, 2, total, 2)
    assert not web.script("return !!document.querySelector('.cell-context-menu');"), "A normal cell click dismisses the preceding NULL menu"
    wait_for(lambda: web.script("return arguments[0].querySelector('[data-value-kind=\"missing\"]')?.textContent;", _field(web, column_id)),
             lambda value: value == "Missing field", "normal left-click still opens the missing field's row details")
    web.named("Close", ".row-detail-dialog")
    wait_for(lambda: web.script("return !document.querySelector('.row-detail-dialog');"), bool, "missing-cell row details close")
    assert web.query() == before and before["projectId"] == project_id


def _details(web, project_id: str, filename: str, columns: dict[str, str], first_row: dict, total: int, evidence: Path) -> dict:
    message = first_row["message"]
    checkpoint = web.checkpoint()
    _missing_cell_actions(web, project_id, filename, columns["id"], total)
    _open_detail(web)
    wait_for(lambda: web.script("return document.querySelector(arguments[0])?.querySelector('.row-field-value')?.textContent;", f'.row-detail-field[data-column-id="{columns["message"]}"]'), lambda value: value == message, "truncated message is fetched and shown in full")
    _detail_position(web, filename, 1, total, 1)
    assert not web.script("return [...document.querySelectorAll('.row-detail-dialog button,.row-detail-dialog select,.row-detail-dialog label')].some(e=>/around|neighbor|surround/i.test(e.textContent));")
    hidden = f'.row-detail-field[data-column-id="{columns["hidden_value"]}"]'
    assert not web.script("return !!document.querySelector(arguments[0])", hidden)
    web.screenshot(evidence / "row-detail-visible.png")
    web.named("Show hidden columns", ".cell-dialog-header")
    wait_for(lambda: web.script("return document.querySelector(arguments[0])?.querySelector('.row-field-value')?.textContent", hidden),
             lambda text: text == "  hidden first line\nsecond\nthird\nlast  ", "revealing a hidden column loads its full value")
    fields = web.script("return [...document.querySelectorAll('.row-detail-field')].map(e=>{const s=getComputedStyle(e);return {column:e.dataset.columnId,borders:[s.borderTopWidth,s.borderRightWidth,s.borderBottomWidth,s.borderLeftWidth].map(parseFloat)};});")
    assert len(fields) == len(columns) and all(any(width > 0 for width in item["borders"]) for item in fields), fields
    assert web.script("return arguments[0].querySelector('.row-field-value').textContent;", _field(web, columns["huge"])) == "18446744073709551615"
    assert web.script("return arguments[0].querySelector('button[aria-label^=\"Filter in \"]').disabled;", _field(web, columns["nullable"]))
    _field_action_affordance(web, columns["id"])
    _copy_audit(web)
    try:
        expected_row = "\n".join(f"{label}: {'null' if first_row[label] is None else first_row[label]}"
                                 for label in columns if label in first_row)
        assert web.script("""
          const label = field => field.querySelector('.row-field-label');
          return label(arguments[0]).textContent === 'hidden_value'
            && getComputedStyle(label(arguments[0])).color !== getComputedStyle(label(arguments[1])).color;
        """, _field(web, columns["hidden_value"]), _field(web, columns["id"]))
        assert not web.script("return !!document.querySelector('.data-header [data-column-id=\"'+arguments[0]+'\"]');",
                              columns["hidden_value"])
        layout = _detail_layout(web)
        before = web.checkpoint()
        web.named("Copy all fields", ".cell-dialog-header")
        _copy_notice(web, "Copied all fields.")
        assert _detail_layout(web) == layout, "Copy feedback must not move the dialog header or fields"
        copied = web.script("return window.__detailCopyAudit.values;")
        assert copied and all(value == expected_row for value in copied), [len(value) for value in copied]
        reads = [entry for entry in web.trace(after=before) if entry["name"] == "get_row_cells"]
        assert len(reads) == 1 and reads[0]["requestId"] and "result" in reads[0], reads
        assert reads[0]["request"] == {"projectId": project_id, "rowIndex": 0}, reads
        assert web.script("return !!document.querySelector('.row-detail-dialog');")
        for label, expected in (("message", message), ("huge", "18446744073709551615")):
            before = len(web.script("return window.__detailCopyAudit.values;"))
            available = web.script("return [...document.querySelectorAll('.row-detail-dialog button')].map(e=>({label:e.getAttribute('aria-label'),text:e.textContent.trim(),disabled:e.disabled}));")
            assert any(button['label'] == f'Copy {label}' and not button['disabled'] for button in available), available
            if label == 'huge':
                button = web.node(f'.row-detail-dialog [aria-label="Copy {label}"]')
                web.script("arguments[0].focus();", button)
                web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "detail-copy-keyboard", "actions": [
                    {"type": "keyDown", "value": "\ue007"}, {"type": "keyUp", "value": "\ue007"}]}]})
            else:
                web.named(f"Copy {label}", ".row-detail-dialog")
            _copy_notice(web, f"Copied {label}.")
            assert web.script("return !!document.querySelector('.row-detail-dialog');"), 'Copy must keep the row dialog open'
            copied = web.script("return window.__detailCopyAudit.values.slice(arguments[0]);", before)
            assert copied and all(value == expected for value in copied), (label, copied)
        web.screenshot(evidence / "followup-row-detail.png")
    finally:
        web.script("window.__detailCopyAudit?.restore();delete window.__detailCopyAudit;")
    _detail_position(web, filename, 1, total, 1)
    web.named("Next row", ".row-detail-navigation")
    _detail_position(web, filename, 2, total, 2)
    assert web.script("return !!document.querySelector(arguments[0])", hidden)
    web.named("Show visible columns only", ".cell-dialog-header")
    assert not web.script("return !!document.querySelector(arguments[0])", hidden)
    web.named("Show hidden columns", ".cell-dialog-header")
    web.named("Previous row", ".row-detail-navigation")
    _detail_position(web, filename, 1, total, 1)
    web.named("Filter in message", ".row-detail-dialog")
    web.applied(projectId=project_id, condition={"column": columns["message"], "op": "eq", "values": [message], "negated": False})
    web.results(1)
    assert not web.script("return !!document.querySelector('.row-detail-dialog');")
    _clear(web, total)
    _open_detail(web)
    assert not web.script("return !!document.querySelector(arguments[0])", hidden)
    wait_for(lambda: web.script("return document.querySelector(arguments[0])?.querySelector('.row-field-value')?.textContent;", f'.row-detail-field[data-column-id="{columns["message"]}"]'),
        lambda value: value == message, "visible long field finishes laying out before clicking another field")
    _settle(web)
    web.named("Filter in empty", ".row-detail-dialog")
    web.applied(projectId=project_id, condition={"column": columns["empty"], "op": "eq", "values": [""], "negated": False})
    web.results(1)
    _clear(web, total)
    _scope(web, "nullable")
    _settle(web)
    left = web.script("return document.querySelector('.virtual-viewport').scrollLeft;")
    context_input = _open_cell_menu(web, columns["message"])
    _settle(web)
    assert web.script("return document.querySelector('.virtual-viewport').scrollLeft;") == left, "Right-click must not pan a partly visible column and dismiss its menu"
    assert not web.script("return !!document.querySelector('.row-detail-dialog');"), "A context click must not open row details"
    labels = web.script("return [...document.querySelectorAll('.cell-context-menu [role=menuitem]')].map(e=>e.textContent.trim());")
    assert "Search" in labels and "View details" not in labels, labels
    filter_out = {"column": columns["message"], "op": "ne", "values": [message], "negated": False}
    web.named("Filter out", '[aria-label="Cell actions"]')
    web.applied(projectId=project_id, condition=filter_out)
    web.results(total - 1)
    _open_detail(web)
    _detail_position(web, filename, 1, total - 1, 2)
    web.named("Next row", ".row-detail-navigation")
    _detail_position(web, filename, 2, total - 1, 3)
    web.script("document.querySelector('.row-detail-dialog [aria-label=\"Previous row\"]').focus();")
    _key(web, "\ue007")
    _detail_position(web, filename, 1, total - 1, 2)
    assert web.script("return document.querySelector('.row-detail-dialog').contains(document.activeElement);")
    back = web.node('[aria-label="Back"][title="Previous rules (Alt+Left)"]')
    assert not web.script("return arguments[0].disabled;", back)
    web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "detail-history-key", "actions": [
        {"type": "keyDown", "value": "\ue00a"}, {"type": "keyDown", "value": "\ue012"},
        {"type": "keyUp", "value": "\ue012"}, {"type": "keyUp", "value": "\ue00a"}]}]})
    _settle(web)
    assert not web.script("return arguments[0].disabled;", back), "The modal blocks the background history shortcut"
    assert web.query()["condition"] == filter_out
    web.named("Close", ".row-detail-dialog")
    _settle(web)
    # WebKit on Xvfb can miss successive native right clicks. The
    # trusted click above covers pointer routing and the menu's scroll behavior.
    search_cell = web.node(f'.data-row[data-row-index="2"] button[data-column-id="{columns["message"]}"]')
    web.script("""
      const cell=arguments[0],rect=cell.getBoundingClientRect();
      cell.dispatchEvent(new MouseEvent('contextmenu', {
        bubbles:true,cancelable:true,button:2,clientX:rect.left+2,clientY:rect.top+2
      }));
    """, search_cell)
    web.named("Search", '[aria-label="Cell actions"]')
    literal = {"column": "", "op": "contains", "values": [CELL_SEARCH_QUERY], "negated": False}
    web.applied(projectId=project_id, search="", searchColumns=[columns["nullable"]],
                condition={"kind": "and", "children": [filter_out, literal]})
    assert web.results(1)["rows"][0]["id"] == 4, "Search matches the literal value in the selected scope"
    assert web.script("""
      return document.querySelector('[aria-label="Search rows"]').value === ""
        && !document.querySelector('.cell-context-menu,.row-detail-dialog');
    """), "Search leaves the query untouched and closes the menu"
    _open_detail(web)
    _detail_position(web, filename, 1, 1, 4)
    web.named("Close", ".row-detail-navigation")
    _clear(web, total)
    requests = web.trace(after=checkpoint)
    assert not any(entry["name"] == "surrounding_rows" for entry in requests), requests
    full_reads = [entry for entry in requests if entry["name"] == "get_cell" and entry["request"].get("columnId") == columns["message"]]
    assert full_reads and all(entry["requestId"] for entry in full_reads), full_reads
    return {"fields_have_borders": True, "full_long_value_and_integer_copy": True,
        "full_row_copy_preserves_hidden_fields_null_empty_and_line_endings": True,
        "missing_fields_omitted_from_row_copy": True, "owned_full_row_reads": len(reads),
        "clipboard_audit": "Payload recorded while forwarding to the actual clipboard implementation",
        "copy_feedback_uses_bottom_right_toast_without_layout_shift": True,
        "field_actions_reveal_on_hover_and_keyboard_focus": True,
        "exact_in_out_filters": True, "filter_out_uses_cell_context_menu": True, "context_input": context_input,
        "cell_search_preserves_scope_and_rules": True, "result_position_between_detail_arrows": True,
        "missing_cell_only_offers_row_actions": True, "missing_cell_left_click_detail": True,
        "null_cell_keeps_copy_without_search_or_filters": True,
        "null_cell_focus_and_enter_copy": True,
        "right_click_preserves_horizontal_position": True, "empty_string_filter": True, "nullable_filter_disabled": True,
        "surrounding_rows_requests": 0, "owned_full_cell_reads": len(full_reads)}


def _verify_timeline_pan_focus(web) -> None:
    left = web.node('.timeline-panel [aria-label="Pan left"]')
    right = web.node('.timeline-panel [aria-label="Pan right"]')
    web.script("document.querySelector('.timeline-panel [aria-label=\"Zoom in\"]').focus();")
    _key(web, "\ue007")
    wait_for(lambda: web.script("return !arguments[0].disabled&&!arguments[1].disabled;", left, right),
             bool, "zooming in allows panning both ways")
    web.script("arguments[0].focus();", left)
    for trigger, opposite in ((left, right), (right, left)):
        for _ in range(8):
            _key(web, "\ue007")
            _settle(web)
            if web.script("return arguments[0].disabled;", trigger):
                break
        assert web.script("""
          return arguments[0].disabled&&!arguments[1].disabled&&document.activeElement===arguments[1];
        """, trigger, opposite), "panning to a timeline endpoint focuses the available direction"
    web.named("Show all", ".analysis-drawer")
    wait_for(lambda: web.script("""
      return document.querySelector('.timeline-panel').getAttribute('aria-busy')==='false'
        &&Number(document.querySelector('.timeline-chart')?.dataset.outside??-1)===0;
    """), bool, "restoring the full timeline finishes")


def _timeline(web, project_id: str, evidence: Path) -> dict:
    web.drawer("Timeline")
    heading = web.script("const e=document.querySelector('#analysis-tool-label'),r=e.getBoundingClientRect(),t=document.querySelector('.analysis-tabs').getBoundingClientRect();return {tag:e.tagName,label:e.textContent.trim(),clickable:!!e.closest('button,a,summary,[role=button]'),aboveTabs:r.bottom<=t.top+1};")
    assert heading == {"tag": "H3", "label": "Analyze", "clickable": False, "aboveTabs": True}, heading
    wait_for(lambda: web.script("return !!document.querySelector('.timeline-chart');"), bool, "real timestamp histogram opens")
    web.named("Show all", ".analysis-drawer")
    wait_for(lambda: web.script("return Number(document.querySelector('.timeline-chart')?.dataset.outside??-1);"), lambda count: count == 0, "all sparse and dense events included")
    toolbar = web.script("""
      const buttons=[...document.querySelectorAll('.timeline-actions > button.timeline-view-toggle')],toggle=buttons[0];
      const all=document.querySelector('.timeline-actions > [aria-label="Show all events"]');
      if(!toggle||!all)return null;
      const t=toggle.getBoundingClientRect(),a=all.getBoundingClientRect();
      return {count:buttons.length,label:toggle.getAttribute('aria-label'),text:toggle.textContent.trim(),
        aligned:Math.abs((t.top+t.bottom-a.top-a.bottom)/2)<=1};
    """)
    assert toolbar == {"count": 1, "label": "Show tags", "text": "", "aligned": True}, toolbar
    legend = web.script("const legend=document.querySelector('.timeline-legend'),chart=document.querySelector('.timeline-chart');return {labels:[...legend.children].map(e=>e.textContent),below:legend.getBoundingClientRect().top>=chart.getBoundingClientRect().bottom-1};")
    assert legend == {"labels": ["Critical", "Suspicious", "Safe", "Unflagged"], "below": True}, legend
    assert not web.script("return !!document.querySelector('.timeline-summary,.timeline-help,.timeline-notice');"), "An inclusive valid timeline has no redundant count or help row"
    marker = wait_for(lambda: web.script("return document.querySelector('.timeline-flag-marker[data-flag=\"critical\"][data-count=\"1\"]');"), bool, "single flagged event has a visible presence marker")
    geometry = web.script("const e=arguments[0],r=e.getBoundingClientRect(),s=getComputedStyle(e);return {width:r.width,height:r.height,opacity:s.opacity,display:s.display,bucket:e.dataset.bucketIndex};", marker)
    assert geometry["width"] >= 4 and geometry["height"] >= 4 and geometry["opacity"] == "1" and geometry["display"] != "none", geometry
    ticks = web.script("""
      return [...document.querySelectorAll('.timeline-axis-tick')].map(e=>{
        const r=e.getBoundingClientRect();
        return {text:e.textContent,title:e.querySelector('title')?.textContent,left:r.left,right:r.right};
      });
    """)
    assert len(ticks) == 5 and all(tick["text"].strip() and tick["title"] for tick in ticks), ticks
    assert all(a["right"] < b["left"] for a, b in zip(ticks, ticks[1:])), ticks
    window = web.script("return document.querySelector('.timeline-window-range').textContent;")
    assert "2026" in window and "123456789" in window, window
    index = geometry["bucket"]
    wait_for(lambda: web.script("return document.querySelector('.timeline-bucket-detail')?.dataset.bucketIndex;"), lambda value: value == index, "the flagged bucket is inspectable by default")
    bucket = web.script("const e=document.querySelector('.timeline-bucket[data-bucket-index=\"'+arguments[0]+'\"]');return {total:Number(e.dataset.count),critical:Number(e.dataset.critical),title:e.querySelector('title').textContent};", index)
    details = web.script("return {start:document.querySelector('.timeline-bucket-start').textContent,end:document.querySelector('.timeline-bucket-end').textContent,counts:[...document.querySelectorAll('.timeline-detail-count')].map(e=>({flag:e.dataset.flag,count:Number(e.dataset.count)}))};")
    assert bucket["total"] == bucket["critical"] == 1 and sum(item["count"] for item in details["counts"]) == 1, (bucket, details)
    assert [item["flag"] for item in details["counts"]] == ["critical", "suspicious", "safe", "unflagged"], details
    assert details["start"] in bucket["title"] and details["end"] in bucket["title"], (bucket, details)
    reads_before = web.checkpoint()
    web.script("document.querySelector('.timeline-svg').focus();")
    web.request("POST", web.route("actions"), {"actions": [{"type": "key", "id": "timeline-detail-inspect", "actions": [
        {"type": "keyDown", "value": "\ue012"}, {"type": "keyUp", "value": "\ue012"}]}]})
    wait_for(lambda: web.script("return document.querySelector('.timeline-bucket-detail').dataset.bucketIndex;"),
        lambda value: value == str(max(0, int(index) - 1)), "keyboard inspection selects a neighboring interval")
    point = web.script("const r=arguments[0].getBoundingClientRect();return {x:Math.round((r.left+r.right)/2),y:Math.round((r.top+r.bottom)/2)};", marker)
    web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "timeline-detail-pointer", "parameters": {"pointerType": "mouse"}, "actions": [
        {"type": "pointerMove", **point, "duration": 0, "origin": "viewport"},
        {"type": "pointerMove", "x": 40, "y": 20, "duration": 0, "origin": "viewport"}]}]})
    _settle(web)
    assert web.script("return document.querySelector('.timeline-bucket-detail').dataset.bucketIndex;") == index
    assert not any(entry["name"] == "histogram" for entry in web.trace(after=reads_before)), "Inspecting intervals must not aggregate again"
    intervals = web.script("return document.querySelector('.bucket-list').closest('details').querySelector('summary');")
    web.click(intervals)
    aligned = web.script("const button=document.querySelector('.bucket-list button'),r=button.getBoundingClientRect(),mid=(r.top+r.bottom)/2;return {align:getComputedStyle(button).alignItems,offsets:[...button.children].map(e=>{const b=e.getBoundingClientRect();return Math.abs((b.top+b.bottom)/2-mid);})};")
    assert aligned["align"] == "center" and all(offset <= 1 for offset in aligned["offsets"]), aligned
    web.click(intervals)
    web.screenshot(evidence / "followup-single-flag-timeline.png")
    _verify_timeline_pan_focus(web)
    return {"separate_noninteractive_category": heading, "single_flag_marker": geometry,
        "axis_ticks": ticks, "exact_window_range": window, "bucket": bucket, "details": details,
        "keyboard_and_hover_inspection_without_requery": True}


def _timeline_tags(web, project_id: str) -> dict:
    def counts():
        return web.script("""
          const totals=new Map();
          for(const e of document.querySelectorAll('.timeline-tag-bar[data-tag][data-count]')){
            const count=Number(e.dataset.count),tag=e.dataset.tag;
            if(count)totals.set(tag,(totals.get(tag)??0)+count);
          }
          return Object.fromEntries(totals);
        """)

    checkpoint = web.checkpoint()
    web.named("Show tags", ".timeline-panel")
    complete = {"review": 2, "priority": 1}
    wait_for(counts, lambda value: value == complete, "Tag mode counts both labels on the same event")
    assert web.script("return !!document.querySelector('.timeline-tag-legend');")
    assert any(entry["name"] == "histogram" and entry["request"].get("tagBreakdown") is True
               for entry in web.trace(after=checkpoint)), "Tag mode must request the real histogram tag breakdown"

    point = web.script("""
      const bar=document.querySelector('.timeline-tag-bar[data-tag="priority"][data-count="1"]');
      const rect=bar.getBoundingClientRect(),svg=bar.ownerSVGElement.getBoundingClientRect();
      return {x:Math.round((rect.left+rect.right)/2),y:Math.round(svg.top+30)};
    """)
    web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "timeline-tags-pointer",
        "parameters": {"pointerType": "mouse"}, "actions": [
            {"type": "pointerMove", **point, "duration": 0, "origin": "viewport"}]}]})

    def detail():
        return web.script("""
          const pane=document.querySelector('.timeline-bucket-detail');
          return pane && {total:pane.querySelector('.timeline-detail-heading span')?.textContent?.trim(),
            tags:Object.fromEntries([...pane.querySelectorAll('.timeline-detail-count[data-tag][data-count]')]
              .map(e=>[e.dataset.tag,Number(e.dataset.count)]).filter(([,count])=>count>0))};
        """)

    overlap = {"review": 1, "priority": 1}
    inspected = wait_for(detail, lambda value: value and value["tags"] == overlap,
                         "one timeline bucket shows both tags on its single source event")
    assert inspected["total"] == "Total 1", inspected
    web.write('[aria-label="Search rows"]', '@tag:"priority"')
    web.applied(projectId=project_id, search='@tag:"priority"')
    web.results(1)
    wait_for(counts, lambda value: value == overlap, "Tag histogram follows the current row query")
    web.named("Show flags", ".timeline-panel")
    wait_for(lambda: web.script("return !!document.querySelector('.timeline-flag-marker[data-flag=\"critical\"][data-count=\"1\"]')"),
             bool, "Flags remain available after inspecting tags")
    return {"all_counts": complete, "selected_counts": overlap, "overlap_preserves_event_total": True,
        "single_icon_toggle_shows_the_opposite_action": True}


def verify_detail_timeline(web, data, root: Path, evidence: Path, report: dict) -> None:
    message = 'A long source value with "quotes", comma, colon: and newline\n' + "literal\\path and original text " * 24
    source = root / f"detail-timeline-{uuid.uuid4().hex[:8]}.jsonl"
    records = [{"id": f"row-{i:03d}", "timestamp": "2026-11-12T12:00:00.123456789Z" if i < 200 else
        "2026-11-12T12:00:10.987654321Z" if i == 200 else "2026-11-12T12:00:20.123456789Z",
        "message": message if i == 0 else f"ordinary-{i}", "huge": 18446744073709551615 if i == 0 else i,
        "nullable": None if i == 0 else "present", "empty": "" if i == 0 else "present"} for i in range(202)]
    records[0]["hidden_value"] = "  hidden first line\r\nsecond\rthird\nlast  "
    del records[1]["id"]
    records[2]["id"] = None
    records[1]["missing_in_first"] = "present"
    records[2]["message"] = CELL_SEARCH_QUERY
    records[3]["nullable"] = f"prefix {CELL_SEARCH_QUERY} suffix"
    records[5]["nullable"] = "prefix evidence\nkeep suffix"
    records[4]["message"] = "prefix evidence-alpha suffix"
    records[4]["nullable"] = "prefix evidence keep suffix"
    source.write_text("".join(json.dumps(row) + "\n" for row in records), encoding="utf-8")
    case = web.command("create_project", {"path": str(source)})
    project_id = case["meta"]["id"]
    hidden = next(column["id"] for column in case["meta"]["columns"] if column["label"] == "hidden_value")
    web.command("update_flag", {"projectId": project_id, "row_index": 0, "tags": ["review"]})
    web.command("update_flag", {"projectId": project_id, "row_index": 200, "flag": "critical", "tags": ["review", "priority"]})
    try:
        open_project(web, case["meta"]["name"])
        web.results(len(records))
        web.named("Choose visible columns")
        web.tap(web.node(f'#column-{hidden}'))
        web.named("Close visible columns", "#visible-column-menu")
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        columns = {column["label"]: column["id"] for column in detail["columns_meta"]}
        report["followup_detail"] = _details(web, project_id, source.name, columns, records[0], len(records), evidence)
        report["followup_timeline"] = _timeline(web, project_id, evidence)
        report["followup_timeline"]["tag_breakdown"] = _timeline_tags(web, project_id)
    finally:
        if web.script("return !!document.querySelector('.row-detail-dialog');"):
            web.named("Close", ".row-detail-dialog")
        web.close_drawer()
        web.tab(data["id"])
        web.results(data["total"])
        web.named(f"Close {source.name}")
        delete_fixture_project(web, project_id)
        open_project(web, data["name"])
        web.results(data["total"])
