"""Exercise dense row details with actual wheel and keyboard scrolling."""
from __future__ import annotations

import json
from pathlib import Path
import statistics
import uuid

from checks.analysis.detail_timeline import _copy_audit, _copy_notice, _string_filter
from checks.workspace.feedback import _clear, _settle
from fixture_cleanup import delete_fixture_project
from row_navigation import column_ids, open_project, wait_for


def _geometry(web, last_id: str) -> dict:
    return web.script("""
      const dialog=document.querySelector('.row-detail-dialog'),s=document.querySelector('.row-detail-scroll'),
        d=dialog.getBoundingClientRect(),r=s.getBoundingClientRect(),last=s.querySelector('[data-column-id="'+arguments[0]+'"]'),a=last.getBoundingClientRect(),
        b=last.querySelector('[aria-label^="Filter in "]:enabled'),br=b?.getBoundingClientRect(),list=s.querySelector('.row-fields').getBoundingClientRect();
      const heading=document.getElementById(dialog.getAttribute('aria-labelledby')),filename=heading.querySelector('.row-detail-filename'),
        row=heading.querySelector('.row-detail-number').getBoundingClientRect(),nav=dialog.querySelector('.row-detail-navigation').getBoundingClientRect();
      return {window:[innerWidth,innerHeight],dialog:{top:d.top,bottom:d.bottom,width:d.width,height:d.height},
        heading:{text:heading.textContent.trim(),fullFileName:filename.title,truncated:filename.scrollWidth>filename.clientWidth,
          actionsFit:nav.right<=d.right+1&&(row.right<=nav.left+1||row.bottom<=nav.top+1)},
        scroll:{top:s.scrollTop,height:s.clientHeight,total:s.scrollHeight,bottom:r.bottom,focused:document.activeElement===s},
        last:{top:a.top,bottom:a.bottom,visible:a.top>=r.top-1&&a.bottom<=r.bottom+1,
          clickable:!!br&&b.contains(document.elementFromPoint(br.left+br.width/2,br.top+br.height/2))},
        list:{top:list.top,bottom:list.bottom,height:list.height},
        shortHeights:[...s.querySelectorAll('.row-detail-field')].filter(e=>e.querySelector('.row-field-label')?.textContent.trim().startsWith('field_')).map(e=>e.getBoundingClientRect().height)};
    """, last_id)


def _wait_for_last_field(web, last_id: str, message: str) -> dict:
    return wait_for(lambda: _geometry(web, last_id),
                    lambda g: g["last"]["visible"] and g["last"]["clickable"], message)


def _wheel(web, delta: int) -> None:
    point = web.script("const r=document.querySelector('.row-detail-scroll').getBoundingClientRect();return {x:Math.round(r.left+r.width*.7),y:Math.round(r.top+r.height*.5)};")
    web.request("POST", web.route("actions"), {"actions": [{"type": "wheel", "id": f"dense-row-detail-wheel-{uuid.uuid4().hex}", "actions": [
        {"type": "scroll", **point, "deltaX": 0, "deltaY": delta, "duration": 0}]}]})


def verify_compact_detail(web, data, root: Path, evidence: Path, report: dict) -> None:
    long_value = ('Original text with "quotes", commas, spaces and a newline\n' + 'x' * 220 + '\n') * 36
    last_value = "LAST-18446744073709551615"
    records = []
    for row in range(2):
        record = {"id": "dense-row-0" if row == 0 else long_value}
        record.update({f"field_{index:02d}": f"short-{index:02d}" for index in range(64)})
        record["very_long"] = long_value if row == 0 else "ordinary"
        record["last_field"] = last_value if row == 0 else "other-last"
        records.append(record)
    source = root / f"dense-row-detail-{uuid.uuid4().hex[:8]}-{'W' * 96}.jsonl"
    source.write_text("".join(json.dumps(record) + "\n" for record in records), encoding="utf-8")
    case = web.command("create_project", {"path": str(source)})
    project_id = case["meta"]["id"]
    checks = []
    start = web.checkpoint()
    try:
        open_project(web, case["meta"]["name"])
        web.results(2)
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        columns = column_ids(detail)
        cell = web.node(f'.data-row[data-row-index="1"] [data-column-id="{columns["field_00"]}"]')
        web.script("arguments[0].focus({preventScroll:true});", cell)
        web.press("\ue007")
        wait_for(lambda: web.script("""
          const focused=document.querySelector('.row-detail-field.is-focus'), pane=document.querySelector('.row-detail-scroll');
          if (focused?.previousElementSibling?.querySelector('.row-field-value')?.textContent !== arguments[0]) return false;
          const {top,bottom}=focused.getBoundingClientRect(), box=pane.getBoundingClientRect();
          return top>=box.top-1 && bottom<=box.bottom+1;
        """, long_value), bool, "the focused field stays visible after a large preceding value arrives")
        web.named("Close", ".row-detail-dialog")
        for height in (827, 620):
            web.request("POST", web.route("window/rect"), {"width": 1280, "height": height})
            opened = web.checkpoint()
            clicked = web.script("return document.querySelector('.data-row .stickyData').closest('[data-column-id]').dataset.columnId;")
            web.click(web.script("return document.querySelector('.data-row .stickyData');"))
            wait_for(lambda: web.script("return document.querySelectorAll('.row-detail-field').length;"), lambda count: count == len(columns), "all67 detail fields render")
            _settle(web)
            requested = {column for entry in web.trace(after=opened) if entry["name"] == "get_row_cells"
                         for column in entry["request"]["columnIds"]}
            assert columns["very_long"] not in requested, "An offscreen truncated field waits until it is revealed"
            assert not web.script("return !!document.querySelector('.row-detail-field[data-column-id=\"'+arguments[0]+'\"] dd');",
                                  columns["very_long"]), "Offscreen unread fields keep only their labels"
            assert clicked not in requested, "The clicked complete cell reuses its exact cached value"
            before = _geometry(web, columns["last_field"])
            assert not web.script("return !!document.querySelector('[aria-label=\"Copy field_48\"]');"), "Offscreen values need no action buttons"
            if height == 620:
                web.press("\ue010")  # End before the long value arrives
                wait_for(lambda: web.script("""
                  const pane=document.querySelector('.row-detail-scroll');
                  return pane.querySelector('[data-column-id="'+arguments[0]+'"] .row-field-value')?.textContent===arguments[1]
                    && Math.abs(pane.scrollHeight-pane.clientHeight-pane.scrollTop)<=1;
                """, columns["very_long"], long_value), bool, "End keeps the last field visible as preceding values wrap")
                web.press("\ue011")
                _settle(web)
            copy = web.node('.row-detail-dialog [aria-label="Copy field_00"]')
            assert web.script("arguments[0].focus();return document.activeElement===arguments[0];", copy)
            _wheel(web, 900)
            wait_for(lambda: _geometry(web, columns["last_field"])["scroll"],
                     lambda pane: pane["top"] > before["scroll"]["top"] and pane["focused"],
                     "Wheel scrolling moves focus from the hidden Copy action to Row fields")
            assert before["dialog"]["top"] >= -1 and before["dialog"]["bottom"] <= before["window"][1] + 1, before
            assert before["heading"] == {"text": f"{source.name} - #1", "fullFileName": source.name,
                "truncated": True, "actionsFit": True}, before["heading"]
            assert before["scroll"]["height"] > 0 and before["scroll"]["total"] > before["scroll"]["height"], before
            assert len(before["shortHeights"]) == 64 and statistics.median(before["shortHeights"]) <= 36, before
            for _ in range(18):
                current = _geometry(web, columns["last_field"])
                if current["last"]["visible"]:
                    # Revealing the bottom queues its truncated field lazily.
                    # Its full text can increase height and move the last row.
                    wait_for(lambda: web.script("return document.querySelector(arguments[0])?.querySelector('.row-field-value')?.textContent;", f'.row-detail-field[data-column-id="{columns["very_long"]}"]'),
                        lambda value: value == long_value, "scrolling reveals and loads the full long field")
                    assert web.script("return !!document.querySelector('.row-detail-dialog [aria-label=\"Copy very_long\"]:enabled');")
                    _settle(web)
                    if _geometry(web, columns["last_field"])["last"]["visible"]:
                        break
                _wheel(web, 900)
                _settle(web)
            wheel_end = _wait_for_last_field(web, columns["last_field"], "Wheel exposes a clickable last detail field")
            web.screenshot(evidence / f"dense-detail-wheel-{height}.png")
            scroll = web.element('[aria-label="Row fields"]')
            assert web.script("return arguments[0].tabIndex;", scroll) == 0
            web.script("arguments[0].focus();", scroll)
            web.press("\ue011")  # Home
            wait_for(lambda: _geometry(web, columns["last_field"]), lambda g: g["scroll"]["top"] <= 1, "Home returns to the first detail field")
            web.press("\ue00f")  # PageDown
            wait_for(lambda: _geometry(web, columns["last_field"]), lambda g: g["scroll"]["top"] > 0, "PageDown scrolls the modal rather than the table")
            web.press("\ue010")  # End
            _settle(web)
            keyboard_end = _wait_for_last_field(web, columns["last_field"], "End exposes a clickable last detail field")
            assert web.script("return [...document.querySelectorAll('.row-field-actions button')].every(e=>!e.textContent.trim());"), "Field actions are compact icons with accessible names"
            assert not web.script("return !!document.querySelector('.row-detail-dialog [aria-label^=\"Filter out \"]');")
            web.screenshot(evidence / f"dense-detail-last-{height}.png")
            checks.append({"height": height, "before": before, "wheel_end": wheel_end, "keyboard_end": keyboard_end})
            if height == 827:
                first = web.script("""
                  const link=document.querySelector('.row-detail-dialog a.row-detail-number');
                  link.focus();
                  link.dispatchEvent(new KeyboardEvent('keydown',{key:'Tab',shiftKey:true,bubbles:true,cancelable:true}));
                  document.querySelector('.row-detail-scroll').dispatchEvent(new WheelEvent('wheel',{deltaY:-100,bubbles:true}));
                  return link.textContent;
                """)
                _settle(web)
                assert web.script("return document.activeElement.matches('a.row-detail-number')"), "A wheel gesture supersedes pending Shift+Tab"
                web.press("\ue004", modifier="shift")
                wait_for(lambda: web.script("return document.activeElement.getAttribute('aria-label');"),
                    lambda label: label == "First / Last Seen for last_field", "Shift+Tab wraps within the row inspector")
                web.press("\ue004")
                wait_for(lambda: web.script("return document.activeElement.textContent;"),
                    lambda label: label == first, "Tab returns from the last field action to the first enabled control")
                web.named("Close", ".row-detail-dialog")
        _copy_audit(web)
        try:
            web.named("Copy very_long", ".row-detail-dialog")
            _copy_notice(web, "Copied very_long.")
            values = web.script("return window.__detailCopyAudit.values;")
            assert values and all(value == long_value for value in values), [len(value) for value in values]
        finally:
            web.script("window.__detailCopyAudit?.restore();delete window.__detailCopyAudit;")
        web.script("document.querySelector('[aria-label=\"Row fields\"]').focus();")
        web.press("\ue010")
        _settle(web)
        _wait_for_last_field(web, columns["last_field"], "last field actions remain reachable after copying")
        target = web.node('.row-detail-dialog [aria-label="Filter in last_field"]')
        web.tap(target)
        web.applied(projectId=project_id, condition=_string_filter(columns["last_field"], last_value))
        web.results(1)
        assert not web.script("return !!document.querySelector('.row-detail-dialog');")
        _clear(web, 2)
        assert not any(entry["name"] == "surrounding_rows" for entry in web.trace(after=start))
        report["compact_row_detail"] = {"fields": len(columns), "short_fields": 64, "long_characters": len(long_value),
            "sizes": checks, "cached_clicked_cell_without_io": True,
            "offscreen_long_field_deferred": True,
            "scroll_inputs": "Trusted WebDriver wheel, Home, PageDown and End; no assigned scroll offsets"}
    finally:
        if web.script("return !!document.querySelector('.row-detail-dialog');"):
            web.named("Close", ".row-detail-dialog")
        web.request("POST", web.route("window/rect"), {"width": 1280, "height": 827})
        web.close_drawer()
        web.tab(data["id"])
        web.results(data["total"])
        web.named(f"Close {source.name}")
        delete_fixture_project(web, project_id)
        open_project(web, data["name"])
        web.results(data["total"])
