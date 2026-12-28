"""Bound wide-table DOM while preserving logical keyboard and row operations."""
from __future__ import annotations

import csv
from pathlib import Path
import uuid

from checks.workspace.feedback import _settle
from fixture_cleanup import delete_fixture_project
from row_navigation import column_ids, open_project, wait_for
from checks.table.recycled_input import verify_recycled_inputs
from runtime import context_click


def _wheel(web, delta: int) -> None:
    point = web.script("const r=document.querySelector('.virtual-viewport').getBoundingClientRect();return {x:Math.round(r.left+r.width*.7),y:Math.round(r.top+80)};")
    previous = web.state()["scrollTop"]
    web.request("POST", web.route("actions"), {"actions": [{"type": "wheel", "id": f"wide-table-wheel-{uuid.uuid4().hex}", "actions": [
        {"type": "scroll", **point, "deltaX": 0, "deltaY": delta, "duration": 0}]}]})
    wait_for(web.state, lambda value: abs(value["scrollTop"] - previous - delta) <= 1, "trusted wheel advances the wide table")
    _settle(web)


def _horizontal_wheel(web, target: int) -> None:
    left = web.script("return document.querySelector('.virtual-viewport').scrollLeft;")
    point = web.script("const r=document.querySelector('.virtual-viewport').getBoundingClientRect();return {x:Math.round(r.left+r.width*.7),y:Math.round(r.top+80)};")
    web.request("POST", web.route("actions"), {"actions": [{"type": "wheel", "id": f"wide-horizontal-{uuid.uuid4().hex}", "actions": [
        {"type": "scroll", **point, "deltaX": target - left, "deltaY": 0, "duration": 0}]}]})
    wait_for(lambda: web.script("return document.querySelector('.virtual-viewport').scrollLeft;"),
        lambda value: abs(value - target) <= 1, "horizontal wheel reaches its requested offset without changing keyboard focus")
    _settle(web)
    assert abs(web.script("return document.querySelector('.virtual-viewport').scrollLeft;") - target) <= 1, "The footer must not feed the previous stored horizontal offset back after the frame"


def _geometry(web) -> dict:
    return web.script("""
      const viewport=document.querySelector('.virtual-viewport'),v=viewport.getBoundingClientRect(),
        headers=[...document.querySelectorAll('.data-header [data-column-id]')],rows=[...document.querySelectorAll('.data-row')];
      return {scrollLeft:viewport.scrollLeft,viewport:{left:v.left,right:v.right},rows:rows.length,
        headers:headers.map(e=>({id:e.dataset.columnId,left:e.getBoundingClientRect().left,right:e.getBoundingClientRect().right,frozen:e.dataset.frozen==='true'})),
        cellCounts:rows.map(e=>e.querySelectorAll(':scope>[data-column-id]').length),
        sourceColumns:rows.map(e=>[...e.querySelectorAll(':scope>[data-column-id]')].map(c=>c.dataset.columnId))};
    """)


def _clipped_header_context_menu(web) -> None:
    initial = web.state()["scrollLeft"]
    column = web.script("""
      const body=document.querySelector('.virtual-viewport'), header=document.querySelector('.table-header-scroll');
      const right=header.getBoundingClientRect().left+header.clientWidth;
      for(const sort of header.querySelectorAll('.column-heading[data-frozen=false] .column-sort')){
        const rect=sort.getBoundingClientRect(), center=rect.left+rect.width/2;
        if(center<=right+12)continue;
        body.scrollLeft+=center-right;
        return sort.closest('[data-column-id]').dataset.columnId;
      }
      return null;
    """)
    assert column, "A wide table must have a partly visible header after panning"
    selector = f'.column-heading[data-column-id="{column}"] .column-sort'
    try:
        _settle(web)
        point = web.script("""
          const sort=document.querySelector(arguments[0]), rect=sort.getBoundingClientRect();
          const header=document.querySelector('.table-header-scroll');
          const right=header.getBoundingClientRect().left+header.clientWidth;
          const x=Math.round((rect.left+right)/2), y=Math.round(rect.top+rect.height/2);
          return {x,y,clipped:rect.left<right&&right<rect.right,hit:sort.contains(document.elementFromPoint(x,y))};
        """, selector)
        assert point.pop("clipped") and point.pop("hit"), point
        left = web.state()["scrollLeft"]
        context_click(web, point)
        _settle(web)
        assert web.script("return !!document.querySelector('.column-context-menu');")
        assert web.state()["scrollLeft"] == left
        web.press("\ue00c")
        _settle(web)
        assert web.script("return !document.querySelector('.column-context-menu') && document.activeElement===document.querySelector(arguments[0]);", selector)
        assert web.state()["scrollLeft"] == left
    finally:
        if web.script("return !!document.querySelector('.column-context-menu');"):
            web.press("\ue00c")
        web.script("document.querySelector('.virtual-viewport').scrollLeft=arguments[0];", initial)
        _settle(web)


def _virtual_row_focus(web, last_column: str) -> None:
    last_row = web.script("""
      const view=document.querySelector('.virtual-viewport');
      const height=view.querySelector('.data-row').getBoundingClientRect().height;
      view.scrollTop=height*20;
      document.querySelector('.table-horizontal-scroll').focus({preventScroll:true});
      return 19+Math.floor(view.clientHeight/height);
    """)
    _settle(web)
    web.press("\ue004", modifier="shift")
    cell = f'.data-row[data-position="{last_row}"] button[data-column-id="{last_column}"]'
    wait_for(lambda: web.script("return document.activeElement.matches(arguments[0]);", cell), bool,
             "Shift+Tab from the scrollbar enters the last visible row")
    web.script("document.activeElement.closest('.data-row').scrollIntoView({block:'start'});")
    _settle(web)
    assert web.script("return document.activeElement.matches(arguments[0]);", cell), "reordering retained rows keeps focus"
    web.script("""
      const view=document.querySelector('.virtual-viewport');
      view.scrollTop=view.querySelector('.data-row').getBoundingClientRect().height*20;
      arguments[0].focus({preventScroll:true});
    """, web.node(f'.column-heading[data-column-id="{last_column}"] .column-sort'))
    _settle(web)
    web.press("\ue004")
    wait_for(lambda: web.script("""return document.activeElement.matches('.data-row[data-position="20"] .select-cell input');"""),
             bool, "Tab enters the first visible row without visiting the buffer")
    web.press("\ue004", modifier="shift")
    wait_for(lambda: web.script("""
      const el=document.activeElement, row=el.closest('.data-row');
      const view=document.querySelector('.virtual-viewport'), rect=el.getBoundingClientRect();
      const top=view.getBoundingClientRect().top+view.clientTop;
      return {position:row?.dataset.position, column:el.dataset.columnId,
              visible:rect.top>=top-1&&rect.bottom<=top+view.clientHeight+1};
    """), lambda result: result == {"position": "19", "column": last_column, "visible": True},
        "Shift+Tab reveals the previous row after focusing its last data column")


def _offscreen_cell_context_menu(web, column: str) -> None:
    owner = web.node(f'.data-row[data-position="0"] > [data-column-id="{column}"]')
    web.script("arguments[0].focus({preventScroll:true});", owner)
    _horizontal_wheel(web, 1800)
    assert web.script("return document.activeElement===arguments[0] && arguments[0].getBoundingClientRect().right<0;", owner)
    try:
        web.press("\ue03a", modifier="shift")
        wait_for(lambda: web.script("""
          const menu=document.querySelector('.cell-context-menu[aria-label="Cell actions"]');
          if(!menu||!menu.contains(document.activeElement))return false;
          const r=menu.getBoundingClientRect();
          return r.left>=0&&r.top>=0&&r.right<=innerWidth&&r.bottom<=innerHeight;
        """), bool, "Shift+F10 keeps actions for an offscreen cell visible and focused")
    finally:
        web.press("\ue00c")
        _horizontal_wheel(web, 0)


def _empty_result_recovery(web, columns: list[str], total: int) -> dict:
    """Narrowing the visible columns while empty must clamp the horizontal scroll offset."""
    _horizontal_wheel(web, 2000)
    web.input('[aria-label="Search rows"]', 'no-such-wide-table-row', enter=True)
    web.results(0)
    web.named('Choose visible columns')
    web.named('Deselect all', '#visible-column-menu')
    kept = columns[:6]
    for column in kept:
        web.tap(web.node(f'#column-{column}'))
    web.named('Close visible columns', '#visible-column-menu')
    web.write('[aria-label="Search rows"]', '')
    web.results(total)
    _settle(web)
    recovered = _geometry(web)
    assert recovered['scrollLeft'] == 0, recovered
    assert [header['id'] for header in recovered['headers']] == kept, recovered
    assert all(row == kept for row in recovered['sourceColumns']), recovered

    try:
        web.request('POST', web.route('window/rect'), {'width': 900, 'height': 827})
        wait_for(lambda: web.script("""const body=document.querySelector('.virtual-viewport'),
          footer=document.querySelector('.table-horizontal-scroll');
          return !!footer && Math.abs(footer.clientWidth-body.clientWidth)<=1;"""),
            bool, 'the table tracks window resizing after an empty result')
        resized = _geometry(web)
        assert resized['viewport']['right'] - resized['viewport']['left'] < recovered['viewport']['right'] - recovered['viewport']['left'], resized
    finally:
        web.request('POST', web.route('window/rect'), {'width': 1280, 'height': 827})
        web.named('Choose visible columns')
        web.named('Select all', '#visible-column-menu')
        web.named('Close visible columns', '#visible-column-menu')
        _settle(web)
    return {'recovered': recovered, 'resized': resized}


def verify_wide_table(web, data, root: Path, evidence: Path, report: dict) -> None:
    total = 2500
    source = root / f"wide-table-{uuid.uuid4().hex[:8]}.csv"
    names = [f"field_{index:03d}" for index in range(1, 121)]
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(names)
        writer.writerows([f"r{row:04d}-c{column:03d}" for column in range(1, 121)] for row in range(total))
    case = web.command("create_project", {"path": str(source)})
    project_id = case["meta"]["id"]
    try:
        open_project(web, case["meta"]["name"])
        web.results(total)
        detail = web.command("load_project", {"projectId": project_id}, request=True)
        columns = column_ids(detail)
        first = _geometry(web)
        assert len(columns) == 120 and len(first["headers"]) < 16, first
        assert first["rows"] > 0 and max(first["cellCounts"]) < 16, first
        assert all(ids == [header["id"] for header in first["headers"]] for ids in first["sourceColumns"]), first
        assert [header["id"] for header in first["headers"] if header["frozen"]] == [columns[names[0]]]
        web.named(f"Actions for column {names[0]}")
        web.named("Unfreeze data columns", ".column-context-menu")
        wait_for(lambda: web.script("return document.querySelectorAll('.data-header .stickyData').length;"),
            lambda count: count == 0, "wide keyboard checks use no frozen data prefix")
        _clipped_header_context_menu(web)
        _offscreen_cell_context_menu(web, columns[names[1]])

        web.named(f"Actions for column {names[0]}")
        wait_for(lambda: web.script("return !!document.activeElement.closest('.column-context-menu');"),
                 bool, "column actions receive focus")
        web.press("\ue004", modifier="shift")
        wait_for(lambda: web.script("""
          return !document.querySelector('.column-context-menu')
            && document.activeElement.getAttribute('aria-label')==='Scroll table horizontally';
        """), bool, "Shift+Tab closes column actions and keeps focus on the newly reached scrollbar")

        web.script("document.querySelector('.data-header [aria-label=\"Select all matching rows\"]').focus();")
        web.press("\ue004")
        assert web.script("return document.activeElement.getAttribute('aria-label');") == "Resize column Note"
        web.press("\ue004")
        web.press("\ue004", 59)
        wait_for(lambda: web.script("return document.activeElement.closest('[data-column-id]')?.dataset.columnId;"),
            lambda value: value == columns[names[59]], "all middle-header Tab inputs finish before an independent wheel gesture")
        _settle(web)
        web.script("window.__wideFocusedHeader=document.activeElement;")
        _horizontal_wheel(web, 0)
        assert web.script("return document.activeElement===window.__wideFocusedHeader&&document.activeElement.closest('[data-column-id]')?.dataset.columnId;" ) == columns[names[59]], "A focused offscreen header must retain its original DOM identity"
        web.press("\ue004")
        wait_for(lambda: web.script("return document.activeElement.closest('[data-column-id]')?.dataset.columnId;"),
            lambda value: value == columns[names[60]], "Tab resumes at the logical column after a horizontal wheel")
        web.script("document.querySelector('.data-header [aria-label=\"Select all matching rows\"]').focus();")
        web.press("\ue004")
        assert web.script("return document.activeElement.getAttribute('aria-label');") == "Resize column Note"
        web.press("\ue004")
        web.press("\ue004", 119)
        wait_for(lambda: web.script("return document.activeElement.closest('[data-column-id]')?.dataset.columnId;"),
            lambda value: value == columns[names[-1]], "119 real Tabs reach the last of120 configured columns")
        _settle(web)
        last = _geometry(web)
        target = next(header for header in last["headers"] if header["id"] == columns[names[-1]])
        assert target["left"] >= last["viewport"]["left"] + 450 and target["right"] <= last["viewport"]["right"] + 1, last
        assert len(last["headers"]) < 16 and max(last["cellCounts"]) < 16, last
        web.script("document.querySelector('.data-row .memo-button').focus();")
        web.press("\ue004")
        wait_for(lambda: web.script("return !!document.activeElement.closest('.data-row')&&document.activeElement.dataset.columnId;"),
            lambda value: value == columns[names[0]], "Tab from Note reveals the first logical data column after horizontal scrolling")
        web.script("document.querySelector('.data-row .select-cell input').focus();")
        web.press("\ue004", modifier="shift")
        wait_for(lambda: web.script("return !!document.activeElement.closest('.data-header')&&document.activeElement.closest('[data-column-id]')?.dataset.columnId;"),
            lambda value: value == columns[names[-1]], "Shift+Tab from the first row reveals the final logical header")
        web.press("\ue004", 119, modifier="shift")
        wait_for(lambda: web.script("return document.activeElement.closest('[data-column-id]')?.dataset.columnId;"),
            lambda value: value == columns[names[0]], "Shift+Tab restores the first column without skipping unmounted headers")
        _virtual_row_focus(web, columns[names[-1]])
        web.button("First")
        _wheel(web, 256)
        web.script("""
          const retained=[...document.querySelectorAll('.data-row')].filter(e=>Number(e.dataset.position)>=10&&Number(e.dataset.position)<=15);
          window.__wideRetention={nodes:new Map(retained.map(e=>[e.dataset.position,e])),mutations:[]};
          window.__wideRetention.observer=new MutationObserver(records=>{
            for(const r of records){const e=(r.target.nodeType===1?r.target:r.target.parentElement)?.closest('.data-row');
              if(e&&window.__wideRetention.nodes.has(e.dataset.position))window.__wideRetention.mutations.push({position:e.dataset.position,type:r.type,attribute:r.attributeName});}
          });
          window.__wideRetention.observer.observe(document.querySelector('.virtual-inner'),{subtree:true,attributes:true,childList:true,characterData:true});
        """)
        _wheel(web, 128)
        wait_for(lambda: web.script("return Number(document.querySelector('.data-row').dataset.position);"), lambda value: value == 4,
            "virtual-window batch shift is rendered")
        _settle(web)
        retained = web.script("""
          const state=window.__wideRetention;state.observer.disconnect();
          return {rows:state.nodes.size,unchanged:[...state.nodes].every(([id,node])=>node.isConnected&&document.querySelector('.data-row[data-position="'+id+'"]')===node),mutations:state.mutations};
        """)
        assert retained["rows"] == 6 and retained["unchanged"] and not retained["mutations"], retained
        web.button("First")
        web.results(total)
        web.tap(web.node('.data-row .flag-safe'))
        wait_for(lambda: web.script("return !!document.querySelector('.data-row .flag-safe.selected');"), bool, "wide-table flag state remains live")
        web.tap(web.node('.data-row .memo-button'))
        web.write('textarea[aria-label="Note"]', "Wide-table note")
        web.named("Save", ".memo-dialog")
        wait_for(lambda: web.script("return document.querySelector('.data-row .memo-text')?.textContent;"),
            lambda value: value == "Wide-table note", "immutable rows receive completed note updates")
        wait_for(lambda: web.script("return !document.querySelector('.memo-dialog');"), bool,
            "the note write completes and its modal closes before further table input")
        _settle(web)
        saved = web.command("query_project_rows", {"projectId": project_id, "offset": 0, "limit": 1})["rows"][0]
        assert saved["row_index"] == 0 and saved["flag"] == "safe" and saved["memo"] == "Wide-table note", saved

        web.script("window.__wideRecycledControl=document.querySelector('.data-row .flag-critical');window.__wideRecycledControl.focus({preventScroll:true});")
        _wheel(web, 384)
        recycled_focus = web.script("const e=window.__wideRecycledControl;return {connected:e.isConnected,original:Number(e.closest('.data-row').dataset.rowIndex),active:document.activeElement===e};")
        assert recycled_focus["connected"] and recycled_focus["original"] != 0 and not recycled_focus["active"], recycled_focus

        # Hold a real previous-page response while the next page's first row is
        # already visible. Shift+Tab must skip its disabled loading controls.
        web.script("window.__workspaceHold={name:'query_project_rows',projectId:arguments[0],offset:1250};", project_id)
        try:
            web.input('.row-jump input', "1501", enter=True)
            wait_for(lambda: web.script("return !!window.__workspaceHold?.ready;"), bool, "the real previous-page response is held")
            wait_for(lambda: web.script("return !!document.querySelector('.data-row[data-position=\"1500\"] .select-cell input');"),
                bool, "the next page's first loaded row is visible beside loading placeholders")
            assert web.script("return !!document.querySelector('.data-row[data-position=\"1499\"].loading');")
            web.script("document.querySelector('.data-row[data-position=\"1500\"] .select-cell input').focus({preventScroll:true});")
            web.press("\ue004", modifier="shift")
            wait_for(lambda: web.script("return !!document.activeElement.closest('.data-header')&&document.activeElement.closest('[data-column-id]')?.dataset.columnId;"),
                lambda value: value == columns[names[-1]], "Shift+Tab skips the held loading page and reaches the last header")
        finally:
            web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;")
        web.results(total)
        _horizontal_wheel(web, 0)
        web.input('.row-jump input', "100", enter=True)
        wait_for(lambda: web.script("return document.querySelector('.virtual-viewport').scrollTop;"),
            lambda value: value > 0, "the cross-axis check begins below the first row")
        web.script("""
          document.querySelector('.virtual-viewport').addEventListener('wheel',()=>{
            const v=document.querySelector('.virtual-viewport');
            window.__wideCrossAxis={top:v.scrollTop,left:v.scrollLeft};
            // Trigger the real First handler before this trusted wheel's rAF,
            // deterministically exercising both axes in one event task.
            document.querySelector('.row-jump [aria-label="First"]').click();
          },{once:true});
        """)
        _horizontal_wheel(web, 700)
        cross_axis = web.script("""
          const v=document.querySelector('.virtual-viewport');
          return {before:window.__wideCrossAxis,after:{top:v.scrollTop,left:v.scrollLeft}};
        """)
        assert cross_axis["before"]["top"] > 0 and cross_axis["after"]["top"] == 0, cross_axis
        assert cross_axis["before"]["left"] == cross_axis["after"]["left"] == 700, cross_axis
        verify_recycled_inputs(web, project_id, report)
        report["empty_result_column_recovery"] = _empty_result_recovery(web, [columns[name] for name in names], total)
        web.screenshot(evidence / "wide-table-bounded-dom.png")
        report["wide_table"] = {"configured_columns": 120, "rows": total, "initial": first, "last_column": last,
            "retained_rows": retained, "recycled_focus": recycled_focus, "cross_axis_navigation": cross_axis, "header_tabs": 119,
            "focused_column_survives_wheel": True, "loading_page_shift_tab": True, "flag_and_note_live": True}
    finally:
        web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;window.__wideRetention?.observer.disconnect();delete window.__wideRetention;delete window.__wideFocusedHeader;delete window.__wideRecycledControl;delete window.__wideCrossAxis;")
        if web.script("return !!document.querySelector('.memo-dialog');"):
            web.named("Cancel", ".memo-dialog")
        web.close_drawer()
        web.tab(data["id"])
        web.results(data["total"])
        web.named(f"Close {source.name}")
        delete_fixture_project(web, project_id)
        open_project(web, data["name"])
        web.results(data["total"])
