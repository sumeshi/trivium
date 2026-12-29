"""Exercise shared log queries and multi-row comparison in the desktop WebView."""
import json
import uuid

from checks.analysis.detail_timeline import _open_cell_menu
from checks.workspace.tab_menu import _active, _menu, _tabs
from checks.workspace.feedback import _clear, _settle, panel_style
from fixture_cleanup import delete_fixture_project, wait_for_tab_closed
from row_navigation import open_project, wait_for


def _dismiss_on_backdrop(web, selector):
    web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "native-mouse",
        "parameters": {"pointerType": "mouse"}, "actions": [
            {"type": "pointerMove", "x": 3, "y": 3, "origin": "viewport"},
            {"type": "pointerDown", "button": 0}, {"type": "pointerUp", "button": 0}]}]})
    wait_for(lambda: web.script("return !document.querySelector(arguments[0])", selector), bool, f"backdrop dismisses {selector}")


def _focused(web, selector):
    wait_for(lambda: web.script("return document.activeElement?.matches(arguments[0])", selector),
             bool, f"focus reaches {selector}")


def verify_investigation(web, data, root, evidence):
    dialog = ".investigation"
    token = "token  x7 "
    cases = []
    for header, records, extra in [
        ("time,user,agent", [(1, token, "abc host=stable id=4624"), (3, token, "abc host=stable id=4624"),
                             (4, token, "adc host=stable id=4625")], 0),
        ("when,account,client", [(2, token, "xyz"), (5, token, "other"), (6, token.rstrip(), "xyz")], 998),
    ]:
        path = root / f"events-{uuid.uuid4().hex[:8]}.csv"
        header += "".join(f",field_{i}" for i in range(extra))
        tail = ",value" * (extra - 1) + "," + "long field " * 25 + "end" if extra else ""
        path.write_text(header + "\n" + "".join(
            f"2026-01-01T00:00:00.00000000{n}Z,{user},{agent}{tail}\n" for n, user, agent in records
        ), encoding="utf-8")
        cases.append(web.command("create_project", {"path": str(path)})["meta"])
    first, second = cases
    undated = root / f"vpn-{uuid.uuid4().hex}.csv"
    undated.write_text(f"account,ip,mixed\n{token},192.0.2.1,2026-01-02T00:00:00Z\nother,192.0.2.2,invalid\n", encoding="utf-8")
    vpn = web.command("create_project", {"path": str(undated)})["meta"]
    cases.append(vpn)
    open_project(web, vpn["name"])
    web.results(2)
    web.write('[aria-label="Search rows"]', "other")
    web.results(1)
    open_project(web, second["name"])
    web.results(3)
    web.tap(web.node('[aria-label="Select all matching rows"]'))
    web.tap(web.node(".table-meta-left a"))
    web.tap(web.node('.investigation .controls input[type="checkbox"]'))
    web.named("Choose fields to ignore", dialog)
    web.script("""
        const list=document.querySelector('#ignored-fields .column-list');
        list.querySelector('li input').focus();
        list.scrollTop=20*list.querySelector('li').getBoundingClientRect().height;
    """)
    _settle(web)
    web.press("\ue004")  # Tab skips the rows rendered above the viewport.
    _focused(web, '#ignored-fields li[aria-posinset="21"] input')
    for key, position in [("\ue010", len(second["columns"])), ("\ue011", 1)]:
        web.press(key)
        _focused(web, f'#ignored-fields li[aria-posinset="{position}"] input')
    web.named("Close fields to ignore", "#ignored-fields")
    web.script("document.querySelector('.investigation .indices button').focus()")
    web.press("\ue010")  # End while comparison fields are still wrapping
    wait_for(lambda: web.script("""
        const s=document.querySelector('.investigation .scroll');
        if (s.scrollTop>0 && s.querySelector('tbody tr:last-child td.value')?.textContent.includes('long field'))
            return s.scrollHeight-s.clientHeight-s.scrollTop;
    """), lambda gap: gap is not None and abs(gap) <= 1, "comparison stays at the bottom as the final field wraps")
    _dismiss_on_backdrop(web, dialog)
    _focused(web, ".table-meta-left a")
    web.tap(web.node('[aria-label="Select all matching rows"]'))
    web.named("Actions for column client")
    web.named("Search this column", ".column-context-menu")
    web.write('[aria-label="Search rows"]', "xyz")
    web.applied(search="xyz", searchColumns=[second["columns"][2]["id"]])
    web.results(2)
    web.named("Actions for column client")
    web.named("Hide this column", ".column-context-menu")
    open_project(web, first["name"])
    web.results(3)
    web.named("Export rows")
    export_style = panel_style(web, ".export-dialog")
    _dismiss_on_backdrop(web, ".export-dialog")
    table_top = "return document.querySelector('.table-scroll').getBoundingClientRect().top"
    top = web.script(table_top)
    web.tap(web.node('[aria-label="Select row 1"]'))
    assert not web.script("return !!document.querySelector('.table-meta a')")
    web.tap(web.node('[aria-label="Select row 2"]'))
    link = web.node(".table-meta-left a")
    assert web.script(table_top) == top, "Showing Compare rows must not move the table"
    assert web.script("return arguments[0].previousElementSibling.textContent.trim()", link) == "(2 selected)"
    web.tap(web.node('[aria-label="Select row 3"]'))
    web.tap(link)
    web.node(".investigation .controls select")
    web.choose(".investigation .controls select", "1")
    web.named("Choose fields to ignore", dialog)
    picker_top = "return document.querySelector('[aria-controls=ignored-fields]').getBoundingClientRect().top"
    top = web.script(picker_top)
    web.write('#ignored-fields input[type=search]', 'time')
    web.tap(web.node("#ignored-fields li label"))
    assert web.script(picker_top) == top, "Choosing fields must not move the picker trigger"
    web.named("Close fields to ignore", "#ignored-fields")
    assert web.script("return document.querySelector('.investigation .count-chip').textContent") == "1/3"
    wait_for(lambda: web.script("return Array.from(document.querySelectorAll('.investigation mark'), el => el.textContent)"),
             lambda marks: marks == ["d", "5"], "Only the two separate edits are marked")
    assert "2 patterns" in web.script("return document.querySelector('.investigation').textContent")
    assert web.script("return document.querySelector('.investigation select').selectedOptions[0].textContent") == "Row 2 (2)"
    web.named("Choose fields to ignore", dialog)
    web.named("Deselect all", "#ignored-fields")
    web.named("Close fields to ignore", "#ignored-fields")
    assert web.script("return document.querySelector('.investigation .indices button').textContent") == "#2"
    web.named("#2", dialog)
    _focused(web, '.data-row[data-row-index="1"] button.cell[data-column-id]')
    web.press("\ue007")
    web.named("Next row", ".row-detail-navigation")
    wait_for(lambda: web.script("return document.querySelector('.row-detail-dialog a.row-detail-number')?.textContent"),
             lambda label: label == "#3", "row details advance from the comparison target")
    web.tap(web.node(".row-detail-dialog a.row-detail-number"))
    _focused(web, '.data-row[data-row-index="2"] button.cell[data-column-id]')
    web.named("Actions for column agent")
    web.named("Hide this column", ".column-context-menu")
    web.write('[aria-label="Search rows"]', "abc")
    web.results(2)
    _menu(web, first["id"])
    web.named("Unified timeline…", ".project-tab-context-menu")
    web.node(".investigation select")
    assert web.script("return document.querySelector('.investigation .controls input').checked")

    def preview(log, count, fields, search, matches=None):
        row = wait_for(lambda: web.script("""
          const button=document.querySelector('[aria-controls="event-columns-'+arguments[0]+'"]');
          const row=button.closest('tr');
          return {count:row.querySelector('.events').textContent.trim(), fields:button.textContent.trim(),
            matches:row.querySelector('.count:not(.events)')?.textContent.trim() ?? null,
            filters:row.querySelector('[role=img]')?.title || ''};
        """, log["id"]), lambda row: row["count"] == str(count), "timeline preview for " + log["name"])
        assert row["fields"] == fields and row["matches"] == matches, row
        assert (search in row["filters"] if search else not row["filters"]), row

    preview(first, 2, "1/2", "abc")
    preview(second, 2, "999/1000", "xyz")
    web.node(".investigation button.primary:enabled")
    web.script("document.querySelector('.investigation .dialog-close').focus()")
    web.press("\ue004", modifier="shift")
    _focused(web, ".investigation button.primary")
    web.press("\ue004")
    _focused(web, ".investigation .dialog-close")
    web.screenshot(evidence / "timeline-tab-filters.png")
    web.tap(web.node(".investigation .controls label input"))
    preview(first, 3, "1/2", "")
    preview(second, 3, "999/1000", "")
    web.named("Close", dialog)
    wait_for(lambda: web.script("return !document.querySelector('.investigation')"), bool, "timeline closes")
    _focused(web, f'#project-tab-{first["id"]}')
    assert web.results(2)["search"] == "abc"
    web.write('[aria-label="Search rows"]', "")
    web.results(3)

    origin = f'.data-row[data-row-index="0"] button[data-column-id="{first["columns"][1]["id"]}"]'
    web.script("arguments[0].focus()", web.node(origin))
    web.press("\ue03a", modifier="shift")
    web.named("Search across logs…", ".cell-context-menu")
    web.node(".investigation[open]")
    web.press("\ue00c")
    _focused(web, origin)

    total_logs = len(_tabs(web))

    def check_temporary_tab(project_id):
        assert web.script("""
          const tab=document.getElementById('project-tab-'+arguments[0]);
          const icon=tab.querySelector('.temporary-icon');
          const original=document.getElementById('project-tab-'+arguments[1]);
          return icon && Math.abs(icon.getBoundingClientRect().width - parseFloat(getComputedStyle(tab).fontSize)) < 1
            && !original.querySelector('.temporary-icon')
            && tab.title.includes('discards') && tab.getAttribute('aria-label').includes('temporary view');
        """, project_id, first["id"]), "Only temporary results are marked, including inactive tabs"

    def search():
        def log_names():
            return web.script("return [...document.querySelectorAll('.investigation tbody tr')].map(row => row.cells[0].textContent);")

        _open_cell_menu(web, first["columns"][1]["id"])
        _settle(web)
        web.script("window.__workspaceBeforeCommit={name:'count_log',projectId:arguments[0],ready:false};", second["id"])
        try:
            web.named("Search across logs…", ".cell-context-menu")
            wait_for(lambda: web.script("""
              const counts = [...document.querySelectorAll('.investigation tbody .matches')].map(el => el.textContent.trim());
              return !!window.__workspaceBeforeCommit.ready && counts.includes('1') && counts.includes('…');
            """), bool, "completed counts appear while other logs are still pending")
            pending_order = log_names()
        finally:
            web.script("window.__workspaceBeforeCommit?.release?.();delete window.__workspaceBeforeCommit;")
        wait_for(lambda: web.script("return document.querySelector('.investigation [role=status]')?.textContent"),
                 lambda text: text and text.startswith("6 matches in 3 logs") and f"{total_logs}/{total_logs}" in text, "cross-log counts", 10)
        assert web.script("return document.querySelector('.investigation strong').innerText") == json.dumps(token)
        assert log_names() == pending_order, "Finishing a search must not move a different log under the pointer"

    search()
    assert panel_style(web, dialog) == export_style, "Cross-log dialogs use the same frame and close control as Export"
    web.screenshot(evidence / "log-search.png")
    previous = _tabs(web)
    assert web.script("""
      return [...document.querySelectorAll('.investigation tbody tr')].every(row => {
        const count = row.querySelector('.matches');
        return !count.querySelector('button') && !!row.querySelector('button') === (Number(count.textContent) > 0);
      });
    """)
    web.named(f"Open matches from {undated.name} in a new tab", dialog)
    matches = wait_for(lambda: _active(web), lambda tab: tab and tab not in previous, "undated matches tab", 10)
    web.results(1)
    check_temporary_tab(matches)
    web.click(web.node('.data-row[data-row-index="0"] .stickyData'))
    web.tap(web.node('.row-detail-dialog a.row-detail-number[title="Go to source row"]'))
    wait_for(lambda: _active(web), lambda tab: tab == vpn["id"], "open the matching source log")
    wait_for(lambda: web.script("return document.querySelector('.row-detail-dialog')?.textContent"),
             lambda text: text and token in text and "not in the current results" in text,
             "a filtered-out source row remains readable")
    web.named("Close", ".row-detail-dialog")
    assert web.results(1)["search"] == "other"
    web.named(f"Close matches-{vpn['name']}.csv")
    wait_for_tab_closed(web, matches)
    web.tab(first["id"])
    web.results(3)
    search()
    web.named("Unified timeline…", dialog, keyboard=True)
    _focused(web, "dialog.investigation")
    web.press("\ue004")
    _focused(web, ".investigation .dialog-close")

    def count(n):
        wait_for(lambda: web.script("return document.querySelector('.investigation [role=status]')?.textContent"),
                 lambda text: text == f"{n} events with timestamps", "preview only mergeable events", 10)

    count(4)
    assert web.script("return document.querySelector('.investigation strong').innerText") == json.dumps(token)
    assert web.script("return document.querySelector('.investigation .controls input').checked")
    preview(second, 1, "999/1000", "xyz", "2")
    web.tap(web.node(".investigation .controls label input"))
    count(5)
    preview(second, 2, "999/1000", "", "2")
    assert web.script("""
      return [...document.querySelectorAll('.investigation select option')].filter(o=>o.value).map(o=>o.textContent).sort()
    """) == ["time", "when"], "Only inferred columns are populated before choosing a log"
    mixed = f'.investigation select[aria-label="Time column for {undated.name}"]'
    web.script("arguments[0].focus()", web.node(mixed))
    web.choose(mixed, vpn["columns"][2]["id"])
    count(6)
    web.script("""
      [...document.querySelectorAll('.investigation select')].find(s => s !== arguments[0]).focus()
    """, web.node(mixed))
    assert web.script("return Array.from(arguments[0].options, o => [o.value, o.selected])", web.node(mixed)) == [
        ["", False], [vpn["columns"][2]["id"], True],
    ], "Switching logs keeps the manual time column without retaining unrelated options"
    web.choose(mixed, "")
    count(5)
    web.tap(web.node(".investigation .controls label input"))
    count(4)
    picker = f'#event-columns-{second["id"]}'
    trigger = f'[aria-controls="event-columns-{second["id"]}"]'
    assert web.script("return document.querySelector(arguments[0]).textContent.trim()", trigger) == "999/1000"
    web.tap(web.node(trigger))
    web.named("Deselect all", picker)
    assert web.script("return document.querySelector(arguments[0]).textContent.trim()", trigger) == "0/1000"
    web.named("Select all", picker)
    assert web.script("return document.querySelector(arguments[0]).textContent.trim()", trigger) == "1000/1000"
    web.named("Deselect all", picker)
    web.script("const list=document.querySelector(arguments[0]);list.scrollTop=list.scrollHeight", picker + " ul")
    wait_for(lambda: web.script("return document.querySelector(arguments[0])?.textContent.trim()", picker+" li:last-child label"),
             lambda text: text == "field_997", "last of 1,000 event fields is reachable")
    assert web.script("return document.querySelectorAll(arguments[0]).length", picker+" li") < 100
    web.write(picker + ' input[type=search]', 'client')
    web.tap(web.node(picker + ' li label'))
    assert web.script("return document.querySelector(arguments[0])?.checked", picker + ' li input')
    web.screenshot(evidence / "log-fields.png")
    web.named("Close event fields", picker)
    assert web.script("return document.querySelector(arguments[0]).textContent.trim()", trigger) == "1/1000"
    count(4)
    web.screenshot(evidence / "log-preview.png")
    previous = _tabs(web)
    web.named("Open in new tab", dialog)
    result = wait_for(lambda: _active(web), lambda tab: tab and tab not in previous, "new timeline tab", 10)
    web.results(4)
    rows = web.command("query_project_rows", {"projectId": result, "offset": 0, "limit": 4})["rows"]
    stamps = [row["cells"]["c000001"]["text"] for row in rows]
    assert [stamp[-2:] for stamp in stamps] == ["1Z", "2Z", "3Z", "4Z"], stamps
    assert rows[0]["cells"]["c000004"]["text"] == "user=" + json.dumps(token)
    assert rows[1]["cells"]["c000004"]["text"] == "client=xyz"
    web.click(web.node('.data-row[data-row-index="1"] .stickyData'))
    checkpoint = web.script("return performance.now()")
    web.tap(web.node('.row-detail-dialog a.row-detail-number[title="Go to source row"]'))
    web.wait_ipc("locate_project_row", checkpoint, {"projectId": second["id"], "rowIndex": 0})
    assert web.results(2)["search"] == "xyz"
    web.node('.data-row[data-row-index="0"] .index[aria-current="location"]')
    _focused(web, '.data-row[data-row-index="0"] button.cell[data-column-id]')
    check_temporary_tab(result)
    _menu(web, result)
    assert not web.script("return !!document.querySelector('.project-tab-context-menu [aria-label=\"Copy source path\"]')")
    web.named("Unified timeline…", ".project-tab-context-menu")
    temporary = web.node('.investigation label:has(.temporary-icon) input')
    assert web.script("return !arguments[0].disabled && !arguments[0].checked", temporary), "Derived events are opt-in"
    web.tap(temporary)
    wait_for(lambda: web.script("return arguments[0].closest('tr').querySelector('.count').textContent.trim()", temporary),
             lambda text: text == "4", "a temporary timeline can contribute its timestamped rows")
    web.named("Close", dialog)
    web.named("Close Unified timeline.csv")
    wait_for_tab_closed(web, result)

    path = root / "comparison.jsonl"
    path.write_text("".join(json.dumps({"value": "x" * 257 + str(i), "host": {"name": "A"} if i < 9 else "B",
                                       "status": True if i == 0 else "true"}) + "\n" for i in range(10)), encoding="utf-8")
    case = web.command("create_project", {"path": str(path)})["meta"]
    cases.append(case)
    open_project(web, case["name"])
    web.results(10)
    web.tap(web.node('[aria-label="Select all matching rows"]'))
    start = web.checkpoint()
    web.tap(web.node(".table-meta-left a"))
    fields = "return [...document.querySelectorAll('.investigation tr[data-column-id]')].map(row=>row.cells[0].textContent)"
    wait_for(lambda: web.script(fields), lambda names: names == ["value", "status"], "only differences on page one")
    assert [e["name"] for e in web.trace(after=start) if e["name"] in {"get_comparison_rows", "get_row_cells", "query_project_rows"}] == ["get_comparison_rows"]
    status = "return [...document.querySelectorAll('.investigation tbody tr:last-child td.value')].slice(0,2).map(td=>td.textContent)"
    wait_for(lambda: web.script(status), lambda values: values == ["true", '"true"'], "typed and literal values have distinct text")
    assert web.script("""
        const list = document.querySelector('.investigation .scroll');
        list.style.height = '80px';
        list.scrollTop = list.scrollHeight;
        list.scrollLeft = list.scrollWidth;
        const left = list.getBoundingClientRect().left;
        return list.scrollTop > 0 && list.scrollLeft > 0 && [...list.querySelectorAll('tr')].every(row => {
            const [field, baseline] = row.cells;
            const rect = field.getBoundingClientRect();
            return Math.abs(rect.left - left) < 2 && Math.abs(baseline.getBoundingClientRect().left - rect.right) < 2;
        });
    """)
    web.named("Next", dialog)
    wait_for(lambda: web.script(fields), lambda names: set(names) == {"value", "host/name", "host", "status"}, "additional differences on page two")
    assert web.script("const list = document.querySelector('.investigation .scroll'); return !list.scrollTop && !list.scrollLeft")
    assert web.script("return document.activeElement === document.querySelector('.investigation .controls')")
    web.named("Choose fields to ignore", dialog)
    web.tap(web.node('#ignored-fields label[title="host/name"]'))
    web.named("Close fields to ignore", "#ignored-fields")
    wait_for(lambda: web.script(status), lambda values: values == ["true", '"true"'], "comparison cells render after masking a JSON parent")
    _dismiss_on_backdrop(web, dialog)

    column = next(field["id"] for field in case["columns"] if field["source"] == "/status")
    web.drawer("Column stats")
    web.choose('select[aria-label="Stats column"]', column)
    labels = '[aria-label="Most frequent values"] .value-label'
    wait_for(lambda: web.script("return Array.from(document.querySelectorAll(arguments[0]), e=>e.textContent)", labels),
             lambda values: values == ['"true"', 'true'], "statistics separate JSON strings and booleans")
    web.click(web.node(labels))
    web.results(9)
    web.drawer("Conditions")
    selector = 'select[aria-label="Source type"]'
    assert web.script("return arguments[0].value", web.node(selector)) == "string"
    web.choose(selector, "bool")
    web.results(1)
    _clear(web, 10)
    open_project(web, data["name"])
    web.results(data["total"])
    for case in cases:
        web.named(f"Close {case['source_file_name']}")
        delete_fixture_project(web, case["id"])
