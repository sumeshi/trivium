"""Exercise shared log queries and multi-row comparison in the desktop WebView."""
import uuid

from checks.analysis.detail_timeline import _open_cell_menu
from fixture_cleanup import delete_fixture_project
from row_navigation import open_project, wait_for


def verify_investigation(web, data, root):
    dialog = ".investigation"
    cases = []
    for header, records in [
        ("time,user,agent", [(1, "abc"), (3, "abc"), (4, "adc")]),
        ("when,account,client", [(2, "xyz"), (5, "other")]),
    ]:
        path = root / f"events-{uuid.uuid4().hex[:8]}.csv"
        path.write_text(header + "\n" + "".join(
            f"2026-01-01T00:00:00.00000000{n}Z,token-x7,{agent}\n" for n, agent in records
        ), encoding="utf-8")
        cases.append(web.command("create_project", {"path": str(path)})["meta"])
    first, second = cases
    open_project(web, second["name"])
    web.results(2)
    web.write('[aria-label="Search rows"]', "xyz")
    web.results(1)
    open_project(web, first["name"])
    web.results(3)
    web.tap(web.node('[aria-label="Select visible rows"]'))
    web.named("Compare rows…")
    web.named("Ignore fields (0)", dialog)
    web.tap(web.node(".investigation .fields input"))
    wait_for(lambda: web.script("return document.querySelector('.investigation mark')?.textContent"),
             lambda text: text == "d", "Only changed agent text is marked")
    assert "2 patterns" in web.script("return document.querySelector('.investigation').textContent")
    web.named("Close", dialog)
    _open_cell_menu(web, first["columns"][1]["id"])
    web.named("Search across logs…", ".cell-context-menu")
    web.named("Search", dialog)
    wait_for(lambda: web.script("return document.querySelectorAll('.investigation .event').length"),
             lambda count: count == 5, "Literal matches both logs")
    web.named(f"{second['source_file_name']} · 2", ".investigation .counts")
    wait_for(lambda: web.script("return document.querySelectorAll('.investigation .event').length"),
             lambda count: count == 2, "Inspect one source without changing filters")
    web.named("Edit query", dialog)
    web.tap(web.node(".investigation .controls label:first-of-type input"))
    web.tap(web.node(".investigation .controls label:last-child input"))
    web.named("Show timeline", dialog)
    stamps = wait_for(lambda: web.script("return [...document.querySelectorAll('.investigation .stamp')].map(e=>e.textContent)"),
                      lambda values: len(values) == 4, "Merged log timestamps")
    assert [stamp[-2:] for stamp in stamps] == ["1Z", "2Z", "3Z", "4Z"]
    web.tap(web.node(".investigation .event", 1))
    checkpoint = web.script("return performance.now()")
    web.named("Go to source row", dialog)
    web.wait_ipc("locate_project_row", checkpoint, {"projectId": second["id"], "rowIndex": 0})
    assert web.results(1)["search"] == "xyz"
    open_project(web, data["name"])
    web.results(data["total"])
    for case in cases:
        web.named(f"Close {case['source_file_name']}")
        delete_fixture_project(web, case["id"])
