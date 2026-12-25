"""Keep rendered rows in place when an annotation leaves the filter unchanged."""
from pathlib import Path

from fixture_cleanup import delete_fixture_project
from row_navigation import open_project, wait_for


def verify_annotation_rendering(web, data: dict, root: Path, report: dict) -> None:
    source = root / "annotation-render.csv"
    source.write_text("event\nfirst\nsecond\nthird\n", encoding="utf-8")
    case = web.command("create_project", {"path": str(source)})["meta"]
    project_id = case["id"]
    for row, flag in enumerate(("safe", "critical", "suspicious")):
        web.command("update_flag", {"projectId": project_id, "row_index": row,
                                   "flag": flag, "tags": ["red"] if row != 2 else []})

    def start_edit() -> int:
        web.script("""
          window.__annotationRows=[...document.querySelectorAll('.data-row')]
            .map(row=>[row.dataset.rowIndex,row]);
        """)
        return web.checkpoint()

    def queries_since(start: int) -> list[dict]:
        return [entry for entry in web.trace(after=start) if entry["name"] == "query_project_rows"
                and entry["request"].get("projectId") == project_id]

    def verify_in_place(start: int, count: int) -> None:
        wait_for(lambda: any(entry["name"] == "update_flag" and "result" in entry
                             for entry in web.trace(after=start)), bool, "annotation saved in Rust")
        # Wait through the annotation refresh debounce before asserting that no query was issued.
        web.async_script("const done=arguments[arguments.length-1];setTimeout(()=>done(true),150);")
        assert not (queries := queries_since(start)), queries
        assert web.script("""
          const rows=[...document.querySelectorAll('.data-row')];
          return rows.length===arguments[0]&&rows.every((row,index)=>{
            const [id,node]=window.__annotationRows[index];
            return row===node&&row.dataset.rowIndex===id&&!row.classList.contains('loading');
          });
        """, count), "The loaded rows should stay mounted in the same order"
        assert web.state()["total"] == count

    row = '.data-row[data-row-index="0"]'

    def edit_bookmark(note: str | None = None) -> None:
        web.tap(web.node(f"{row} .memo-button"))
        if note is not None:
            web.write('textarea[aria-label="Note"]', note)
        web.click(web.node('.memo-dialog .bookmark-toggle input'))
        web.named("Save", ".memo-dialog")
        wait_for(lambda: web.script("return !document.querySelector('.memo-dialog');"), bool,
                 "saved note editor closes")

    try:
        open_project(web, case["name"])
        web.results(3)
        # The first tag must not move the bookmark checkbox mid-click.
        start = start_edit()
        web.tap(web.node('.data-row[data-row-index="2"] .memo-button'))
        web.write('.memo-dialog .tag-input', "red")
        web.tap(web.node('.memo-dialog .bookmark-toggle input'))
        web.tap(web.node('.memo-dialog .primary'))
        verify_in_place(start, 3)
        web.node('.data-row[data-row-index="2"].bookmarked .row-tags-button')

        web.click(web.node(f"{row} [data-column-id]"))
        web.node('.row-detail-dialog')
        web.command("update_flag", {"projectId": project_id, "row_index": 1, "memo": "External note"})
        web.named("Next row", ".row-detail-dialog")
        wait_for(lambda: web.script("return document.querySelector('.row-detail-number')?.textContent"),
                 lambda text: text.strip() == "#2", "second row opens")
        web.named("Close", ".row-detail-dialog")
        wait_for(lambda: web.script("""return document.querySelector('.data-row[data-row-index="1"] .memo-text')?.textContent"""),
                 lambda text: text == "External note", "detail navigation refreshes stale table annotations")

        web.write('[aria-label="Search rows"]', "event:first @tag:red|event:third @tag:blue|event:second @tag:green")
        web.results(1)
        for tag in ("blue", "green"):
            start = start_edit()
            web.tap(web.node(f"{row} .memo-button"))
            web.write('textarea[aria-label="Add tags"]', tag)
            web.named("Save", ".memo-dialog")
            verify_in_place(start, 1)
        web.write('[aria-label="Search rows"]', "")
        web.results(3)
        web.flags(["safe", "suspicious"])
        web.results(2)

        start = start_edit()
        web.tap(web.node(f"{row} .flag-suspicious"))
        verify_in_place(start, 2)
        web.node(f'{row} .flag-suspicious.selected[aria-pressed="true"]')
        web.node(f'{row} .flag-safe:not(.selected)[aria-pressed="false"]')

        start = start_edit()
        edit_bookmark("Check surrounding rows")
        verify_in_place(start, 2)
        assert web.script("return document.querySelector(arguments[0])?.textContent;",
                          f"{row}.bookmarked .memo-text") == "Check surrounding rows"

        web.flags()
        web.results(3)
        web.named("Bookmarks")
        web.tap(web.node('.bookmark-menu .bookmark-filter input'))
        web.results(2)

        start = start_edit()
        web.tap(web.node(f"{row} .flag-critical"))
        verify_in_place(start, 2)
        assert web.script("return !!document.querySelector(arguments[0]);", f"{row}.bookmarked .flag-critical.selected")

        start = web.checkpoint()
        edit_bookmark()
        web.results(1)
        assert any(entry["request"].get("bookmarkedOnly") and entry.get("result", {}).get("total_filtered_rows") == 1
                   for entry in queries_since(start)), "Removing a bookmark must refresh bookmarked results"
        assert web.script("return [...document.querySelectorAll('.data-row')].map(row=>row.dataset.rowIndex);") == ["2"]
        web.click(web.node('.data-row[data-row-index="2"] [data-column-id]'))
        web.node('.row-detail-dialog [aria-label="Bookmark row"][aria-pressed="true"]')
        web.command("update_flag", {"projectId": project_id, "row_index": 2, "bookmarked": False})
        web.named("Close", ".row-detail-dialog")
        web.click(web.node('.data-row[data-row-index="2"] [data-column-id]'))
        web.node('.row-detail-dialog [aria-label="Bookmark row"][aria-pressed="false"]')
        web.named("Close", ".row-detail-dialog")
        web.results(0)
        report["annotation_rendering"] = {"in_place_edits": 6, "bookmarked_rows_after_removal": 1,
                                          "external_removal_refreshes_details": True}
    finally:
        web.script("delete window.__annotationRows;")
        web.tab(data["id"])
        delete_fixture_project(web, project_id, close_tab=True)
