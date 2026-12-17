"""The bookmark menu shows saved notes and jumps into the surrounding result."""
from __future__ import annotations

import csv
from pathlib import Path

from checks.workspace.feedback import _settle
from fixture_cleanup import delete_fixture_project
from row_navigation import open_project, wait_for


def _verify_bookmarks_tab_exit(web, last_control: str) -> None:
    web.script("document.querySelector(arguments[0]).focus({preventScroll:true});", last_control)
    web.press("\ue004")
    wait_for(lambda: web.script("""
      return document.activeElement===document.querySelector('.flag-trigger')&&!document.querySelector('.bookmark-menu');
    """), bool, "Tab closes Bookmarks and keeps focus on the Flag filter")
    web.press("\ue00c")
    _settle(web)
    assert web.script("return document.activeElement===document.querySelector('.flag-trigger');")


def verify_bookmarks(web, data: dict, root: Path, report: dict) -> None:
    source = root / "bookmark-menu.csv"
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["source_id", "score", "cohort"])
        writer.writerows((f"r-{number:07d}", number, "keep" if number % 2 == 0 else "drop")
                         for number in range(1, 513))
    case = web.command("create_project", {"path": str(source)})["meta"]
    key = case["id"]
    score = next(column["id"] for column in case["columns"] if column["source"] == "score")
    lower_bookmarks = list(range(102, 0, -2))
    bulk = {"projectId": key, "target": "selection", "rowIndices": [row - 1 for row in lower_bookmarks], "bookmarked": True}
    preview = web.command("bulk_preview", bulk)
    applied = web.command("bulk_update", {**bulk, "previewToken": preview["previewToken"]})
    assert applied["updated"] == len(lower_bookmarks)
    for row, note in [(33, "Outside search"), (180, "Investigate this row"), (480, "Check sequence")]:
        web.command("update_flag", {"projectId": key, "row_index": row - 1, "memo": note, "bookmarked": True})

    def open_menu() -> None:
        if not web.script("return !!document.querySelector('.bookmark-menu');"):
            web.named("Bookmarks")

    def closed() -> bool:
        return web.script("return !document.querySelector('.bookmark-menu');")

    def entries() -> list[dict[str, str]]:
        return web.script("""
          return [...document.querySelectorAll('.bookmark-menu button[aria-label^="Go to bookmarked row "]')]
            .map(button=>({label:button.getAttribute('aria-label'),text:button.textContent.trim(),
              number:button.querySelector('.bookmark-number')?.textContent.trim(),
              note:button.querySelector('.bookmark-note')?.textContent.trim()??'',
              extra:[...button.children].filter(e=>!e.matches('.bookmark-number,.bookmark-note')).map(e=>e.textContent).join('')}));
        """)

    def wait_entries(rows: list[int]) -> list[dict[str, str]]:
        labels = [f"Go to bookmarked row {row}" for row in rows]
        items = wait_for(entries, lambda items: [item["label"] for item in items] == labels,
                         "bookmark page follows the sorted search result")
        assert [item["number"] for item in items] == [f"#{row:,}" for row in rows], items
        assert all(not item["extra"].strip() for item in items), items
        return items

    def page_controls(previous: bool, following: bool) -> None:
        observed = web.script("""
          const pages=document.querySelector('.bookmark-pages');
          return pages&&{labels:[...pages.querySelectorAll('button')].map(e=>e.getAttribute('aria-label')),
            disabled:[...pages.querySelectorAll('button')].map(e=>e.getAttribute('aria-disabled')==='true'),
            icons:[...pages.querySelectorAll('button svg')].map(e=>e.dataset.icon)};
        """)
        assert observed == {"labels": ["Previous bookmark page", "Next bookmark page"],
            "disabled": [not previous, not following], "icons": ["previous", "next"]}, observed

    try:
        open_project(web, case["name"])
        web.results(512)
        web.input('[aria-label="Search rows"]', "keep", enter=True)
        web.applied(search="keep", bookmarkedOnly=False)
        web.results(256)
        for direction in ("asc", "desc"):
            web.tap(web.node(f'.data-header [data-column-id="{score}"] .column-sort'))
            web.applied(search="keep", sortKey=score, sortDirection=direction)
        web.result(256, 512, -2)

        open_menu()
        result_bookmarks = [480, 180, *lower_bookmarks]
        listed = wait_entries(result_bookmarks[:50])
        assert [item["note"] for item in listed] == ["Check sequence", "Investigate this row", *([""] * 48)], listed
        page_controls(previous=False, following=True)
        web.named("Next bookmark page", ".bookmark-menu")
        wait_entries(result_bookmarks[50:])
        page_controls(previous=True, following=False)
        web.named("Previous bookmark page", ".bookmark-menu")
        wait_entries(result_bookmarks[:50])
        page_controls(previous=False, following=True)

        assert web.script("return document.querySelector('.bookmark-filter').textContent.trim();") == "Show bookmarked rows only"
        toggle = '.bookmark-menu .bookmark-filter input[type="checkbox"]'
        web.tap(web.node(toggle))
        web.applied(search="keep", sortKey=score, sortDirection="desc", bookmarkedOnly=True)
        web.results(len(result_bookmarks))
        open_menu()
        web.named("Go to bookmarked row 180", ".bookmark-menu")
        wait_for(closed, bool, "choosing a bookmark closes the popover")
        web.applied(search="keep", sortKey=score, sortDirection="desc", bookmarkedOnly=False)
        view = web.result(256, 180, -2)
        nearby = [row["id"] for row in view["rows"] if row["bottom"] <= view["bottom"] + 1
                  and row["top"] >= view["top"] - 1]
        assert {178, 180, 182} <= set(nearby), nearby
        wait_for(lambda: web.script("return Number(document.querySelector('.index[aria-current=\"location\"]')?.textContent??0);"),
                 lambda row: row == 180, "jumped bookmark is marked as the current row")

        open_menu()
        wait_for(entries, bool, "bookmark menu reloads")
        web.script("document.querySelector('.bookmark-menu button[aria-label^=\"Go to bookmarked row \"]').focus();")
        web.press("\ue00c")
        wait_for(lambda: closed() and web.script("return document.activeElement?.getAttribute('aria-label')==='Bookmarks';"),
                 bool, "Escape closes bookmarks and restores the star's focus")
        open_menu()
        wait_for(entries, bool, "bookmark controls are ready for Tab navigation")
        _verify_bookmarks_tab_exit(web, '.bookmark-pages button:last-child')
        open_menu()
        web.tap(web.node('[aria-label="Search rows"]'))
        wait_for(closed, bool, "pointer action outside dismisses bookmarks")

        report["bookmark_menu"] = {"rows": len(result_bookmarks), "paging": True, "notes_visible": True, "jump_row": 180,
            "original_row_numbers_without_extra_page_range": True,
            "adjacent_visible": [182, 178], "scope_preserved": True, "escape_and_outside_dismissal": True}
    finally:
        web.tab(data["id"])
        if web.script("return !!document.getElementById(arguments[0]);", f"project-tab-{key}"):
            web.named(f"Close {source.name}")
        delete_fixture_project(web, key)
