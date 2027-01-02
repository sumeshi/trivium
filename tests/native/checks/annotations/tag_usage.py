"""Tags remain visible without notes and filter every investigation operation."""
from __future__ import annotations

import csv
import json
from pathlib import Path
import uuid

from checks.workspace.feedback import _check_sticky
from checks.workspace.refinement import _scope
from checks.analysis.refinement_grouping import _rows
from fixture_cleanup import delete_fixture_project
from row_navigation import column_ids, open_project, wait_for


def _badge(web, row: int):
    return web.node(f'.data-row[data-row-index="{row}"] .row-tags-button')


def _expect_scope(web, label: str) -> None:
    assert web.script("return document.querySelector('.scope-current').textContent.trim();") == label


def _verify_tag_page_focus(web, total: int) -> None:
    web.named("Open Mark")
    web.click(web.node("#tool-tab-tags"))

    def expect_page(first: int, last: int, focus: str | None = None):
        wait_for(lambda: web.script("""
          const nav=document.querySelector('.tags-panel nav'),button=document.activeElement;
          if(nav?.querySelector('span')?.textContent.trim()!==arguments[0])return false;
          const body=document.querySelector('.analysis-body').getBoundingClientRect(),bar=nav.getBoundingClientRect();
          const row=document.querySelector('.tag-count-row')?.getBoundingClientRect();
          if(!row||bar.top<body.top-1||row.top<bar.bottom-1||row.bottom>body.bottom+1)return false;
          if(!arguments[1])return true;
          return button===nav ? arguments[1]==='nav' : nav.contains(button)
            &&button.getAttribute('aria-label')===arguments[1]+' tag page';
        """, f"{first}–{last} of {total}", focus), bool, "the first tag and page controls are visible with the expected focus")

    expect_page(1, 100)
    web.script("""
      const body=document.querySelector('.analysis-body');
      body.scrollTop=body.scrollHeight;
      body.querySelector('.tags-panel nav button:last-child').focus({preventScroll:true});
    """)
    for first, last, focus in ((101, 200, "Next"), (201, total, "nav"),
                               (101, 200, "Previous"), (1, 100, "nav")):
        web.press("\ue007")
        expect_page(first, last, focus)
        if focus == "nav":
            web.press("\ue007")
            web.press("\ue004")
            expect_page(first, last, "Previous" if first > 1 else "Next")
    web.close_drawer()


def _case_tags(web, project_id: str, *, close: bool = True) -> list[dict]:
    checkpoint = web.checkpoint()
    web.named("Open Mark")
    web.click(web.node("#tool-tab-tags"))
    tags = wait_for(lambda: web.script("""
      return [...document.querySelectorAll('.tags-panel .tag-count-row')].map(e=>({
        tag:e.querySelector('.tag-label').textContent.trim(),count:Number(e.querySelector('.tag-count').textContent.trim())}));
    """), lambda items: len(items) == 8, "Mark Tags shows the whole case despite a table filter")
    assert tags == [{"tag": "review", "count": 2}, {"tag": "(empty tag)", "count": 1},
                    {"tag": '"  "', "count": 1}, {"tag": '" review "', "count": 1}, {"tag": "100%", "count": 1},
                    {"tag": "a|b:blue", "count": 1}, {"tag": "needs triage", "count": 1},
                    {"tag": 'say "hi"', "count": 1}], tags
    assert any(entry["name"] == "list_project_tags" and entry["request"].get("projectId") == project_id
               for entry in web.trace(after=checkpoint)), "The panel reads the current case's saved tags"
    if close:
        web.close_drawer()
    return tags


def _tag_panel_actions(web, owner: str, columns: dict[str, str], original_query: dict, inventory: list[dict]) -> dict:
    def row_ids() -> list[int]:
        result = web.command("query_project_rows", {**web.query(), "offset": 0, "limit": 10})
        return [row["row_index"] for row in result["rows"]]

    def source_rule() -> None:
        web.drawer("Conditions")
        web.named("Add condition", ".condition-editor")
        web.choose('.condition-row select[aria-label="Column"]', columns["tag"])
        web.choose('.condition-row select[aria-label="Operator"]', "eq")
        web.write('.condition-row .condition-value[aria-label="Value"]', "review")
        web.results(1)
        assert row_ids() == [2], "Existing text search and source-column Rule intersect at row 3"

    def add_tag(tag: str, expected: list[int]) -> None:
        checkpoint = web.checkpoint()
        web.named(f"Add tag filter {tag}", ".tags-panel")
        web.refreshed(checkpoint)
        web.applied(search="beacon", searchColumns=[columns["message"]])
        web.results(len(expected))
        assert row_ids() == expected, (tag, expected)
        assert web.script("return document.querySelector('#tool-tab-tags')?.getAttribute('aria-selected')==='true'&&!!document.querySelector('.tags-panel');"), "Adding a tag Rule keeps the Tags drawer open"
        assert web.query()["search"] == "beacon" and web.query()["searchColumns"] == [columns["message"]]
        current = web.script("return [...document.querySelectorAll('.tags-panel .tag-count-row')].map(e=>({tag:e.querySelector('.tag-label').textContent.trim(),count:Number(e.querySelector('.tag-count').textContent.trim())}));")
        assert current == inventory, "Tag counts describe the whole case even when the result is empty"

    web.named('Search tag say "hi"', ".tags-panel")
    web.applied(search="@tag:say%20%22hi%22")
    _expect_scope(web, "id")
    web.results(1)
    assert row_ids() == [2], "A quoted tag from the case list searches its exact annotation label"
    wait_for(lambda: web.script("return !document.querySelector('#analysis-drawer')&&document.activeElement?.getAttribute('aria-label')==='Search rows';"),
             bool, "tag Search closes the drawer and returns focus to the search input")

    _scope(web, "id")
    _scope(web, "message")
    web.write('[aria-label="Search rows"]', "beacon")
    web.applied(search="beacon", searchColumns=[columns["message"]])
    web.results(2)
    source_rule()
    _case_tags(web, owner, close=False)
    # Search alone intersects review at row 1; the source Rule alone intersects
    # it at row 2. Keeping both and AND-ing the annotation tag yields no rows.
    add_tag("review", [])

    web.named("Clear all filters")
    web.applied(search="", condition=None)
    web.results(100)
    _scope(web, "message")
    web.write('[aria-label="Search rows"]', "beacon")
    web.applied(search="beacon", searchColumns=[columns["message"]])
    web.results(2)
    source_rule()
    _case_tags(web, owner, close=False)
    add_tag("a|b:blue", [2])
    add_tag("(empty tag)", [2])
    assert web.query()["condition"]["children"][-1] == {"tag": "", "negated": False}
    web.drawer("Conditions")
    assert web.script("return [...document.querySelectorAll('.condition-row')].some(e=>e.querySelector('[aria-label=\"Column\"]')?.value===arguments[0]&&e.querySelector('[aria-label=\"Operator\"]')?.value==='eq'&&e.querySelector('[aria-label=\"Value\"]')?.value==='review');", columns["tag"]), "The existing source Rule remains editable after a tag filter is added"

    web.named("Clear all filters")
    web.applied(search="", condition=None)
    web.results(100)
    web.close_drawer()
    _scope(web, "id")
    web.write('[aria-label="Search rows"]', original_query["search"])
    web.applied(**{key: value for key, value in original_query.items() if key != "searchColumns"})
    _expect_scope(web, "id")
    web.results(2)
    return {"quoted_tag_search": True, "search_scope_preserved": True, "search_focus_and_drawer_close": True,
            "and_with_existing_search_and_rule_rows": [], "punctuation_tag_rule_rows": [2],
            "source_rule_preserved": True, "tag_filter_keeps_drawer_open": True, "whole_case_counts_preserved": True}


def verify_tag_usage(web, data, root: Path, evidence: Path, report: dict) -> None:
    source = root / f"tag-usage-{uuid.uuid4().hex[:8]}.csv"
    records = [("r1", "beacon", "other"), ("r2", "normal", "review"),
               ("r3", "beacon", "review"), ("r4", "normal", "other")]
    records += [(f"r{i}", "filler", "other") for i in range(5, 101)]
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["id", "message", "tag", *[f"extra_{i}" for i in range(24)]])
        writer.writerows([*record, *[f"value {i}" for i in range(24)]] for record in records)
    original = source.read_bytes()
    case = web.command("create_project", {"path": str(source)})
    owner = case["meta"]["id"]
    for row, flag, memo, tags in [
        (0, "", "", ["review", "needs triage"]),
        (1, "critical", "existing", ["review"]),
        (2, "safe", "", ['say "hi"', "a|b:blue", "100%", "", "  ", " review "]),
    ]:
        web.command("update_flag", {"projectId": owner, "row_index": row, "flag": flag, "memo": memo, "tags": tags})
    try:
        open_project(web, case["meta"]["name"])
        web.results(100)
        detail = web.command("load_project", {"projectId": owner}, request=True)
        columns = column_ids(detail)
        first = web.script("""
          const r=document.querySelector('.data-row[data-row-index="0"]');
          return {note:r.querySelector('.memo-button').textContent.trim(),
            tags:r.querySelector('.row-tags-button').textContent.trim(),height:r.getBoundingClientRect().height};
        """)
        assert first["note"] == "Add note" and first["tags"] == "2" and first["height"] == 32, first
        assert not web.script("return !!document.querySelector('.data-row[data-row-index=\"3\"] .row-tags-button');")
        web.script("document.querySelector('.virtual-viewport').scrollLeft=700;")
        web.wait_for_paint()
        sticky = _check_sticky(web, '.data-row[data-row-index="0"]', "tag-only sticky note cell")
        web.script("document.querySelector('.virtual-viewport').scrollLeft=0;")
        web.wait_for_paint()

        web.script("document.querySelector('.data-row[data-row-index=\"0\"] .memo-button').focus();")
        web.press("\ue004")
        assert web.script("return document.activeElement.classList.contains('row-tags-button');")
        web.press("\ue00d")
        wait_for(lambda: web.script("return !!document.querySelector('.row-tags-menu')?.contains(document.activeElement);"),
                 bool, "Space opens the row's tags and focuses its menu")
        web.press("\ue00c")
        wait_for(lambda: web.script("return !document.querySelector('.row-tags-menu');"), bool, "Escape closes tags")
        assert web.script("return document.activeElement.classList.contains('row-tags-button');")
        web.press("\ue00d")
        wait_for(lambda: web.script("return !!document.querySelector('.row-tags-menu')?.contains(document.activeElement);"),
                 bool, "the second keyboard-open finishes moving focus into the tag menu")
        trigger = _badge(web, 0)
        assert web.script("arguments[0].focus({preventScroll:true});return document.activeElement===arguments[0]&&!!document.querySelector('.row-tags-menu');",
                          trigger), "The open tag menu must survive returning focus to its own trigger"
        web.press("\ue00c")
        wait_for(lambda: web.script("return !document.querySelector('.row-tags-menu')&&document.activeElement===arguments[0];", trigger),
                 bool, "Escape also closes tags while focus is still on their trigger")
        web.press("\ue004")
        wait_for(lambda: web.script("return document.activeElement.dataset.columnId;"),
                 lambda value: value == columns["id"], "Tab after tags reaches the first logical data column")

        web.named("Choose visible columns")
        web.named("Deselect all", "#visible-column-menu")
        wait_for(lambda: web.state()["headers"], lambda value: not value, "all data columns hidden")
        web.named("Close visible columns", "#visible-column-menu")
        web.tap(_badge(web, 0))
        web.press("\ue004")
        wait_for(lambda: web.script("return !document.querySelector('.row-tags-menu')&&document.activeElement.classList.contains('row-tags-button');"),
                 bool, "Tab exits the tag menu without losing focus when every data column is hidden")
        web.named("Choose visible columns")
        web.named("Select all", "#visible-column-menu")
        web.named("Close visible columns", "#visible-column-menu")

        _scope(web, "id")  # Annotation terms do not depend on source search columns.
        before = web.query()
        web.tap(_badge(web, 0))
        web.wait_for_paint()
        assert web.query() == before, "Opening tags must not change the result"
        web.named("Search tag review", ".row-tags-menu")
        web.applied(search='@tag:"review"')
        web.results(2)
        query = web.query()
        tagged = web.command("query_project_rows", {**query, "offset": 0, "limit": 10})
        assert [row["row_index"] for row in tagged["rows"]] == [0, 1]
        inventory = _case_tags(web, owner, close=False)
        assert web.query() == query, "Opening the case's Tags pane preserves the current search"
        panel_actions = _tag_panel_actions(web, owner, columns, query, inventory)
        web.drawer("Groups")
        web.choose('select[aria-label="Group column"]', columns["message"])
        groups = wait_for(lambda: _rows(web), lambda rows: len(rows) == 2 and sum(row["count"] for row in rows) == 2,
                          "Analysis uses the annotation-tag result")
        web.close_drawer()
        exported = root / "tagged-result.csv"
        web.command("export_project", {**query, "scope": "filtered", "destination": str(exported), "includeAnnotations": True})
        with exported.open(encoding="utf-8", newline="") as handle:
            output = list(csv.DictReader(handle))
        assert [row["id"] for row in output] == ["r1", "r2"], output
        assert "trivium-tags-json" in output[0] and all("review" in json.loads(row["trivium-tags-json"]) for row in output)

        _scope(web, "id")
        _expect_scope(web, "All columns")
        web.applied(search='@tag:"review"')
        web.results(2)
        web.write('[aria-label="Search rows"]', "tag:review")
        web.applied(search="tag:review")
        web.results(2)
        ordinary = web.command("query_project_rows", {**web.query(), "offset": 0, "limit": 10})
        assert [row["row_index"] for row in ordinary["rows"]] == [1, 2], ordinary

        web.write('[aria-label="Search rows"]', "")
        web.applied(search="")
        web.results(100)
        web.tap(_badge(web, 2))
        web.named('Search tag say "hi"', ".row-tags-menu")
        web.applied(search="@tag:say%20%22hi%22")
        assert [row["id"] for row in web.results(1)["rows"]] == [3]
        web.tap(_badge(web, 2))
        web.named("Add tag filter (empty tag)", ".row-tags-menu")
        web.applied(search="@tag:say%20%22hi%22", condition={"tag": "", "negated": False})
        assert [row["id"] for row in web.results(1)["rows"]] == [3]
        web.named("Clear all filters")
        web.applied(search="", condition=None)
        web.results(100)
        web.write('[aria-label="Search rows"]', "@tag:*")
        web.applied(search="@tag:*")
        web.results(3)
        web.drawer("Bulk annotation")
        web.choose('select[aria-label="Bulk tag action"]', "remove")
        web.write('[aria-label="Bulk tag"]', "review")
        web.named("Apply", ".bulk-form")
        wait_for(lambda: web.script("return document.querySelector('.bulk-form [role=status]')?.textContent;"),
                 lambda text: bool(text and "applied" in text), "direct tag removal completes")
        web.results(2)
        web.write('[aria-label="Search rows"]', '@tag:"review"')
        web.applied(search='@tag:"review"')
        web.results(0)
        web.named("Undo", ".bulk-form")
        web.results(2)
        web.close_drawer()
        web.write('[aria-label="Search rows"]', "")
        web.applied(search="")
        web.results(100)
        web.tap(_badge(web, 0))
        wait_for(lambda: web.script("return !!document.querySelector('.row-tags-menu')?.contains(document.activeElement);"),
                 bool, "the tag menu owns focus before its row is recycled")
        web.script("document.querySelector('.virtual-viewport').scrollTop=1600;")
        web.wait_for_paint()
        assert not web.script("return !!document.querySelector('.row-tags-menu');"), "Scrolling/recycling must close the old row's tags"
        assert web.script("return document.activeElement.matches('.virtual-viewport');"), "Recycling returns focus to the table"
        assert web.query()["search"] == ""
        web.command("update_flag", {"projectId": owner, "row_index": 3,
                                    "tags": [f"keyboard tag {index:03}" for index in range(205)]})
        _verify_tag_page_focus(web, 205 + len(inventory))
        assert source.read_bytes() == original
        report["tag_usage"] = {"tag_only_row": first, "sticky": sticky, "metadata_rows": [0, 1],
                              "ordinary_tag_column_rows": [1, 2], "analysis": groups, "ordered_case_tags": inventory,
                              "case_tag_actions": panel_actions,
                              "quoted_label_search": True, "cached_membership_after_remove_and_undo": True,
                              "keyboard": True, "escape_from_trigger": True, "source_unchanged": True}
        web.screenshot(evidence / "tag-usage.png")
    finally:
        web.close_drawer()
        web.tab(data["id"])
        web.results(data["total"])
        web.named(f"Close {source.name}")
        delete_fixture_project(web, owner)
