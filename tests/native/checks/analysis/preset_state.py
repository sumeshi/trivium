"""Literal preset conditions and column edits while native saves are pending."""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path

from fixture_cleanup import wait_for_tab_closed
from row_navigation import ELEMENT, open_project, wait_for


def _end_native_select(web) -> None:
    # Finish WebKit's native select interaction before subsequent XTest input.
    if os.name == "nt":
        return
    from checks.workspace.feedback import _settle

    web.press("\ue00c")
    _settle(web)
    web.drawer("Conditions")


def _view_hidden(web, project_id: str) -> set[str] | None:
    state = web.command("load_view_state", {"projectId": project_id}, request=True)["state"]
    return set(state["hiddenColumns"]) if state else None


def _saved_values(node: dict) -> list[list[str]]:
    if node["type"] == "condition":
        return [node.get("sourceValues")]
    return [values for child in node["children"] for values in _saved_values(child)]


def verify_preset_filter_snapshot(web, data: dict, case: dict, source: Path, ids: dict[str, str],
                                  base: dict, base_path: Path, root: Path, report: dict) -> dict:
    from checks.annotations.preset_ioc import _load_preset, _picker

    project_id = case["meta"]["id"]
    web.close_drawer()
    web.write('[aria-label="Search rows"]', "beacon")
    web.click(web.search_columns_trigger())
    web.click(web.script("return [...document.querySelectorAll('#search-column-menu label')].find(e=>e.textContent.trim()==='message').querySelector('input');"))
    web.named("Close search columns", "#search-column-menu")
    web.flags(["safe", "none"])
    web.named("Bookmarks")
    web.tap(web.node('.bookmark-menu .bookmark-filter input[type="checkbox"]'))
    expected_filters = {"search": "beacon", "searchColumns": [ids["message"]],
                        "flagFilter": "safe|none", "bookmarkedOnly": True}
    web.applied(projectId=project_id, **expected_filters)
    web.results(1)
    expected_query = web.query()
    path = root / "all-filter-state-preset.json"
    web.drawer("Presets")
    _picker(web, path, output_kind="preset", project_id=project_id)
    web.named("Save preset file", "#analysis-drawer")
    wait_for(lambda: web.script("return document.querySelector('#analysis-drawer')?.textContent??'';"),
             lambda text: "Preset saved." in text and path.is_file(), "GUI filter snapshot is durably written")
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["filters"] == expected_filters, saved
    _load_preset(web, base_path)
    web.applied(projectId=project_id, **base["filters"])
    web.results(3)
    _load_preset(web, path)
    web.applied(**expected_query)
    web.results(1)
    assert web.query() == expected_query
    assert web.script("return document.querySelector('[aria-label=\"Search rows\"]').value;") == "beacon"
    web.named("Bookmarks")
    assert web.script("return document.querySelector('.bookmark-menu .bookmark-filter input[type=checkbox]')?.checked;")
    web.named("Bookmarks")
    wait_for(lambda: web.command("load_view_state", {"projectId": project_id}, request=True)["state"],
             lambda state: bool(state and all(state.get(key) == value for key, value in expected_filters.items())),
             "the restored filter state survives normal view autosave")
    web.close_drawer()
    web.tab(data["id"])
    web.named(f"Close {source.name}")
    wait_for_tab_closed(web, project_id)
    open_project(web, case["meta"]["name"])
    web.applied(**expected_query)
    web.results(1)
    assert web.query() == expected_query, "Reopening keeps all restored filter fields"
    web.drawer("Presets")
    unknown_path = root / "unknown-search-column-preset.json"
    unknown_path.write_text(json.dumps({**saved, "filters": {**expected_filters, "searchColumns": ["unknown-search-column"]}}), encoding="utf-8")
    _picker(web, unknown_path)
    web.named("Load preset file", "#analysis-drawer")
    wait_for(lambda: web.script("return document.querySelector('#analysis-drawer')?.textContent??'';"),
             lambda text: "Unknown columns: unknown-search-column" in text,
             "unknown search scope is rejected before partially applying a preset")
    assert web.query() == expected_query
    invalid_path = root / "invalid-rule-preset.json"
    invalid_path.write_text(json.dumps({**base, "hiddenColumns": [ids["message"]],
        "condition": {"column": ids["message"], "op": "regex", "values": ["["]}}), encoding="utf-8")
    _picker(web, invalid_path)
    start = web.checkpoint()
    web.named("Load preset file", "#analysis-drawer")
    wait_for(lambda: web.script("return document.querySelector('#analysis-drawer')?.textContent??'';"),
             lambda text: "Invalid regex" in text, "invalid preset Rules are rejected before changing the view")
    request = {"projectId": project_id, "source": str(invalid_path)}
    rejected = [entry for entry in web.trace(after=start)
                if entry["name"] == "load_preset" and entry["request"] == request]
    assert len(rejected) == 1 and rejected[0].get("error", "").startswith('Invalid regex "[":'), rejected
    report.setdefault("boundary_expected_errors", []).append({key: rejected[0][key] for key in ("name", "request", "error")})
    assert web.query() == expected_query and web.visible_column_count() == 3
    web.results(1)
    _load_preset(web, base_path)
    web.applied(projectId=project_id, **base["filters"])
    web.results(3)
    return {"saved_filters": expected_filters, "file_save_load_restore": True,
            "reopen_retains_restored_filters": True,
            "unknown_search_column_preserves_view": True, "explicit_empty_defaults_reset_filters": True}


def verify_preset_state(web, data: dict, case: dict, source: Path, ids: dict[str, str],
                        base: dict, base_path: Path, root: Path) -> dict:
    # Imported here because the caller owns the shared picker helpers.
    from checks.annotations.preset_ioc import _load_preset, _picker

    project_id = case["meta"]["id"]
    base_query = {"projectId": project_id, "condition": base.get("condition"),
        "sortKey": base.get("sortKey"), "sortDirection": "desc" if base.get("sortDirection") == "desc" else "asc"}
    literal = {"kind": "and", "children": [
        {"column": ids["host"], "op": "eq", "values": ["alpha", "gamma"], "negated": False},
        {"kind": "or", "children": [
            {"column": ids["message"], "op": "in", "values": ["beacon,clear", "beacon", " unused ", ""], "negated": False},
            {"column": ids["score"], "op": "contains", "values": [], "negated": False},
        ]},
    ]}
    literal_path = root / "literal-values-preset.json"
    literal_path.write_text(json.dumps({**base, "condition": literal}), encoding="utf-8")
    expected_values = [["alpha", "gamma"], ["beacon,clear", "beacon", " unused ", ""], []]
    checked = []
    try:
        web.drawer("Presets")
        _load_preset(web, literal_path)
        web.applied(condition=literal)
        web.results(2)
        exported = root / "literal-values-saved.json"
        _picker(web, exported, output_kind="preset", project_id=project_id)
        before_save = web.checkpoint()
        web.named("Save preset file", "#analysis-drawer")
        wait_for(exported.exists, bool, "literal condition preset is saved")
        wait_for(lambda: web.script("return document.querySelector('#analysis-drawer')?.textContent??'';"),
                 lambda text: "Preset saved." in text, "literal preset save completes")
        assert json.loads(exported.read_text(encoding="utf-8"))["condition"] == literal
        saved_calls = [entry for entry in web.trace(after=before_save)
                       if entry["name"] == "save_preset" and "result" in entry]
        assert len(saved_calls) == 1 and saved_calls[0]["request"]["allowOverwrite"] is True

        def persisted_values():
            state = web.command("load_view_state", {"projectId": project_id}, request=True)["state"]
            return _saved_values(state["condition"]) if state else None

        wait_for(persisted_values, lambda values: values == expected_values,
                 "the autosaved editor keeps every literal value array")
        web.close_drawer()
        web.tab(data["id"])
        web.named(f"Close {source.name}")
        wait_for_tab_closed(web, project_id)
        open_project(web, case["meta"]["name"])
        web.applied(condition=literal)
        web.results(2)
        web.drawer("Conditions")
        assert web.script("return document.querySelector('.condition-value').title;").startswith('Saved values: ["alpha","gamma"]')
        changed = copy.deepcopy(literal)
        changed["children"][0]["values"] = ["alpha,gammax"]
        field = web.node(".condition-value")
        web.script("""
            const input = arguments[0];
            input.focus();
            input.setSelectionRange(input.value.length - 1, input.value.length);
        """, field)
        web.request("POST", web.route(f"element/{field[ELEMENT]}/value"), {"text": "ax"})
        web.applied(condition=changed)
        web.text_history()
        web.applied(condition=literal)
        web.results(2)

        changed = copy.deepcopy(literal)
        changed["children"][0]["op"] = "in"
        web.choose('select[aria-label="Operator"]', "in")
        _end_native_select(web)
        web.applied(condition=changed)
        web.results(2)
        changed["children"][0]["values"] = ["alpha"]
        web.write('.condition-value[aria-label="Value"]', "alpha")
        web.applied(condition=changed)
        web.results(1)

        exact = {"columns": [ids["message"]], "format": {"id": "message", "name": "Message", "pattern": "(?s).+"},
                 "equals": "Service\r\nerror", "negated": False}
        path = root / "multiline-pattern-preset.json"
        path.write_text(json.dumps({**base, "condition": exact}), encoding="utf-8")
        web.drawer("Presets")
        _load_preset(web, path)
        web.applied(condition=exact)
        web.drawer("Conditions")
        field = web.node('[aria-label="Exact extracted value"]')
        assert web.script("""
            const input = arguments[0];
            input.focus();
            input.setSelectionRange(input.value.length, input.value.length);
            return input.value;
        """, field) == "Service\nerror"
        web.press("x")
        web.applied(condition={**exact, "equals": exact["equals"] + "x"})
        web.text_history()
        web.applied(condition=exact)

        for index, (condition, expected_count) in enumerate([
            ({"column": ids["host"], "op": "in", "values": ["alpha,beta", "gamma", " beta ", ""], "negated": False}, 1),
            # An empty values array matches no rows. text_any also ignores an
            # empty needle, so negating contains [""] matches all three rows.
            ({"column": ids["host"], "op": "contains", "values": [], "negated": False}, 0),
            ({"column": ids["host"], "op": "contains", "values": [""], "negated": True}, 3),
        ]):
            path = root / f"literal-edge-{index}.json"
            path.write_text(json.dumps({**base, "condition": condition}), encoding="utf-8")
            web.drawer("Presets")
            _load_preset(web, path)
            web.applied(condition=condition)
            web.results(expected_count)
            checked.append({"values": condition["values"], "rows": expected_count})

        _load_preset(web, base_path)
        # Different conditions can produce the same count. Wait for the actual
        # query, beyond the filter debounce, before capturing its baseline.
        web.applied(**base_query)
        web.results(3)
        baseline_query = web.query()
        delayed_path = root / "delayed-column-preset.json"
        delayed_path.write_text(json.dumps({**base, "hiddenColumns": [ids["score"]]}), encoding="utf-8")
        web.script("window.__workspaceHold={name:'save_view_state',projectId:arguments[0],hiddenColumns:[arguments[1]],ready:false};",
                   project_id, ids["score"])
        _picker(web, delayed_path)
        web.named("Load preset file", "#analysis-drawer")
        web.named("Apply", ".preset-panel")
        wait_for(lambda: web.script("return !!window.__workspaceHold?.ready;"), bool,
                 "the saved view response for the applied preset is held")
        assert web.visible_column_count() == 2, "the preset applies before the saved view response"
        actual_query = web.query()
        assert actual_query == baseline_query, {"actual": actual_query, "baseline": baseline_query}
        web.named("Choose visible columns")
        web.click(web.element(f'#column-{ids["host"]}'))
        web.named("Close visible columns", "#visible-column-menu")
        assert web.visible_column_count() == 1
        web.script("window.__workspaceHold.release();delete window.__workspaceHold;")
        latest_hidden = {ids["score"], ids["host"]}
        wait_for(lambda: _view_hidden(web, project_id), lambda value: value == latest_hidden,
                 "the subsequent user column choice wins the saved view queue")
        assert web.visible_column_count() == 1
        actual_query = web.query()
        assert actual_query == baseline_query, {"actual": actual_query, "baseline": baseline_query}

        # The panel can close while the applied view is still saving.
        web.script("window.__workspaceHold={name:'save_view_state',projectId:arguments[0],hiddenColumns:[arguments[1]],ready:false};",
                   project_id, ids["score"])
        _picker(web, delayed_path)
        web.named("Load preset file", "#analysis-drawer")
        web.named("Apply", ".preset-panel")
        wait_for(lambda: web.script("return !!window.__workspaceHold?.ready;"), bool, "another preset save is held")
        assert web.visible_column_count() == 2
        web.close_drawer()
        web.script("window.__workspaceHold.release();delete window.__workspaceHold;")
        wait_for(lambda: _view_hidden(web, project_id), lambda value: value == {ids["score"]},
                 "saved view remains consistent after closing the preset panel")
        assert web.visible_column_count() == 2
        actual_query = web.query()
        assert actual_query == baseline_query, {"actual": actual_query, "baseline": baseline_query}
        assert not web.script("return !!document.querySelector('#analysis-drawer');")
        return {"literal_arrays_saved_and_reopened": expected_values, "nested_rows": 2,
            "operator_edit_keeps_values": True, "text_edit_replaces_values": True,
            "edge_values": checked, "later_column_edit_wins_pending_save": True,
            "panel_close_preserves_consistent_view": True, "column_changes_preserve_query": True}
    finally:
        web.script("window.__workspaceHold?.release?.();delete window.__workspaceHold;")
        web.drawer("Presets")
        _load_preset(web, base_path)
        web.applied(**base_query)
        web.results(3)
