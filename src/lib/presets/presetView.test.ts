import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { version } from "../../../tests/ui/projectFixture.ts";
import { applyPresetView, changedPresetLayout, presetPreview } from "./presetView.ts";
import { columnPickerLabels } from "../columns/columnLabelFilter.ts";
import { createWorkspaceController } from "../workspace/controller.ts";
import { MAX_DATA_WIDTH, MIN_DATA_WIDTH } from "../table/state.ts";

function previewFields(items: ReturnType<typeof presetPreview>) {
  return Object.fromEntries(items.map(({ label, value }) => [label, value]));
}

test("the preview distinguishes omitted settings from explicit resets and shows grouped rules", () => {
  const labels = new Map([["c1", "Name"], ["c2", "Address"]]);
  const base = { version, hiddenColumns: [], sortKey: null, sortDirection: null, unknown_columns: [] };
  assert.deepEqual(previewFields(presetPreview(base, labels, ["c1"])), {
    Patterns: "None", Rules: "None", "Hidden columns": "None", Sort: "None",
  });
  const summary = previewFields(presetPreview({
    ...base, patterns: [{ id: "login", name: "Login", pattern: "login" }],
    sortKey: "c1", sortDirection: "desc", hiddenColumns: ["c2"], columnOrder: [], columnWidths: { c1: 1, c2: 5000 },
    filters: { search: "test", searchColumns: ["c2"], flagFilter: "critical", bookmarkedOnly: true },
    condition: { kind: "or", children: [
      { column: "c1", op: "eq", values: ["abc"], negated: false },
      { column: "c2", op: "contains", values: ["xyz"], negated: false },
    ] },
  }, labels, ["c1"]));
  assert.deepEqual(summary, {
    Search: "test", "Search in": "Address", Flags: "Critical", Bookmarks: "Bookmarked rows only",
    Patterns: "Login", Rules: '(Name = "abc" OR Address contains "xyz")', "Hidden columns": "Address", Sort: "Name ↓",
    "Column order": "Source order", "Column widths": `Name ${MIN_DATA_WIDTH}px, Address ${MAX_DATA_WIDTH}px`,
  });
});

test("preset previews distinguish literal searches and names from resets and list separators", () => {
  const labels = columnPickerLabels([
    { id: "a", label: "None" }, { id: "b", label: "Source order" }, { id: "c", label: "All columns" },
  ]);
  const preview = (search: string, names: string[] = []) => previewFields(presetPreview({
    version, unknown_columns: [], sortKey: null, sortDirection: null,
    filters: { search, searchColumns: ["c"], flagFilter: "all", bookmarkedOnly: false },
    hiddenColumns: ["a"], columnOrder: ["b"],
    patterns: names.map((name, i) => ({ id: String(i), name, pattern: "test" })),
  }, labels, []));
  assert.equal(preview("").Search, "None");
  assert.equal(preview("\t".repeat(65536)).Search, "None");
  const literal = preview("None", ["None"]);
  assert.equal(literal.Search, '"None"');
  assert.equal(literal.Patterns, '"None"');
  assert.equal(literal["Hidden columns"], '"None"');
  assert.equal(literal["Column order"], '"Source order"');
  assert.equal(literal["Search in"], '"All columns"');
  for (const search of ['"None"', " None ", "two  spaces"]) {
    assert.equal(preview(search).Search, JSON.stringify(search));
  }
  assert.equal(preview("", ["A, B", "C"]).Patterns, '"A, B", C');
});

test("preset previews defer large lists until expanded and retain quoted values in order", () => {
  const values = Array.from({ length: 20 }, (_, i) => `name, "${i}"`);
  const fields = presetPreview({
    version, unknown_columns: [], hiddenColumns: [], sortKey: null, sortDirection: null,
    filters: { search: "one\r\ntwo", searchColumns: [], flagFilter: "all", bookmarkedOnly: false },
    condition: { column: "c1", op: "in", values, negated: false },
  }, new Map([["c1", "Name"]]), []);
  assert.equal(fields[0].value, "one two");
  assert.equal(fields[0].fullValue?.(), "one\r\ntwo");
  const rule = fields.find(field => field.label === "Rules")!;
  assert.equal(rule.value, "Name is one of 20 values");
  assert.equal(rule.fullValue?.(), `Name is one of [${values.map(value => JSON.stringify(value)).join(", ")}]`);
});

function setup() {
  const workspace = createWorkspaceController();
  workspace.search.set("keep current search"); workspace.flagFilter.set("critical");
  workspace.bookmarkedOnly.set(true); workspace.filterByValue("c1", "old rule");
  workspace.hiddenColumns.set(new Set(["old hidden"]));
  workspace.sortKey.set("old sort"); workspace.sortDirection.set("desc");
  return workspace;
}

test("a partial preset changes the sort and keeps unspecified filters", () => {
  const workspace = setup();
  const condition = { column: "c2", op: "eq" as const, values: ["exact,value"], negated: false };
  const preset = { condition, hiddenColumns: ["c3"], sortKey: "c2", sortDirection: "asc" as const, unknown_columns: [] };
  applyPresetView(workspace, preset);
  assert.deepEqual(get(workspace.conditionPayload), condition);
  assert.deepEqual([...get(workspace.hiddenColumns)], ["c3"]);
  assert.equal(get(workspace.sortKey), "c2"); assert.equal(get(workspace.sortDirection), "asc");
  assert.equal(get(workspace.search), "keep current search"); assert.equal(get(workspace.flagFilter), "critical");
  assert.equal(get(workspace.bookmarkedOnly), true);
  workspace.dispose();
});

test("a filter snapshot restores search scope, flags and bookmarks, including explicit resets", () => {
  const workspace = setup(), other = setup();
  const preset = { condition: null, hiddenColumns: [], sortKey: null, sortDirection: null,
    filters: { search: '"日本語, quoted" -noise', searchColumns: ["c2"],
      flagFilter: "safe|critical" as const, bookmarkedOnly: true }, unknown_columns: [] };
  applyPresetView(workspace, preset);
  preset.filters.searchColumns.push("later mutation");
  assert.equal(get(workspace.search), '"日本語, quoted" -noise');
  assert.deepEqual(get(workspace.searchColumns), ["c2"]);
  assert.equal(get(workspace.flagFilter), "safe|critical");
  assert.equal(get(workspace.bookmarkedOnly), true);
  assert.equal(get(other.search), "keep current search", "a preset only updates its own case");
  applyPresetView(workspace, { ...preset, filters: {
    search: "", searchColumns: [], flagFilter: "all", bookmarkedOnly: false } });
  assert.equal(get(workspace.search), "");
  assert.deepEqual(get(workspace.searchColumns), []);
  assert.equal(get(workspace.flagFilter), "all");
  assert.equal(get(workspace.bookmarkedOnly), false);
  workspace.dispose(); other.dispose();
});

test("loading an empty-rule preset clears old rules and restores source-order sorting", () => {
  const workspace = setup();
  applyPresetView(workspace, { condition: null, hiddenColumns: [], sortKey: null, sortDirection: null, unknown_columns: [] });
  assert.equal(get(workspace.conditionPayload), null);
  assert.equal(get(workspace.conditionTree).children.length, 0);
  assert.deepEqual([...get(workspace.hiddenColumns)], []);
  assert.equal(get(workspace.sortKey), null); assert.equal(get(workspace.sortDirection), "asc");
  assert.equal(get(workspace.search), "keep current search");
  assert.equal(get(workspace.flagFilter), "critical");
  workspace.dispose();
});

test("preset saving includes only changed known column layout with owned snapshots", () => {
  const columns = ["c1", "c2", "c3"];
  const workspace = setup(), widths = workspace.columnWidths;
  widths.initialize({ columns, column_max_chars: {} });
  assert.deepEqual(changedPresetLayout(columns, [], widths.snapshot()), {});
  const order = ["c3", "c1", "c1", "removed"];
  widths.resize([["c2", 347], ["removed", 600], ["c3", NaN]]);
  const saved = changedPresetLayout(columns, order, widths.snapshot());
  assert.deepEqual(saved.columnOrder, ["c3", "c1", "c2"]);
  assert.deepEqual(Object.entries(saved.columnWidths!), [["c2", 347]]);
  widths.resize([["c2", 600]]); order.reverse();
  assert.deepEqual(saved.columnOrder, ["c3", "c1", "c2"]);
  assert.equal(saved.columnWidths!.c2, 347);
  widths.initialize({ columns: ["__proto__"], column_max_chars: {} });
  widths.resize([["__proto__", 347]]);
  const unusual = changedPresetLayout(["__proto__"], [], widths.snapshot());
  assert.equal(Object.getOwnPropertyDescriptor(unusual.columnWidths, "__proto__")?.value, 347);
  workspace.dispose();
});

test("presets restore only present column order fields and can explicitly reset order", () => {
  const workspace = setup(), other = setup();
  workspace.columnOrder.set(["c3", "c1", "c2"]);
  other.columnOrder.set(["other-order"]);
  const preset = { condition: null, hiddenColumns: ["c3"], sortKey: null, sortDirection: null, unknown_columns: [] };
  applyPresetView(workspace, preset);
  assert.deepEqual(get(workspace.columnOrder), ["c3", "c1", "c2"], "omitted layout retains the current order");
  const order = ["c2", "c3", "c1"];
  applyPresetView(workspace, { ...preset, columnOrder: order });
  order.reverse();
  assert.deepEqual(get(workspace.columnOrder), ["c2", "c3", "c1"]);
  assert.deepEqual(get(other.columnOrder), ["other-order"]);
  applyPresetView(workspace, { ...preset, columnOrder: [] });
  assert.deepEqual(get(workspace.columnOrder), []);
  assert.equal(get(workspace.search), "keep current search");
  assert.equal(get(workspace.flagFilter), "critical");
  workspace.dispose(); other.dispose();
});
