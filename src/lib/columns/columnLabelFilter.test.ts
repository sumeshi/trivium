import assert from "node:assert/strict";
import { test } from "node:test";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { detailCopyRow } from "../table/rowDetails.ts";
import { columnLabelList, columnPickerLabels, filterColumnLabels } from "./columnLabelFilter.ts";

const columns = ["c1", "c2", "c3", "RawName"];
const labels = new Map([
  ["c1", "ΟΣ"],
  ["c2", "[Event].Name"],
  ["c3", "Key"],
]);

test("inline column lists distinguish literal headings from separators and placeholders", () => {
  for (const name of ["event, user", '"event"', "user ", "user  name", "user\nname", "All data columns", ""]) {
    assert.equal(columnLabelList(["a", "b"], new Map([["b", name]])), "a, " + JSON.stringify(name));
  }
});

test("hidden characters in a heading stay visible without changing lookup or copy", () => {
  const raw = "ho\u200bst";
  const shown = '"ho\\u200bst"';
  const names = ["host", raw, shown, " " + shown, "ho\\u200bst"];
  const ids = names.map((_, i) => "c" + i);
  const labels = columnPickerLabels(ids.map((id, i) => ({ id, label: names[i] })));
  assert.equal(labels.get("c1"), shown);
  assert.equal(new Set(labels.values()).size, names.length);
  assert.equal(columnLabelList(["c1"], labels), shown);
  assert.deepEqual(filterColumnLabels(ids, labels, raw), ["c1"]);
  assert.deepEqual(filterColumnLabels(["c0", "c1"], labels, shown), ["c1"]);
  const c1 = { text: "ok", kind: "string", truncated: false, length: 2 } as const;
  assert.equal(detailCopyRow(["c1"], labels, { c1 }), raw + ": ok");
});

test("column selection folds Unicode case like scoped search", () => {
  assert.deepEqual(filterColumnLabels(columns, labels, "οσ"), ["c1"]);
  assert.deepEqual(filterColumnLabels(columns, labels, "ος"), ["c1"]);
  assert.deepEqual(filterColumnLabels(columns, labels, "key"), ["c3"]);
});

test("column selection uses literal text, keeps order and falls back to IDs", () => {
  assert.deepEqual(filterColumnLabels(columns, labels, " [event]. "), ["c2"]);
  assert.deepEqual(filterColumnLabels(columns, labels, ".*"), []);
  assert.deepEqual(filterColumnLabels(columns, labels, "raw"), ["RawName"]);
  assert.deepEqual(filterColumnLabels(columns, labels, "  "), columns);
});

test("large pasted headings match to the final character", () => {
  const prefix = "x.".repeat(50000);
  const names = new Map([["a", prefix + "ΟΣA"], ["b", prefix + "ΟΣB"]]);
  assert.deepEqual(filterColumnLabels(["a", "b"], names, prefix + "οςb"), ["b"]);
});

test("column lookup accepts the visible heading and preserves literal repeated spaces", () => {
  const labels = new Map([["a", "Event ID (column 1)"], ["b", "Event  ID (column 2)"]]);
  assert.deepEqual(filterColumnLabels(["a", "b"], labels, "Event ID (column 2)"), ["b"]);
  assert.deepEqual(filterColumnLabels(["a", "b"], labels, "Event  ID"), ["b"]);
});

test("column pickers distinguish repeated source headers by their original positions", () => {
  const columns = Array.from({ length: 4096 }, (_, index) => `c${index + 1}`);
  const labels = new Map([["c1", "Host (column 1)"], ["c2", "Time"], ["c4096", "Host (column 4096)"]]);
  const pickerLabels = columnPickerLabels(columns.map((id, order) => ({
    id, order, label: labels.get(id) ?? id, source: order === 0 || order === 4095 ? "Host" : id,
  })));
  assert.equal(pickerLabels.size, 4096);
  assert.equal(pickerLabels.get("c1"), "Host (column 1)");
  assert.equal(pickerLabels.get("c2"), "Time");
  assert.equal(pickerLabels.get("c3"), "c3");
  assert.equal(pickerLabels.get("c4096"), "Host (column 4096)");
  assert.deepEqual(filterColumnLabels(columns, pickerLabels, "(column 4096)"), ["c4096"]);
});

test("column selectors defer wide option lists without losing the current selection", () => runSvelteTest(String.raw`
const {FULL_COLUMN_LIMIT} = await import("./src/lib/columns/columnWindow.ts");
const Select = await compileHeadless("filters/ColumnSelect");
const columns = Array.from({length: FULL_COLUMN_LIMIT + 1}, (_, i) => "c"+i);
const select = await mountHeadless(Select, { columns, labels: new Map(), value: columns.at(-1), choose() {} });
const options = () => select.$capture_state().choices;
assert.deepEqual(options(), [columns.at(-1)]);
select.$set({value: "unavailable"}); await tick();
assert.deepEqual(options(), [], "the IOC editor supplies its own unavailable column");
select.$set({value: ""}); await tick();
assert.deepEqual(options(), [], "empty choices are supplied by the caller");
select.$set({columns: columns.slice(1)}); await tick();
assert.deepEqual(options(), columns.slice(1));
select.$set({columns, value: "c3"}); await tick();
assert.deepEqual(options(), ["c3"]);
select.$capture_state().expand(); await tick();
assert.deepEqual(options(), columns);
select.$set({value: "c4"}); await tick();
assert.deepEqual(options(), columns);
const other = await mountHeadless(Select, { columns, labels: new Map(), value: "c8", choose() {} });
other.$capture_state().expand(); await tick();
assert.deepEqual(options(), ["c4"], "opening another selector keeps only the selected value");
assert.deepEqual(other.$capture_state().choices, columns);
select.$capture_state().expand(); await tick();
assert.deepEqual(options(), columns);
assert.deepEqual(other.$capture_state().choices, ["c8"]);
other.$destroy();
select.$destroy();
`));
