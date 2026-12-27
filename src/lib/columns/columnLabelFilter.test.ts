import assert from "node:assert/strict";
import { test } from "node:test";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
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

test("wide rule and group selectors keep the current column until first use", () => runSvelteTest(String.raw`
const Select = await compileHeadless("filters/ColumnSelect");
const columns = Array.from({length: 161}, (_, i) => "c"+i);
const select = await mountHeadless(Select, { columns, labels: new Map(), value: "c160", choose() {} });
const options = () => select.$capture_state().choices;
assert.deepEqual(options(), ["c160"]);
select.$set({value: ""}); await tick();
assert.deepEqual(options(), [], "Search in has its own option");
select.$capture_state().expand(); await tick();
assert.deepEqual(options(), columns);
select.$set({value: "c3"}); await tick();
assert.deepEqual(options(), columns);
select.$destroy();
`));
