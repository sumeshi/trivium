import assert from "node:assert/strict";
import { test } from "node:test";
import { columnDisplayNames, columnLabelList, columnPickerLabels, filterColumnLabels } from "./columnLabelFilter.ts";

const metadata = (labels: Map<string, string>) =>
  [...labels].map(([id, label], order) => ({ id, label, source: label, order }));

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

test("preview and picker names distinguish blank headings without changing source labels", () => {
  const headings = ["code", "", " ", "  ", "\t\u0085\uFEFF", " name "];
  const ids = headings.map((_, index) => `c${index + 1}`);
  const labels = new Map(ids.map((id, index) => [id, headings[index]]));
  const expected = ["code", "column 2", "column 3", "column 4", "column 5", " name "];
  const picker = columnPickerLabels(ids, metadata(labels));
  assert.deepEqual(columnDisplayNames(headings), expected);
  assert.deepEqual([...picker.values()], expected);
  assert.deepEqual(filterColumnLabels([...ids].reverse(), picker, "column 3"), ["c3"]);
  assert.deepEqual([...labels.values()], headings);
});

test("blank headings cannot shadow a literal positional label", () => {
  const names = columnDisplayNames([" ", "column 1", "column 1 (column 1)"]);
  assert.deepEqual(names, ["column 1 (unnamed)", "column 1", "column 1 (column 1)"]);
});

test("column pickers distinguish repeated source headers by their original positions", () => {
  const columns = Array.from({ length: 4096 }, (_, index) => `c${index + 1}`);
  const labels = new Map([["c1", "Host"], ["c2", "Time"], ["c4096", "Host"]]);
  const pickerLabels = columnPickerLabels(columns, metadata(labels));
  assert.equal(pickerLabels.size, 4096);
  assert.equal(pickerLabels.get("c1"), "Host (column 1)");
  assert.equal(pickerLabels.get("c2"), "Time");
  assert.equal(pickerLabels.get("c3"), "c3");
  assert.equal(pickerLabels.get("c4096"), "Host (column 4096)");
  assert.deepEqual(filterColumnLabels(columns, pickerLabels, "(column 4096)"), ["c4096"]);
  assert.equal(labels.get("c1"), "Host");
});

test("generated picker labels do not hide a literal positional source header", () => {
  const labels = new Map([["c1", "Host"], ["c2", "Host (column 1)"], ["c3", "Host"]]);
  const pickerLabels = columnPickerLabels(["c1", "c2", "c3"], metadata(labels));
  assert.equal(new Set(pickerLabels.values()).size, 3);
  assert.equal(pickerLabels.get("c2"), "Host (column 1)");
});

test("projected headers keep their CSV positions even when a duplicate was excluded", () => {
  const columns = ["a", "b", "c"];
  const labels = columnPickerLabels(columns, [
    { id: "a", label: "ip", source: "ip", order: 0, source_position: 3 },
    { id: "b", label: "column 4", source: "", order: 1, source_position: 4 },
    { id: "c", label: "ip (column 3)", source: "ip (column 3)", order: 2 },
  ]);
  assert.deepEqual([...labels.values()], ["ip (column 3) (column 3)", "column 4", "ip (column 3)"]);
});
