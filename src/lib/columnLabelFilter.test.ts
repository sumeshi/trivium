import assert from "node:assert/strict";
import { test } from "node:test";
import { filterColumnLabels } from "./columnLabelFilter.ts";

const columns = ["c1", "c2", "c3", "RawName"];
const labels = new Map([
  ["c1", "ΟΣ"],
  ["c2", "[Event].Name"],
  ["c3", "Key"],
]);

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
