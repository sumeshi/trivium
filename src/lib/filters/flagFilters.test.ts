import assert from "node:assert/strict";
import { test } from "node:test";
import {
  FLAG_FILTER_VALUES, checkedFlags, encodeFlagFilter, isFlagFilterValue, parseFlagFilter, toggleFlagFilter,
} from "./flagFilters.ts";
import { buildBulkAnnotateArgs } from "../annotations/bulkAnnotation.ts";
import { buildExportArgs } from "../exports/exportFlow.ts";

test("all sixteen flag selections round-trip without special combination options", () => {
  for (let mask = 0; mask < 16; mask += 1) {
    const selected = FLAG_FILTER_VALUES.filter((_, index) => (mask & (1 << index)) !== 0);
    const encoded = encodeFlagFilter([...selected].reverse());
    assert.deepEqual(checkedFlags(encoded), selected);
    assert.deepEqual(parseFlagFilter(encoded), selected.length ? selected : FLAG_FILTER_VALUES);
    assert.ok(isFlagFilterValue(encoded));
    assert.equal(encoded, selected.join("|") || "all");
  }
});

test("the first check narrows the results and clearing the last check restores all rows", () => {
  let current = toggleFlagFilter("all", "critical");
  assert.equal(current, "critical");
  current = toggleFlagFilter(current, "safe");
  current = toggleFlagFilter(current, "none");
  assert.equal(current, "safe|critical|none");
  current = toggleFlagFilter(current, "critical");
  current = toggleFlagFilter(current, "none");
  assert.equal(current, "safe");
  assert.equal(toggleFlagFilter(current, "safe"), "all");
});

test("only canonical flag selections are accepted", () => {
  assert.deepEqual(parseFlagFilter("none"), ["none"]);
  for (const unknown of ["priority", "", "none|safe|safe", "none|safe", " safe | none ",
    "future", "safe|future", "safe|", "safe|all", "safe|priority", null, []]) {
    assert.equal(parseFlagFilter(unknown), null);
    assert.equal(isFlagFilterValue(unknown), false);
  }
});

test("export and bulk keep the same composite flag query unchanged", () => {
  const flag = "safe|critical|none" as const;
  const filters = { search: "needle", searchColumns: ["hidden"], flagFilter: flag,
    bookmarkedOnly: true, condition: null };
  const bulk = buildBulkAnnotateArgs({ projectId: "project", target: "filtered", selection: { ids: new Set() },
    filters, sortKey: "rank", sortDirection: "desc", patch: { memo: "checked" } });
  const exported = buildExportArgs("project", { search: filters.search,
    searchColumns: filters.searchColumns, flagFilter: flag, bookmarkedOnly: true, condition: null,
    sortKey: "rank", sortDirection: "desc", selection: { ids: new Set() }, totalRows: 40, totalFilteredRows: 8,
    selectedCount: 0, allColumns: ["rank", "hidden"], annotationSourceLabels: new Map(), visibleColumns: ["rank"] },
  { scope: "filtered", columns: ["rank"], includeAnnotations: true }, "result.csv");
  assert.equal(bulk.flagFilter, flag);
  assert.equal(exported.flagFilter, flag);
  assert.deepEqual(bulk.searchColumns, exported.searchColumns);
  assert.equal(bulk.search, exported.search);
  assert.equal(bulk.sortKey, exported.sortKey);
  assert.equal(bulk.sortDirection, exported.sortDirection);
});
