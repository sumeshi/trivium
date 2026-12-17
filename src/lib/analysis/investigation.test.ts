import test from "node:test";
import assert from "node:assert/strict";
import { labelLogs, logFilters, type LogSource } from "./logs.ts";
import { difference, groupRows } from "./compare.ts";
import type { Cell, QueryFilters } from "../types";

function cell(text: string): Cell {
  return { text, kind: "string", truncated: false, length: text.length };
}

function source(id: string, filters?: QueryFilters): LogSource {
  return { id, name: id, time: id, fields: ["message"], enabled: true,
    columns: [id, "message"], labels: new Map(), filters };
}

test("identical filenames keep distinct sources even when only some logs match", () => {
  const logs = labelLogs(["a", "b", "c"].map(id => ({ id, name: "access.log" })));
  assert.equal(new Set(logs.map(log => log.name)).size, 3);
  assert.deepEqual(labelLogs(logs.slice(1)), logs.slice(1));
});

test("timeline counts retain the literal and applied scope and exclude invalid dates", () => {
  const filters: QueryFilters = { search: "one", searchColumns: ["message"], bookmarkedOnly: true,
    flagFilter: "all", condition: { tag: "test", negated: false } };
  const original = structuredClone(filters);
  const literal = ' "x" | y ';
  const log = source("a", filters);
  const input = logFilters(log, literal, true, log.time);
  assert.deepEqual(input.condition, { kind: "and", children: [original.condition,
    { column: "", op: "contains", values: [literal], negated: false },
    { column: "a", op: "ge", values: ["1677-09-21T00:12:43.145224192Z"], negated: false }] });
  assert.equal(input.bookmarkedOnly, true);
  assert.deepEqual(filters, original);
  assert.deepEqual(logFilters(log, literal, false).condition,
    { column: "", op: "contains", values: [literal], negated: false });
  assert.equal(logFilters(log, "", false).search, "");
  assert.throws(() => logFilters(source("a"), literal, true), /filters/);
});

test("comparison groups full typed values after exclusions and highlights Unicode differences", () => {
  const rows = [cell("1"), cell("1"), { ...cell("1"), kind: "int" as const }].map((ua, index) =>
    ({ index, cells: { ua, time: cell(String(index)) } }));
  assert.equal(groupRows(rows, ["time", "ua"]).length, 3);
  assert.deepEqual(groupRows(rows, ["ua"]).map(p => p.indices), [[0, 1], [2]]);
  const prefix = "x".repeat(5000);
  assert.deepEqual(difference(cell(prefix + "😀abc"), cell(prefix + "😁abc")),
    { prefix, change: "😁", suffix: "abc" });
  assert.equal(difference(cell("abc"), cell("ac")).change, "∅");
});
