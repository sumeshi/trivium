import test from "node:test";
import assert from "node:assert/strict";
import type { Backend } from "../backend";
import { countLog, logLabels, logFilters, type LogSource } from "./logs.ts";
import { difference, groupRows } from "./compare.ts";
import type { Cell, QueryFilters } from "../types";

function cell(text: string): Cell {
  return { text, kind: "string", truncated: false, length: text.length };
}

function source(id: string, filters?: QueryFilters): LogSource {
  return { id, name: id, time: id, fields: ["message"], enabled: true,
    columns: [id, "message"], labels: new Map(), filters };
}

test("same-name logs use UUIDs independent of tab order, including matching prefixes", () => {
  const logs = ["12345678-a", "12345678-b", "abcdef01-c"].map(id => ({ id, name: "access.log" }));
  logs.push({ id: "unique", name: "vpn.log" });
  const labels = logLabels(logs);
  assert.equal(labels.size, 3);
  assert.equal(labels.get("12345678-b"), "access.log [12345678-b]");
  assert.equal(labels.get("abcdef01-c"), "access.log [abcdef01]");
  assert.deepEqual(logLabels(logs.reverse()), labels);
});

test("unvisited batch tabs merge only when no saved filters exist", async () => {
  let status = "missing";
  const api = {
    loadViewState: async () => ({ status }),
    queryProjectRows: async () => ({ total_filtered_rows: 2 }),
  } as unknown as Backend;
  assert.equal((await countLog(api, source("a"), "", "id", true, "time")).expectedCount, 2);
  status = "unreadable";
  await assert.rejects(countLog(api, source("a"), "", "id", true, "time"), /filters/);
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
