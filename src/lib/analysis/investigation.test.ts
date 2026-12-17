import test from "node:test";
import assert from "node:assert/strict";
import { logPage, type LogSource } from "./logs.ts";
import { difference, groupRows } from "./compare.ts";
import type { QueryProjectRowsArgs, QueryProjectRowsResponse } from "../backend";
import type { Cell, QueryFilters } from "../types";

function cell(text: string): Cell {
  return { text, kind: "string", truncated: false, length: text.length };
}

function source(id: string, filters?: QueryFilters): LogSource {
  return { id, name: id, time: id, fields: ["message"], enabled: true,
    columns: [id, "message"], labels: new Map(), filters };
}

const data: Record<string, (string | undefined)[]> = {
  a: [undefined, undefined, "1750000000000000001", "1750000000000000003", undefined],
  b: ["1750000000000000000", "1750000000000000001", "1750000000000000002"],
};

async function read({ projectId, offset = 0, limit = 2 }: QueryProjectRowsArgs) {
  const values = data[projectId];
  return {
    result_token: projectId, total_filtered_rows: values.length, offset,
    rows: values.slice(offset, offset + limit).map((datetime_nanos, index) => ({
      row_index: offset + index, cells: { [projectId]: { ...cell("time"), datetime_nanos } },
    })),
  } as QueryProjectRowsResponse;
}

test("timeline merges nanosecond ties in source order and skips undated pages without losing heads", async () => {
  const logs = [source("a"), source("b")];
  const first = await logPage(read, logs, "", false, true, [], 2);
  const next = await logPage(read, logs, "", false, true, first.cursors, 2);
  const last = await logPage(read, logs, "", false, true, next.cursors, 2);
  assert.deepEqual(first.cursors.map(c => c.offset), [3, 1]);
  assert.deepEqual([...first.events, ...next.events, ...last.events].map(e => e.log.id + e.row.row_index),
    ["b0", "a2", "b1", "b2", "a3"]);
  assert.equal(last.more, false);
  await assert.rejects(logPage(read, logs, "", false, true, [{ offset: 1, token: "old", total: 5 }]), /changed/);
});

test("literal log searches compose with each applied scope without mutating it", async () => {
  const filters: QueryFilters = { search: "one", searchColumns: ["message"], bookmarkedOnly: true,
    flagFilter: "all", condition: { tag: "test", negated: false } };
  const original = structuredClone(filters);
  const literal = ' "x" | y ';
  const page = await logPage(async args => {
    assert.deepEqual(args.condition, { kind: "and", children: [original.condition,
      { column: "", op: "contains", values: [literal], negated: false }] });
    assert.deepEqual(args.searchColumns, ["message"]);
    assert.equal(args.bookmarkedOnly, true);
    assert.equal(args.sortKey, null);
    return read(args);
  }, [source("a", filters)], literal, true, false);
  assert.equal(page.events.length, 5);
  assert.deepEqual(filters, original);
  await assert.rejects(logPage(read, [source("a")], literal, true, false), /filters/);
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
