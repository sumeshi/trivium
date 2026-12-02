import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";

import { buildExportArgs, createProjectExports, exportFileName } from "./exportFlow.ts";
import type { ExportProjectArgs, ExportResult } from "./backend.ts";
import type { ExportSnapshot } from "./components/project_view/state.ts";

const snapshot: ExportSnapshot = {
  search: "alpha",
  searchColumns: ["c000002"],
  condition: null,
  flagFilter: "suspicious|critical",
  bookmarkedOnly: true,
  sortKey: "c000001",
  sortDirection: "desc",
  rowIndices: [4, 2],
  totalRows: 10,
  totalFilteredRows: 3,
  selectedCount: 2,
  visibleColumns: ["c000001", "c000002"],
};

test("filtered export sends the query scope but no selection ids", () => {
  const args = buildExportArgs(
    "p1",
    snapshot,
    { scope: "filtered", useVisibleColumns: false, includeAnnotations: true },
    "/tmp/out.csv"
  );
  assert.equal(args.scope, "filtered");
  assert.deepEqual(args.searchColumns, ["c000002"]);
  assert.equal(args.flagFilter, "suspicious|critical");
  assert.equal(args.bookmarkedOnly, true);
  assert.equal(args.rowIndices, undefined);
  assert.equal(args.columns, undefined);
});

test("selected export sends the frozen row ids and optional output columns", () => {
  const args = buildExportArgs(
    "p1",
    snapshot,
    { scope: "selected", useVisibleColumns: true, includeAnnotations: false },
    "/tmp/out.csv"
  );
  assert.deepEqual(args.rowIndices, [4, 2]);
  assert.deepEqual(args.columns, ["c000001", "c000002"]);
  assert.equal(args.includeAnnotations, false);
});

test("the default export name preserves the full project stem, including dots", () => {
  const date = new Date(2026, 10, 11, 9, 5, 7);
  for (const stem of ["logs", "case.01", "case.02", "logs.jsonl"]) {
    assert.equal(exportFileName(stem, date), `20261111-090507_trivium_${stem}.csv`);
  }
  assert.equal(exportFileName("", date), "20261111-090507_trivium_trivium-export.csv");
});

test("project cancellation routes to the owner and uses the actual native completion", async () => {
  const jobs = new Map<string, { resolve: (result: ExportResult) => void; reject: (error: unknown) => void }>();
  const cancels: string[] = [], notices: string[] = [];
  const exports = createProjectExports({
    exportProject: ({ requestId }) => new Promise((resolve, reject) => {
      assert.ok(requestId);
      jobs.set(requestId, { resolve, reject });
    }),
    cancelOperation: async (requestId) => { cancels.push(requestId); return 1; },
  }, message => { notices.push(message); });
  const args: ExportProjectArgs = { projectId: "a", destination: "/chosen/a.csv" };
  const first = exports.start(args, "first.csv");
  await exports.start(args, "duplicate.csv");
  const second = exports.start({ ...args, projectId: "b" }, "second.csv");
  const [a, b] = get(exports.pending);
  assert.equal(jobs.size, 2);

  await Promise.all([exports.cancel(a.requestId), exports.cancel(a.requestId)]);
  assert.deepEqual(cancels, [a.requestId]);
  assert.deepEqual(get(exports.pending).map(task => task.cancelling), [true, false]);
  jobs.get(a.requestId)!.reject("Cancelled.");
  await first;
  assert.deepEqual(notices, []);
  assert.deepEqual(get(exports.pending), [b]);

  await exports.cancel(b.requestId);
  jobs.get(b.requestId)!.resolve({ rows: 1, columns: [], warnings: [] });
  await second;
  assert.deepEqual(notices, ["Exported 1 row to CSV."]);
  assert.deepEqual(get(exports.pending), []);
});
