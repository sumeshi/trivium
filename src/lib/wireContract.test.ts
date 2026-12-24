import assert from "node:assert/strict";
import test from "node:test";
import * as Wire from "./generated/engine.ts";
import type { AnnotationPatch, QueryProjectRowsArgs } from "./backend";
import type { QuerySpec } from "./types";

// Compile-time checks ensure UI normalization still fits actual Rust inputs.
const query: QuerySpec = { search: "x", searchColumns: [], condition: null,
  flagFilter: "safe|none", bookmarkedOnly: false, sortKey: null, sortDirection: "asc" };
const wireQuery: Wire.QuerySpec = query;
const uiRequest: QueryProjectRowsArgs = { ...query, projectId: "case", requestId: "owner" };
const wireRequest: Wire.QueryRowsPayload = { ...uiRequest, offset: null, limit: null };
const patch: AnnotationPatch = { memo: null, tags: [], bookmarked: false };
const wirePatch: Partial<Wire.AnnotationPatch> = patch;

const pageRequest: Wire.PageRequest = { projectId: "case", pageColumns: ["c1"], offset: 0, limit: null };
const cellRequest: Wire.GetCellPayload = { projectId: "case", rowIndex: 0, columnId: "c1" };
const dupesRequest: Wire.DupesRequest = { projectId: "case", columns: ["c1"], mode: "duplicates", pageColumns: [] };
const surroundRequest: Wire.SurroundRequest = { projectId: "case", rowIndex: 0, column: "c1", mode: "window", count: 5, offset: 0 };
const diffRequest: Wire.DiffProjectsPayload = { projectIdA: "a", projectIdB: "b", keyColumns: ["c1"], allowOverwrite: false };
const saveView: Wire.SaveViewStatePayload = {
  projectId: "case", state: null as unknown as Wire.ViewState, expectedRevision: null,
};
const statuses: Wire.ViewStateStatus[] = ["ok", "missing", "unreadable", "newer"];
const applyRequest: Wire.BulkApplyRequest = {
  projectId: "case", target: "all", flag: "safe", previewToken: "token", expectedResultToken: null,
};
const selection: Wire.Selection = { schema: "abc", exclude: [1] };

test("UI query and patch retain wire field names and explicit clearing", () => {
  assert.equal(wireQuery.flagFilter, "safe|none");
  assert.equal(wireRequest.projectId, "case");
  assert.deepEqual(JSON.parse(JSON.stringify(wirePatch)), { memo: null, tags: [], bookmarked: false });
});

test("generated analysis limits, defaults, and CLI payloads stay available", () => {
  assert.equal(Wire.MAX_HISTOGRAM_BUCKETS, 4096);
  assert.equal(Wire.MIN_HISTOGRAM_BUCKETS, 1);
  assert.equal(Wire.MIN_RARE_MAX, 0);
  assert.equal(Wire.analysisDefaults.stats.bucketCount, 50);
  assert.equal(Wire.analysisDefaults.stats.rareMax, 1);
  assert.deepEqual(pageRequest.pageColumns, ["c1"]);
  assert.equal(cellRequest.columnId, "c1");
  assert.equal(dupesRequest.mode, "duplicates");
  assert.equal(surroundRequest.count, 5);
  assert.equal(diffRequest.allowOverwrite, false);
  assert.equal(saveView.expectedRevision, null);
  assert.deepEqual(statuses, ["ok", "missing", "unreadable", "newer"]);
  assert.equal(applyRequest.previewToken, "token");
  assert.deepEqual(selection.exclude, [1]);
  assert.equal(Wire.CELL_KINDS.length, 8);
});
