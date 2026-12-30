import assert from "node:assert/strict";
import test from "node:test";
import { clearMocks, mockIPC } from "@tauri-apps/api/mocks";
import * as Wire from "./generated/engine.ts";
import { createBackend, type AnnotationPatch, type QueryProjectRowsArgs } from "./backend.ts";
import type { QuerySpec } from "./types.ts";

// Compile-time checks ensure UI normalization still fits actual Rust inputs.
const query: QuerySpec = { search: "x", searchColumns: ["c2"], condition: null,
  flagFilter: "safe|none", bookmarkedOnly: false, sortKey: null, sortDirection: "asc" };
const uiRequest: QueryProjectRowsArgs = { ...query, projectId: "case", requestId: "owner",
  offset: 0, limit: 50, pageColumns: ["c1"], selectedRowIds: [3] };
const wireRequest: Wire.QueryRowsPayload = { projectId: "case", offset: 0, limit: 50, ...query };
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
const statuses: Wire.ViewStateStatus[] = ["ok", "missing", "unreadable"];
const applyRequest: Wire.BulkApplyRequest = {
  projectId: "case", target: "all", flag: "safe", previewToken: "token", expectedResultToken: null,
};
const selection: Wire.Selection = { schema: "abc", exclude: [1] };

test("backend payloads keep wire keys, explicit clearing, and omitted patch fields", async () => {
  const globals = globalThis as unknown as Record<string, unknown>;
  const previousWindow = globals.window;
  globals.window = { crypto: globalThis.crypto };
  const calls: Array<{ command: string; args: unknown }> = [];
  mockIPC((command, args) => {
    calls.push({ command, args: structuredClone(args) });
    if (command === "query_project_rows" || command === "update_flag") return {};
    throw new Error("Unexpected IPC " + command);
  });
  try {
    const backend = createBackend();
    const tableFormats = { c1: "dd/MM/yyyy" };
    await backend.queryProjectRows({ ...uiRequest, tableFormats });
    const queryCall = calls.shift()!;
    assert.equal(queryCall.command, "query_project_rows");
    assert.deepEqual(JSON.parse(JSON.stringify(queryCall.args)), {
      requestId: "owner", pageColumns: ["c1"], selectedRowIds: [3], payload: { ...wireRequest, tableFormats },
    });

    await backend.queryProjectRows({ ...query, projectId: "case", requestId: "defaults" });
    const defaultCall = calls.shift()!;
    assert.deepEqual(JSON.parse(JSON.stringify(defaultCall.args)), {
      requestId: "defaults",
      payload: { ...wireRequest, offset: null, limit: null },
    });

    const flagBaseline = { value: "safe" as const };
    await Promise.all([
      backend.updateFlag({ ...patch, projectId: "case", rowIndex: 3, flag: "", flagBaseline }),
      backend.updateFlag({ projectId: "case", rowIndex: 3, flag: "critical", flagBaseline }),
    ]);
    const patchCall = calls.shift()!;
    assert.equal(patchCall.command, "update_flag");
    assert.deepEqual(JSON.parse(JSON.stringify(patchCall.args)), {
      payload: { projectId: "case", row_index: 3, ...wirePatch, flag: "", expectedFlag: "safe" },
    });

    assert.deepEqual(calls.shift()?.args, {
      payload: { projectId: "case", row_index: 3, flag: "critical", expectedFlag: "" },
    });

    await backend.updateFlag({ projectId: "case", rowIndex: 4, memo: null });
    const clearCall = calls.shift()!;
    assert.deepEqual(JSON.parse(JSON.stringify(clearCall.args)), {
      payload: { projectId: "case", row_index: 4, memo: null },
    });
    assert.equal(calls.length, 0);
  } finally {
    clearMocks();
    if (previousWindow === undefined) delete globals.window;
    else globals.window = previousWindow;
  }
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
  assert.deepEqual(statuses, ["ok", "missing", "unreadable"]);
  assert.equal(applyRequest.previewToken, "token");
  assert.deepEqual(selection.exclude, [1]);
  assert.equal(Wire.CELL_KINDS.length, 8);
});
