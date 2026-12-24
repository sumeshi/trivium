import assert from "node:assert/strict";
import test from "node:test";
import { clearMocks, mockIPC } from "@tauri-apps/api/mocks";
import type * as Wire from "./generated/engine";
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
    await backend.queryProjectRows(uiRequest);
    const queryCall = calls.shift()!;
    assert.equal(queryCall.command, "query_project_rows");
    assert.deepEqual(JSON.parse(JSON.stringify(queryCall.args)), {
      requestId: "owner", pageColumns: ["c1"], selectedRowIds: [3], payload: wireRequest,
    });

    await backend.queryProjectRows({ ...query, projectId: "case", requestId: "defaults" });
    const defaultCall = calls.shift()!;
    assert.deepEqual(JSON.parse(JSON.stringify(defaultCall.args)), {
      requestId: "defaults",
      payload: { ...wireRequest, offset: null, limit: null },
    });

    await backend.updateFlag({ ...patch, projectId: "case", rowIndex: 3 });
    const patchCall = calls.shift()!;
    assert.equal(patchCall.command, "update_flag");
    assert.deepEqual(JSON.parse(JSON.stringify(patchCall.args)), {
      payload: { projectId: "case", row_index: 3, ...wirePatch },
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
