import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";

import { buildExportArgs, createProjectExports, exportFileName } from "./exportFlow.ts";
import type { ExportProjectArgs, ExportResult } from "../backend.ts";
import type { ExportSnapshot } from "../table/state.ts";
import { queueToast, showToast, toast } from "../utils/toast.ts";

const snapshot: ExportSnapshot = {
  query: {
    search: "alpha",
    expectedResultToken: "captured",
    searchColumns: ["c000002"],
    condition: null,
    flagFilter: "suspicious|critical",
    bookmarkedOnly: true,
    sortKey: "c000001",
    sortDirection: "desc",
  },
  selection: { ids: new Set([4, 2]) },
  totalRows: 10,
  totalFilteredRows: 3,
  selectedCount: 2,
  allColumns: ["c000001", "c000002", "c000003"],
  annotationSourceLabels: new Map([["c000003", "trivium-critical"]]),
  visibleColumns: ["c000001", "c000002"],
};

test("filtered export sends the query scope but no selection ids", () => {
  const args = buildExportArgs(
    "p1",
    snapshot,
    { scope: "filtered", includeAnnotations: true },
    "/tmp/out.csv"
  );
  assert.equal(args.scope, "filtered");
  assert.equal(args.expectedResultToken, "captured");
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
    { scope: "selected", columns: snapshot.visibleColumns, includeAnnotations: false },
    "/tmp/out.csv"
  );
  assert.deepEqual(args.rowIndices, [4, 2]);
  assert.equal(args.expectedResultToken, "captured");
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
  jobs.get(b.requestId)!.resolve({ rows: 1, columns: [], columnIds: [], warnings: [] });
  await second;
  assert.deepEqual(notices, ["Exported 1 row to CSV for second.csv."]);
  assert.deepEqual(get(exports.pending), []);
});

test("simultaneous same-name CSV exports retain both tab labels through completion", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const deliveries = new Map<string, { resolve: (result: ExportResult) => void; reject: (error: string) => void }>();
  const exports = createProjectExports({
    exportProject: ({ projectId }) => new Promise((resolve, reject) => deliveries.set(projectId, { resolve, reject })),
    cancelOperation: async () => 0,
  }, queueToast, showToast);
  const first = exports.start({ projectId: "alpha", destination: "/chosen/a.csv" }, "case.csv [alpha]");
  const second = exports.start({ projectId: "beta", destination: "/chosen/b.csv" }, "case.csv [beta]");
  assert.deepEqual(get(exports.pending).map(task => task.sourceName), ["case.csv [alpha]", "case.csv [beta]"]);

  deliveries.get("alpha")!.reject("Choose its destination again.");
  deliveries.get("beta")!.resolve({ rows: 1, columns: [], columnIds: [], warnings: ["One column was renamed."] });
  await Promise.all([first, second]);
  assert.deepEqual(get(exports.pending), []);
  assert.deepEqual(get(toast), {
    message: "Failed to export CSV for case.csv [alpha]. Choose its destination again.",
    tone: "error",
  });
  t.mock.timers.tick(3200);
  assert.deepEqual(get(toast), {
    message: "Exported 1 row to CSV for case.csv [beta]. One column was renamed.",
    tone: "success",
  });
  t.mock.timers.tick(3200);
  assert.equal(get(toast), null);
});

test("a detached file save failure survives another tab's success", () => runSvelteTest(String.raw`
globalThis.window={};
const {mock}=await import("node:test");
const {mockIPC,clearMocks}=await import("@tauri-apps/api/mocks");
const {get}=await import("svelte/store");
const {toast}=await import("./src/lib/utils/toast.ts");
const {saveProjectFile}=await import("./src/lib/saveDestination.ts");
mock.timers.enable({apis:["setTimeout"]});
const forgotten=[];
mockIPC((command,args)=>{
  if(command==="choose_save_destination")return "/out/"+args.suggestedName;
  assert.equal(command,"forget_save_destination");forgotten.push(args.projectId);
});
const save=(kind,id,fail)=>{
  let attached=true;
  return saveProjectFile({
    kind,projectId:id,sourceName:"secu\u200brity.csv",suggestedName:id,
    isCurrent:()=>attached,
    write:async()=>{attached=false;if(fail)throw Error("Disk full");},
  });
};
await save("preset","a",true);
await save("importReport","b",false);
assert.deepEqual(forgotten,["a"]);
assert.deepEqual(get(toast),{message:'Could not save preset for "secu\\u200brity.csv" [a]. Disk full',tone:"error"});
mock.timers.tick(3200);
assert.deepEqual(get(toast),{message:'Exported import report for "secu\\u200brity.csv" [b].',tone:"success"});
mock.timers.tick(3200);
assert.equal(get(toast),null);
mock.timers.reset();clearMocks();
`));

test("immediate notifications still replace one another without discarding queued completions", (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  queueToast("First export completion.", "error");
  queueToast("Second export completion.", "success");
  showToast("Copied source path.");
  showToast("Save your note.", "error");
  assert.deepEqual(get(toast), { message: "Save your note.", tone: "error" });

  t.mock.timers.tick(3200);
  assert.equal(get(toast)?.message, "First export completion.");
  t.mock.timers.tick(3200);
  assert.equal(get(toast)?.message, "Second export completion.");
  t.mock.timers.tick(3200);
  assert.equal(get(toast), null);
});
