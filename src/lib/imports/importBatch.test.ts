import assert from "node:assert/strict";
import { afterEach, test } from "node:test";
import { get } from "svelte/store";
import { clearMocks, mockIPC } from "@tauri-apps/api/mocks";
import { createBackend } from "../backend.ts";
import type { Backend, CreateProjectArgs } from "../backend.ts";
import { acceptSave, flushAllSaves, reopenSaveAdmission } from "../workspace/saveDrain.ts";
import { createProjectController } from "../stores/projects.ts";
import type { LoadProjectResponse, ProjectListing, ProjectSummary } from "../types.ts";

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
function summary(id: string): ProjectSummary {
  return { meta: { description: null, source_sha256: null, source_format: null, source_size: null, source_path: null, created_with_version: "0.8.0", has_json_types: false, columns: [], id, name: id, source_file_name: id, created_at: "2026-11-15",
    total_records: 2, flagged_records: 0 } };
}
function detail(project: ProjectSummary): LoadProjectResponse {
  return { project, columns: [], column_max_chars: {}, column_kinds: {},
    iocs: [] };
}
function fixture(create: (args: CreateProjectArgs) => Promise<void> = async () => {}, canAutoNavigate?: () => boolean) {
  const projects: ProjectSummary[] = [];
  const calls: CreateProjectArgs[] = [], loaded: string[] = [];
  let lists = 0;
  const backend = {
    createProject: async (args: CreateProjectArgs) => {
      assert.ok(args.path);
      calls.push(args); await create(args);
      const project = summary(args.path); projects.push(project); return project;
    },
    listProjects: async (): Promise<ProjectListing> => { lists += 1; return { projects: [...projects], warnings: [] }; },
    loadProject: async (id: string) => { loaded.push(id); return detail(projects.find((p) => p.meta.id === id) ?? summary(id)); },
  } as Backend;
  return { controller: createProjectController(backend, { canNavigate: canAutoNavigate }), backend, projects, calls, loaded, lists: () => lists };
}

afterEach(async () => {
  reopenSaveAdmission();
  await flushAllSaves().catch(() => {});
});

test("import progress and failures identify files using the desktop's path separators", async () => {
  const oldWindow = Object.getOwnPropertyDescriptor(globalThis, "window");
  const oldTauri = Object.getOwnPropertyDescriptor(globalThis, "isTauri");
  const host = { __TAURI_INTERNALS__: { plugins: { path: { sep: "/" } } } };
  Object.defineProperty(globalThis, "window", { value: host, configurable: true });
  Object.defineProperty(globalThis, "isTauri", { value: true, configurable: true });
  try {
    for (const [sep, path, fileName] of [
      ["/", "/logs/C:\\Host-A\\activity.csv", "C:\\Host-A\\activity.csv"],
      ["\\", "C:\\logs/group\\activity.csv", "activity.csv"],
      ["\\", "\\\\server\\share\\activity.csv", "activity.csv"],
    ]) {
      host.__TAURI_INTERNALS__.plugins.path.sep = sep;
      const pending = Promise.withResolvers<void>();
      const f = fixture(async () => { await pending.promise; throw "Malformed data"; });
      f.controller.setPendingFiles([path]);
      const importing = f.controller.createProjects();
      const progress = get(f.controller.importProgress);
      pending.resolve();
      const result = await importing;
      assert.equal(progress?.fileName, fileName);
      assert.deepEqual(result.failures, [{ path, fileName, message: "Malformed data" }]);
      f.controller.dispose();
    }
  } finally {
    if (oldWindow) Object.defineProperty(globalThis, "window", oldWindow);
    else Reflect.deleteProperty(globalThis, "window");
    if (oldTauri) Object.defineProperty(globalThis, "isTauri", oldTauri);
    else Reflect.deleteProperty(globalThis, "isTauri");
  }
});

test("a rejected source keeps its diagnostic without blocking close, while a write failure still blocks it", async () => {
  const previous = Object.getOwnPropertyDescriptor(globalThis, "window");
  Object.defineProperty(globalThis, "window", { value: {}, configurable: true, writable: true });
  const controller = createProjectController(createBackend());
  try {
    for (const rejection of [{ sourceError: "Failed to parse JSONL line 2" }, "Import storage write failed."]) {
      const ready = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      mockIPC(async (command, args) => {
        assert.equal(command, "create_project");
        assert.equal((args as { payload: { path: string } }).payload.path, "/input/example.jsonl");
        ready.resolve();
        await release.promise;
        throw rejection;
      });
      controller.setPendingFiles(["/input/example.jsonl"]);
      const importing = acceptSave(() => controller.createProjects());
      await ready.promise;
      let closed = false;
      const closing = flushAllSaves().then(() => null, (error: Error) => error).finally(() => { closed = true; });
      await turn();
      assert.equal(closed, false, "an in-flight import still drains before close");
      release.resolve();
      const result = await importing;
      const detail = typeof rejection === "string" ? rejection : rejection.sourceError;
      assert.deepEqual(result.failures, [{ path: "/input/example.jsonl", fileName: "example.jsonl", message: detail }]);
      assert.deepEqual(get(controller.state).projects, []);
      assert.deepEqual(get(controller.state).pendingFilePaths, ["/input/example.jsonl"]);
      const failure = await closing;
      if (typeof rejection === "string") assert.match(failure?.message ?? "", /A save or export failed/);
      else assert.equal(failure, null);
    }
  } finally {
    controller.dispose(); clearMocks();
    if (previous) Object.defineProperty(globalThis, "window", previous);
    else Reflect.deleteProperty(globalThis, "window");
  }
});

test("batch imports run in selection order, isolate a middle failure, and retain only failed files for retry", async () => {
  const first = Promise.withResolvers<void>(), last = Promise.withResolvers<void>();
  let rejectMiddle = true;
  const f = fixture(async ({ path }) => {
    if (path === "a.csv") await first.promise;
    if (path === "bad.json" && rejectMiddle) throw "Duplicate JSON key: user";
    if (path === "c.ndjson") await last.promise;
  });
  f.controller.setPendingFiles(["a.csv", "bad.json", "c.ndjson"]);
  f.controller.pendingDescription.set("Incident");
  const importing = f.controller.createProjects();
  assert.deepEqual(f.calls.map((a) => a.path), ["a.csv"]);
  await assert.rejects(f.controller.createProjects(), /already being imported/);
  first.resolve(); await turn();
  assert.deepEqual(f.calls.map((a) => a.path), ["a.csv", "bad.json", "c.ndjson"]);
  assert.deepEqual(get(f.controller.state).openProjectIds, ["a.csv"]);
  assert.deepEqual(get(f.controller.importProgress), { index: 3, total: 3, fileName: "c.ndjson" });
  assert.equal(get(f.controller.state).importFailures[0].message, "Duplicate JSON key: user");
  assert.deepEqual(f.loaded, [], "intermediate imports retain summaries, not full project details");
  last.resolve();
  const result = await importing;
  assert.deepEqual(result.imported.map((p) => p.meta.id), ["a.csv", "c.ndjson"]);
  assert.deepEqual(result.failures.map((p) => p.path), ["bad.json"]);
  assert.deepEqual(get(f.controller.state).openProjectIds, ["a.csv", "c.ndjson"]);
  assert.equal(get(f.controller.state).selectedProjectId, "c.ndjson");
  assert.deepEqual(f.loaded, ["c.ndjson"]);
  assert.equal(f.lists(), 1, "refresh the recent list once per batch");
  assert.deepEqual(get(f.controller.state).pendingFilePaths, ["bad.json"]);
  assert.equal(get(f.controller.state).creating, false);
  rejectMiddle = false;
  await f.controller.createProjects();
  assert.deepEqual(f.calls.map((a) => a.path), ["a.csv", "bad.json", "c.ndjson", "bad.json"]);
  assert.equal(f.calls.at(-1)?.description, "Incident");
  assert.deepEqual(get(f.controller.state).pendingFilePaths, []);
  assert.deepEqual(get(f.controller.state).importFailures, []);
  f.controller.dispose();
});

test("column selections survive retries and block imports until a changed schema is checked", async () => {
  const f = fixture(async ({ path }) => { if (path === "a.csv") throw new Error("retry"); });
  const controller = f.controller;
  controller.setPendingFiles(["a.csv", "b.jsonl", "c.csv"]);
  controller.setPendingColumns(["a.csv"], { columnSchema: "id-raw", sources: ["id", "raw"], excluded: [[1, "raw"]] });
  controller.setPendingColumns(["b.jsonl"], { columnSchema: "data", sources: ["/data"], excluded: [[0, "/data"]] });
  assert.equal(get(controller.canCreateProject), false);
  await assert.rejects(controller.createProjects(), /at least one column/);
  assert.equal(f.calls.length, 0);
  controller.setPendingColumns(["b.jsonl"], { columnSchema: "data-name", sources: ["/data", "/name"], excluded: [[0, "/data"]] });
  assert.equal(get(controller.canCreateProject), true);
  await controller.createProjects();
  assert.deepEqual(f.calls.map(call => call.importOptions?.excludedColumns), [[[1, "raw"]], [[0, "/data"]], undefined]);
  assert.deepEqual(f.calls.map(call => call.importOptions?.expectedColumns), [["id", "raw"], ["/data", "/name"], undefined]);
  assert.deepEqual([...get(controller.state).pendingColumns.keys()], ["a.csv"]);
  controller.setPendingDelimiter("a.csv", ";");
  assert.equal(get(controller.canCreateProject), false);
  assert.deepEqual(get(controller.state).pendingColumns.get("a.csv")?.excluded, [[1, "raw"]]);
  controller.setPendingFiles(["a.csv"]);
  assert.equal(get(controller.state).pendingColumns.size, 0);
  controller.dispose();
});

test("matching belongs to the import draft across preview closure and blocks early imports", async () => {
  const { controller, backend, calls } = fixture();
  const held = Promise.withResolvers<void>();
  backend.previewImport = async ({ path }) => {
    if (path === "b.csv") await held.promise;
    return {
      columnSchema: "pair", columnSources: ["ip", "address"], columns: [], rows: [],
      previewToken: path, truncated: false, warnings: [], encoding: "utf-8", bom: false, suggestedDelimiter: null,
    };
  };
  const excluded: [number, string][] = [[1, "address"]];
  const files = ["a.csv", "b.csv", "c.csv"];
  controller.setPendingFiles(files);
  controller.setPendingColumns(["c.csv"], { columnSchema: "pair", sources: ["ip", "address"], excluded });
  controller.preview.configure({ path: "c.csv", importOptions: { ...get(controller.state).pendingImportOptions, excludedColumns: excluded } });
  await turn();
  const applying = controller.applyMatchingColumns();
  controller.preview.configure(null);
  controller.pendingDescription.set("Batch");
  assert.equal(get(controller.canCreateProject), false);
  await assert.rejects(controller.createProjects(), /column check/);
  held.resolve();
  await applying;
  assert.equal(get(controller.preview.match)?.path, "c.csv");
  assert.equal(get(controller.canCreateProject), true);
  await controller.createProjects();
  assert.deepEqual(calls.map(call => [call.previewToken, call.importOptions?.excludedColumns, call.description]),
    files.map(path => [path, excluded, "Batch"]));
  controller.dispose();
});

test("a changed header blocks import even when excluded names still match, and restoring it keeps choices", async () => {
  const { controller, backend, calls } = fixture();
  backend.previewImport = async ({ importOptions }) => ({
    columnSchema: importOptions?.hasHeaders ? "header" : "no-header", columnSources: ["column 1", "column 2"], csvHeaderWidth: importOptions?.hasHeaders ? 2 : 0,
    columns: [], rows: [], previewToken: "token", truncated: false, warnings: [], encoding: "utf-8", bom: false, suggestedDelimiter: null,
  });
  controller.setPendingFiles(["a.csv"]);
  controller.setPendingColumns(["a.csv"], { columnSchema: "header", sources: ["column 1", "column 2"], csvHeaderWidth: 2, excluded: [[1, "column 2"]] });
  const options = get(controller.state).pendingImportOptions;
  controller.setPendingImportOptions({ ...options, hasHeaders: false });
  await turn();
  assert.equal(get(controller.canCreateProject), false);
  controller.setPendingImportOptions(options);
  await turn();
  await controller.createProjects();
  assert.deepEqual(calls[0].importOptions?.excludedColumns, [[1, "column 2"]]);
  assert.equal(calls[0].importOptions?.expectedHeaderWidth, 2);
  controller.dispose();
});

test("one import snapshot keeps per-file delimiters and limits CSV options to CSV files", async () => {
  const held = Promise.withResolvers<void>();
  const f = fixture(async ({ path }) => { if (path?.endsWith("json")) await held.promise; });
  f.controller.setPendingFiles(["input.json", "C:\\export.CSV", "input.jsonl", "other.csv", "input.ndjson", "C:\\export.CSV"]);
  let notifications = 0;
  const stop = f.controller.state.subscribe(() => notifications++);
  f.controller.pendingDescription.set("Shared description");
  stop();
  assert.equal(notifications, 1, "only the initial subscription publishes project state");
  f.controller.setPendingDelimiter("C:\\export.CSV", "\t");
  f.controller.setPendingDelimiter("other.csv", ";");
  f.controller.setPendingDelimiter("input.json", "|");
  f.controller.setPendingRestoreAnnotations(true);
  const importing = f.controller.createProjects();
  f.controller.setPendingDelimiter("C:\\export.CSV", "|");
  f.controller.pendingDescription.set("Changed while busy");
  held.resolve(); await importing;
  assert.deepEqual(f.calls.map((a) => [a.path, a.delimiter, a.restoreAnnotations, a.description]), [
    ["input.json", "", false, "Shared description"],
    ["C:\\export.CSV", "\t", true, "Shared description"],
    ["input.jsonl", "", false, "Shared description"],
    ["other.csv", ";", true, "Shared description"],
    ["input.ndjson", "", false, "Shared description"],
  ]);
  assert.equal(get(f.controller.pendingDescription), "");
  assert.equal(get(f.controller.state).pendingRestoreAnnotations, false);
  f.controller.dispose();
});

test("reselecting a file preserves its delimiter and a failed CSV retries with that setting", async () => {
  let fail = true;
  const f = fixture(async ({ path }) => {
    if (path === "retry.csv" && fail) throw new Error("Unfinished source");
  });
  f.controller.setPendingFiles(["old.csv", "retry.csv"]);
  f.controller.setPendingDelimiter("old.csv", ";");
  f.controller.setPendingDelimiter("retry.csv", "\t");
  f.controller.setPendingFiles(["retry.csv", "new.csv"]);
  assert.deepEqual([...get(f.controller.state).pendingDelimiters], [["retry.csv", "\t"]]);
  const result = await f.controller.createProjects();
  assert.deepEqual(result.failures.map(failure => failure.path), ["retry.csv"]);
  assert.deepEqual(get(f.controller.state).pendingFilePaths, ["retry.csv"]);
  fail = false;
  await f.controller.createProjects();
  assert.deepEqual(f.calls.map(({ path, delimiter }) => [path, delimiter]), [
    ["retry.csv", "\t"], ["new.csv", ""], ["retry.csv", "\t"],
  ]);
  f.controller.dispose();
});

for (const committed of [false, true]) {
  test(`cancel stops a batch and ${committed ? "keeps a file that already committed" : "retains the interrupted file for retry"}`, async () => {
    const hold = Promise.withResolvers<void>();
    let cancelling = false;
    const f = fixture(async ({ path }) => {
      if (path === "active.csv") {
        await hold.promise;
        if (cancelling && !committed) throw "Cancelled.";
      }
    });
    const cancellations: string[] = [];
    f.backend.cancelOperation = async requestId => {
      cancellations.push(requestId);
      cancelling = true;
      hold.resolve();
      return 1;
    };
    f.controller.setPendingFiles(["finished.csv", "active.csv", "remaining.csv"]);
    f.controller.setPendingDelimiter("active.csv", ";");
    f.controller.setPendingDelimiter("remaining.csv", "\t");
    const importing = f.controller.createProjects();
    await turn();
    assert.deepEqual(f.calls.map(({ path }) => path), ["finished.csv", "active.csv"]);
    assert.ok(f.calls[1].requestId && f.calls[1].requestId !== f.calls[0].requestId);
    f.controller.cancelImport();
    f.controller.cancelImport();
    assert.deepEqual(cancellations, [f.calls[1].requestId]);
    assert.equal(get(f.controller.state).cancellingImport, true);
    const result = await importing;
    assert.equal(result.cancelled, true);
    assert.deepEqual(result.failures, []);
    assert.deepEqual(f.calls.map(({ path }) => path), ["finished.csv", "active.csv"], "no remaining file starts");
    assert.deepEqual(get(f.controller.state).openProjectIds, committed ? ["finished.csv", "active.csv"] : ["finished.csv"]);
    assert.deepEqual(get(f.controller.state).pendingFilePaths, committed ? ["remaining.csv"] : ["active.csv", "remaining.csv"]);
    assert.equal(get(f.controller.state).pendingDelimiters.get("remaining.csv"), "\t");
    assert.equal(get(f.controller.state).cancellingImport, false);
    f.controller.dispose();
  });
}

test("a rejected cancel can be retried on the same import operation", async () => {
  const held = Promise.withResolvers<void>();
  const f = fixture(async () => { await held.promise; throw "Cancelled."; });
  const attempts: string[] = [];
  f.backend.cancelOperation = async (requestId) => {
    attempts.push(requestId);
    if (attempts.length === 1) throw new Error("Transport unavailable");
    held.resolve();
    return 1;
  };
  f.controller.setPendingFiles(["large.csv", "remaining.csv"]);
  const importing = f.controller.createProjects();
  await assert.rejects(f.controller.cancelImport(), /Transport unavailable/);
  assert.equal(get(f.controller.state).creating, true);
  assert.equal(get(f.controller.state).cancellingImport, false);
  await f.controller.cancelImport();
  assert.deepEqual(attempts, [f.calls[0].requestId, f.calls[0].requestId]);
  assert.equal((await importing).cancelled, true);
  assert.deepEqual(get(f.controller.state).pendingFilePaths, ["large.csv", "remaining.csv"]);
  f.controller.dispose();
});

test("an old cancel rejection cannot change the cancelling state of a newer import", async () => {
  const first = Promise.withResolvers<void>(), second = Promise.withResolvers<void>();
  const f = fixture(async ({ path }) => {
    if (path === "first.csv") await first.promise;
    else {
      await second.promise;
      throw "Cancelled.";
    }
  });
  let rejectOld!: (failure: unknown) => void;
  f.backend.cancelOperation = (requestId) => requestId === f.calls[0].requestId
    ? new Promise((_resolve, reject) => { rejectOld = reject; })
    : Promise.resolve(1);
  f.controller.setPendingFiles(["first.csv"]);
  const firstImport = f.controller.createProjects();
  const stale = f.controller.cancelImport();
  first.resolve();
  await firstImport;

  f.controller.setPendingFiles(["second.csv"]);
  const secondImport = f.controller.createProjects();
  await f.controller.cancelImport();
  assert.equal(get(f.controller.state).cancellingImport, true);
  rejectOld(new Error("Old cancel reply failed"));
  await stale;
  assert.equal(get(f.controller.state).cancellingImport, true);
  second.resolve();
  assert.equal((await secondImport).cancelled, true);
  f.controller.dispose();
});

test("a user tab selection during a batch wins over every later imported file", async () => {
  const held = Promise.withResolvers<void>();
  const f = fixture(async ({ path }) => { if (path === "a.csv") await held.promise; });
  f.projects.push(summary("existing"));
  await f.controller.loadProjects();
  f.controller.setPendingFiles(["a.csv", "b.jsonl"]);
  const importing = f.controller.createProjects();
  await f.controller.selectProject("existing");
  held.resolve(); await importing;
  assert.equal(get(f.controller.state).selectedProjectId, "existing");
  assert.deepEqual(get(f.controller.state).openProjectIds, ["existing", "a.csv", "b.jsonl"]);
  assert.deepEqual(f.loaded, ["existing"]);
  f.controller.dispose();
});

test("reselecting a ready or loading case during import keeps the original detail read", async () => {
  for (const ready of [true, false]) {
    const holdImport = Promise.withResolvers<void>(), holdLoad = Promise.withResolvers<void>();
    const f = fixture(() => holdImport.promise);
    f.projects.push(summary("existing"));
    const load = f.backend.loadProject;
    f.backend.loadProject = async (...args) => { await holdLoad.promise; return load(...args); };
    await f.controller.loadProjects();
    const selecting = f.controller.selectProject("existing");
    if (ready) { holdLoad.resolve(); await selecting; }
    f.controller.setPendingFiles(["new.csv"]);
    const importing = f.controller.createProjects();
    const reselecting = f.controller.selectProject("existing");
    holdImport.resolve();
    await importing;
    holdLoad.resolve();
    assert.equal(await selecting, true);
    assert.equal(await reselecting, true);
    assert.equal(get(f.controller.state).projectDetail?.project.meta.id, "existing");
    assert.deepEqual(get(f.controller.state).openProjectIds, ["existing", "new.csv"]);
    assert.deepEqual(f.loaded, ["existing"]);
    f.controller.dispose();
  }
});

test("a failed final import does not reopen a completed tab the user already closed", async () => {
  const last = Promise.withResolvers<void>();
  const f = fixture(async ({ path }) => {
    if (path === "bad.json") {
      await last.promise;
      throw new Error("Invalid JSON");
    }
  });
  f.projects.push(summary("existing"));
  await f.controller.loadProjects();
  await f.controller.selectProject("existing");
  f.controller.setPendingFiles(["good.csv", "bad.json"]);
  const importing = f.controller.createProjects();
  await turn();
  await f.controller.closeProjects(["good.csv"]);
  last.resolve();
  const result = await importing;
  assert.deepEqual(result.imported.map(item => item.meta.id), ["good.csv"]);
  assert.deepEqual(get(f.controller.state).pendingFilePaths, ["bad.json"]);
  assert.deepEqual(get(f.controller.state).openProjectIds, ["existing"]);
  assert.equal(get(f.controller.state).selectedProjectId, "existing");
  assert.deepEqual(f.loaded, ["existing"]);
  assert.equal(f.lists(), 2, "the successfully saved case remains in Recent");
  f.controller.dispose();
});

for (const saving of [false, true]) test(`a ${saving ? "saving" : "draft"} note keeps its case when an import finishes`, async () => {
  const held = Promise.withResolvers<void>();
  let unsavedNote = "";
  let pendingSave = false;
  const f = fixture(async () => held.promise, () => !pendingSave && !unsavedNote);
  f.projects.push(summary("existing"));
  await f.controller.loadProjects();
  await f.controller.selectProject("existing");
  const activeDetail = get(f.controller.state).projectDetail;
  f.controller.setPendingFiles(["new.csv"]);
  const importing = f.controller.createProjects();
  pendingSave = saving;
  unsavedNote = saving ? "" : "Evidence entered while the source was importing";
  held.resolve();
  const result = await importing;
  assert.equal(result.imported.length, 1);
  assert.deepEqual(result.failures, []);
  assert.equal(get(f.controller.state).selectedProjectId, "existing");
  assert.equal(get(f.controller.state).projectDetail, activeDetail);
  assert.deepEqual(get(f.controller.state).openProjectIds, ["existing", "new.csv"]);
  assert.deepEqual(f.loaded, ["existing"], "do not replace the ProjectView that owns the note draft");
  unsavedNote = "";
  pendingSave = false;
  await f.controller.selectProject("new.csv");
  assert.equal(get(f.controller.state).selectedProjectId, "new.csv");
  f.controller.dispose();
});

test("a project-list response started before import cannot erase the newly opened tabs", async () => {
  const stale = Promise.withResolvers<ProjectListing>();
  const f = fixture();
  const originalList = f.backend.listProjects;
  let first = true;
  f.backend.listProjects = () => { if (first) { first = false; return stale.promise; } return originalList(); };
  const old = f.controller.loadProjects();
  f.controller.setPendingFiles(["a.csv", "b.json"]);
  await f.controller.createProjects();
  stale.resolve({ projects: [], warnings: [] }); await old;
  assert.deepEqual(get(f.controller.state).openProjectIds, ["a.csv", "b.json"]);
  assert.equal(get(f.controller.state).selectedProjectId, "b.json");
  assert.equal(get(f.controller.state).isLoadingProjects, false);
  f.controller.dispose();
});

test("a project-open failure never makes a successful source import eligible for duplicate retry", async () => {
  const f = fixture();
  f.backend.loadProject = async () => { throw new Error("Unable to load project metadata"); };
  f.controller.setPendingFiles(["a.csv", "b.json"]);
  const result = await f.controller.createProjects();
  assert.equal(result.imported.length, 2);
  assert.deepEqual(result.failures, []);
  assert.equal(result.openError, "Unable to load project metadata");
  assert.deepEqual(get(f.controller.state).pendingFilePaths, []);
  assert.deepEqual(get(f.controller.state).openProjectIds, ["a.csv", "b.json"]);
  f.controller.dispose();
});

test("disposal prevents a completed native import from reviving state or starting the next file", async () => {
  const held = Promise.withResolvers<void>();
  const f = fixture(async () => held.promise);
  f.controller.setPendingFiles(["a.csv", "b.json"]);
  const importing = f.controller.createProjects();
  f.controller.dispose(); held.resolve();
  await importing;
  assert.deepEqual(f.calls.map((a) => a.path), ["a.csv"]);
  assert.deepEqual(get(f.controller.state).openProjectIds, []);
  assert.equal(get(f.controller.state).creating, false);
});

test("normal close drains the whole accepted batch through the actual native backend IPC wrapper", async () => {
  const first = Promise.withResolvers<void>(), second = Promise.withResolvers<void>();
  const previous = Object.getOwnPropertyDescriptor(globalThis, "window");
  Object.defineProperty(globalThis, "window", { value: {}, configurable: true, writable: true });
  const calls: string[] = [], projects: ProjectSummary[] = [];
  mockIPC(async (command, args) => {
    if (command === "create_project") {
      const path = (args as { payload: { path: string } }).payload.path;
      calls.push(path); await (path === "a.csv" ? first.promise : second.promise);
      const imported = summary(path); projects.push(imported); return imported;
    }
    if (command === "load_project") return detail(projects.at(-1)!);
    if (command === "list_projects") return { projects: [...projects], warnings: [] };
    throw new Error(`Unexpected IPC command: ${command}`);
  });
  try {
    const controller = createProjectController(createBackend());
    controller.setPendingFiles(["a.csv", "b.jsonl"]);
    const importing = acceptSave(() => controller.createProjects());
    let closed = false;
    const closing = flushAllSaves().then(() => { closed = true; });
    await turn(); assert.deepEqual(calls, ["a.csv"]); assert.equal(closed, false);
    first.resolve(); await turn();
    assert.deepEqual(calls, ["a.csv", "b.jsonl"]);
    assert.equal(closed, false, "the second import accepted after close began still belongs to this batch");
    second.resolve(); await Promise.all([importing, closing]);
    assert.equal(closed, true);
    assert.deepEqual(get(controller.state).openProjectIds, ["a.csv", "b.jsonl"]);
    controller.dispose();
  } finally {
    clearMocks();
    if (previous) Object.defineProperty(globalThis, "window", previous);
    else Reflect.deleteProperty(globalThis, "window");
  }
});

test("identical source bytes can open as independent projects without prompting on tab switches", async () => {
  const { backend, projects } = fixture();
  const prompts: string[][] = [];
  const controller = createProjectController(backend, { confirmDuplicate: async (...names) => {
    prompts.push(names);
    return prompts.length > 1;
  } });
  const create = backend.createProject;
  backend.createProject = async args => {
    const project = await create(args);
    project.meta.source_sha256 = "a".repeat(64);
    return project;
  };
  controller.setPendingFiles(["access.csv", "copy.csv"]);
  const result = await controller.createProjects();
  assert.equal(result.imported.length, 2);
  assert.equal(projects.length, 2);
  assert.deepEqual(get(controller.state).openProjectIds, ["access.csv"]);
  assert.equal(get(controller.state).selectedProjectId, "access.csv");
  assert.equal(await controller.selectProject("copy.csv"), true);
  assert.equal(await controller.selectProject("access.csv"), true);
  assert.deepEqual(get(controller.state).openProjectIds, ["access.csv", "copy.csv"]);
  assert.deepEqual(prompts, [["copy.csv", "access.csv"], ["copy.csv", "access.csv"]]);
});

test("import progress is per file while tab and Recent updates are batched", async () => {
  const { controller } = fixture();
  const paths = Array.from({ length: 257 }, (_, i) => i + ".csv");
  let progress = 0, copies = 0;
  controller.setPendingFiles(paths);
  const stop = controller.importProgress.subscribe(value => { if (value) progress++; });
  let previous = get(controller.state).projects;
  const unsubscribe = controller.state.subscribe(({ projects }) => {
    if (previous !== projects) copies += projects.length;
    previous = projects;
  });
  await controller.createProjects();
  assert.equal(progress, paths.length);
  assert.ok(copies <= 5 * paths.length);
  assert.deepEqual(get(controller.state).openProjectIds, paths);
  unsubscribe();
  stop();
  controller.dispose();
});

test("refresh during import publishes committed tabs once and respects later closes and deletions", async () => {
  const { backend, projects } = fixture();
  const fourth = Promise.withResolvers<void>();
  backend.deleteProject = async id => { projects.splice(projects.findIndex(p => p.meta.id === id), 1); };
  const create = backend.createProject;
  const prompts: string[] = [];
  const controller = createProjectController(backend, { confirmDuplicate: async (_, name) => { prompts.push(name); return false; } });
  backend.createProject = async args => {
    const project = await create(args);
    if (args.path === "third" || args.path === "fourth") project.meta.source_sha256 = "a".repeat(64);
    if (args.path === "fourth") await fourth.promise;
    return project;
  };
  controller.setPendingFiles(["first", "second", "third", "fourth"]);
  const importing = controller.createProjects();
  await turn();
  projects[0] = { meta: { ...projects[0].meta, description: "Edited on disk" } };
  await controller.loadProjects(true);
  assert.deepEqual(get(controller.state).openProjectIds, ["first", "second", "third"]);
  const recent = get(controller.state).projects;
  assert.deepEqual(recent.map(p => p.meta.id), ["first", "second", "third"]);
  assert.equal(recent[0].meta.description, "Edited on disk");
  await controller.closeProjects(["third"]);
  await controller.deleteProject("third");
  fourth.resolve();
  await importing;
  assert.deepEqual(prompts, []);
  assert.deepEqual(get(controller.state).openProjectIds, ["first", "second", "fourth"]);
  controller.dispose();
});

test("an import batch only checks duplicates against tabs that are still open", async () => {
  const { backend } = fixture();
  const prompts: string[] = [];
  const controller = createProjectController(backend, { confirmDuplicate: async (_, existing) => {
    prompts.push(existing);
    return false;
  } });
  const create = backend.createProject;
  backend.createProject = async args => {
    if (args.path === "second.csv") await controller.closeProjects(["first.csv"]);
    const project = await create(args);
    project.meta.source_sha256 = (args.path === "first.csv" || args.path === "second.csv" ? "a" : "b").repeat(64);
    return project;
  };
  controller.setPendingFiles(["first.csv", "second.csv", "third.csv", "fourth.csv"]);
  await controller.createProjects();
  assert.deepEqual(prompts, ["third.csv"]);
  assert.deepEqual(get(controller.state).openProjectIds, ["second.csv", "third.csv"]);
  controller.dispose();
});

test("preview tokens belong to the current selection and survive failed imports for retry", async () => {
  let fail = true;
  const f = fixture(async ({ path }) => { if (fail && path === "a.csv") throw new Error("retry"); });
  let token = "preview-v1";
  f.backend.previewImport = async () => ({
    columnSchema: "schema", columnSources: ["value"], columns: ["value"], rows: [], warnings: [],
    encoding: "utf-8", bom: false, previewToken: token, truncated: false, suggestedDelimiter: null,
  });
  const { controller } = f;
  controller.setPendingFiles(["a.csv", "b.csv"]);
  for (const path of ["a.csv", "b.csv"]) {
    controller.preview.configure({ path });
    await turn();
  }
  controller.preview.configure(null);
  await controller.createProjects();
  assert.equal(f.calls[0].previewToken, "preview-v1");
  assert.equal(controller.preview.sourceToken("b.csv"), undefined);
  fail = false;
  await controller.createProjects();
  assert.equal(f.calls[2].previewToken, "preview-v1");
  assert.equal(controller.preview.sourceToken("a.csv"), undefined);

  token = "preview-v2";
  controller.setPendingFiles(["a.csv"]);
  controller.preview.configure({ path: "a.csv" });
  await turn();
  assert.equal(controller.preview.sourceToken("a.csv"), "preview-v2");
  controller.setPendingFiles(["a.csv"]);
  await controller.createProjects();
  assert.equal(f.calls[3].previewToken, undefined);
  controller.dispose();
});

test("recovery refreshes selected source widths without losing exclusions or overriding a newer choice", async () => {
  const { controller, backend } = fixture();
  const held = Promise.withResolvers<void>();
  const files = ["a.csv", "b.csv"];
  backend.previewImport = async args => {
    assert.equal(args.columnsOnly, true);
    assert.equal(args.importOptions?.recover, true);
    await held.promise;
    return { columnSchema: "wide", columnSources: ["role", "host", "column 3"], columns: [], rows: [],
      previewToken: "token", truncated: false, warnings: [], encoding: "utf-8", bom: false, suggestedDelimiter: null };
  };
  controller.setPendingFiles(files);
  controller.setPendingColumns(files, { columnSchema: "pair", sources: ["role", "host"], excluded: [[0, "role"], [1, "host"]] });
  controller.setPendingImportOptions({ encoding: "auto", recover: true, hasHeaders: true });
  assert.equal(get(controller.canCreateProject), false);
  controller.setPendingColumns(["b.csv"], { columnSchema: "wide", sources: ["role", "host", "column 3"], excluded: [[0, "role"]] });
  held.resolve();
  await turn();
  assert.equal(get(controller.canCreateProject), true);
  const updated = [...get(controller.state).pendingColumns.values()];
  assert.equal(updated[0].sources, updated[1].sources);
  assert.deepEqual(updated, [
    { columnSchema: "wide", sources: ["role", "host", "column 3"], excluded: [[0, "role"], [1, "host"]] }, { columnSchema: "wide", sources: ["role", "host", "column 3"], excluded: [[0, "role"]] },
  ]);
  controller.dispose();
});

test("batch rechecks share identical schemas, including resized ones, without merging different fields", async () => {
  const { controller, backend } = fixture();
  const sources = ["/role", "/host", "/ip"];
  const wider = [...sources, "/user"];
  const shorter = sources.slice(0, 2);
  const schemas = [sources, wider, shorter, [...sources, "/id"], wider, shorter, [...sources, "/host", "/user"], [...sources, "/ip", "/user"]];
  const files = schemas.map((_, index) => index + ".jsonl");
  backend.previewImport = async ({ path }) => ({
    columnSchema: JSON.stringify(schemas[files.indexOf(path)]),
    columnSources: [...schemas[files.indexOf(path)]], columns: [], rows: [],
    previewToken: "token", truncated: false, warnings: [], encoding: "utf-8", bom: false, suggestedDelimiter: null,
  });
  controller.setPendingFiles(files);
  controller.setPendingColumns(files, { columnSchema: JSON.stringify(sources), sources, excluded: [[0, "/role"]] });
  controller.setPendingImportOptions({ encoding: "auto", recover: true, hasHeaders: true });
  await turn();
  const selections = get(controller.state).pendingColumns;
  const actual = files.map(path => selections.get(path)?.sources);
  assert.equal(get(controller.canCreateProject), true);
  assert.equal(actual[0], sources);
  assert.deepEqual(actual, schemas);
  assert.equal(actual[1], actual[4]);
  assert.equal(actual[2], actual[5]);
  schemas.fill(sources);
  controller.setPendingImportOptions({ encoding: "auto", recover: false, hasHeaders: true });
  await turn();
  const merged = get(controller.state).pendingColumns;
  assert.equal(get(controller.canCreateProject), true);
  for (const path of files) assert.equal(merged.get(path)?.sources, sources);
  controller.dispose();
});
