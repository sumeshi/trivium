import assert from "node:assert/strict";
import { test } from "node:test";
import { clearMocks, mockIPC } from "@tauri-apps/api/mocks";
import { get } from "svelte/store";
import { annotationWriteVersion } from "./annotations/annotationVersions.ts";
import { hasPendingFilterWrites } from "./annotations/annotationWrites.ts";
import { createBackend } from "./backend.ts";
import type { Backend } from "./backend";
import type { FlagSymbol, IocEntry, LoadProjectResponse, ViewState } from "./types";
import type { FormatDefinition } from "./patterns/formats.ts";
import { createIocEditor } from "./annotations/iocEditor.ts";
import { saveCustomFormat } from "./patterns/patternCatalog.ts";
import { saveWorkspaceView } from "./workspace/session.ts";
import { flushAllSaves, reopenSaveAdmission, sealSaveAdmission } from "./workspace/saveDrain.ts";
import { exportDefinitionFile } from "./saveDestination.ts";
import { ERROR_MESSAGES } from "./errors.ts";

const turn = () => new Promise<void>(resolve => setImmediate(resolve));
async function withBackend(handler: Parameters<typeof mockIPC>[0], run: (backend: Backend) => Promise<void>) {
  reopenSaveAdmission();
  await flushAllSaves().catch(() => {});
  const previous = Object.getOwnPropertyDescriptor(globalThis, "window");
  Object.defineProperty(globalThis, "window", { value: {}, configurable: true });
  mockIPC(handler);
  try { await run(createBackend()); }
  finally {
    reopenSaveAdmission();
    await flushAllSaves().catch(() => {});
    clearMocks();
    if (previous) Object.defineProperty(globalThis, "window", previous);
    else Reflect.deleteProperty(globalThis, "window");
  }
}

test("only edits that can change membership delay the export counts", async () => {
  const projectId = "pending-export-counts";
  const held = Promise.withResolvers<void>();
  await withBackend(async () => {
    await held.promise;
    return { change: null };
  }, async backend => {
    const note = backend.updateFlag({ projectId, rowIndex: 0, memo: "reviewed" });
    try {
      assert.equal(hasPendingFilterWrites(projectId), false);
      const flagged = backend.updateFlag({ projectId, rowIndex: 0, memo: null, flag: "critical" });
      assert.equal(hasPendingFilterWrites(projectId), true);
      held.resolve();
      await Promise.all([note, flagged]);
      assert.equal(hasPendingFilterWrites(projectId), false);
    } finally {
      held.resolve();
    }
  });
});

const directMutations: Array<{ command: string; start: (backend: Backend) => Promise<unknown> }> = [
  { command: "create_project", start: backend => backend.createProject({ path: "/synthetic/input.csv" }) },
  { command: "delete_project", start: backend => backend.deleteProject("drain-case") },
  { command: "save_iocs", start: backend => backend.saveIocs({ expected: [], projectId: "drain-case", entries: [] }) },
  { command: "import_iocs", start: backend => backend.importIocs({ expected: [], projectId: "drain-case", path: "/synthetic/rules.csv" }) },
  { command: "export_iocs", start: backend => backend.exportIocs({ projectId: "drain-case", destination: "/synthetic/rules.csv" }) },
  { command: "save_preset", start: backend => backend.savePreset({ projectId: "drain-case", hiddenColumns: [], destination: "/synthetic/view.json" }) },
];

test("pattern catalog reads and invalid definitions do not poison close, but actual writes do", async () => {
  const definition: FormatDefinition = { id: "marker", name: "Marker", pattern: "[" };
  const invalid = "Invalid format regex: unclosed character class";
  const modeByFailure = { read: "Cannot read catalog.", validation: invalid, write: "Disk full." };
  for (const [mode, message] of Object.entries(modeByFailure)) {
    const gate = Promise.withResolvers<void>();
    const order: string[] = [];
    await withBackend(async command => {
      order.push(command);
      if (command === "list_formats") {
        if (mode === "read") throw message;
        return { entries: [], warnings: [] };
      }
      assert.equal(command, "save_format");
      await gate.promise;
      throw mode === "validation" ? { rejection: message } : message;
    }, async backend => {
      const saving = assert.rejects(saveCustomFormat(backend, definition, null), new RegExp(message.replace(/[.]/g, "\\.")));
      let settled = false;
      const closing = flushAllSaves().then(() => null, error => error).finally(() => { settled = true; });
      try {
        await turn();
        assert.deepEqual(order, mode === "read" ? ["list_formats"] : ["list_formats", "save_format"]);
        if (mode !== "read") assert.equal(settled, false, "close waits for the accepted pattern mutation");
      } finally {
        gate.resolve();
      }
      await saving;
      const failure = await closing;
      if (mode === "write") assert.match(failure?.message ?? "", /A save or export failed/);
      else assert.equal(failure, null);
    });
  }
});

test("format validation rejections keep close available while actual save failures block it", async () => {
  const validation = "Enter a valid date/time format.";
  for (const [rejection, blocksClose] of [
    [{ rejection: validation }, false],
    [validation, true],
    ["Disk full.", true],
  ] as const) {
    const message = typeof rejection === "string" ? rejection : rejection.rejection;
    await withBackend(async command => {
      assert.equal(command, "save_datetime_format");
      throw rejection;
    }, async backend => {
      await assert.rejects(
        backend.saveDateTimeFormat({ projectId: "format-case", columnId: "c1", pattern: "x", expected: null }),
        new RegExp(message.replace(/[.]/g, "\\.")),
      );
      if (blocksClose) await assert.rejects(flushAllSaves(), /save or export failed/);
      else await flushAllSaves();
    });
  }
});

test("preset and view validation rejections do not block close", async () => {
  const state: ViewState = { search: "", searchColumns: [], condition: null,
    flagFilter: "all", bookmarkedOnly: false, sortKey: null, sortDirection: "asc",
    hiddenColumns: [], columnWidths: {}, logicalRow: 0 };
  await withBackend(async command => {
    if (command === "save_preset") throw { rejection: "Invalid preset search columns." };
    if (command === "save_view_state") throw { rejection: "Unknown view column." };
    throw new Error(`Unexpected IPC ${command}`);
  }, async backend => {
    await assert.rejects(
      backend.savePreset({ projectId: "preset-case", hiddenColumns: [], destination: "/synthetic/view.json" }),
      /Invalid preset search columns/,
    );
    await assert.rejects(
      saveWorkspaceView(backend, "view-case", state),
      /Unknown view column/,
    );
    await flushAllSaves();
  });
});

for (const mutation of directMutations) {
  test(`normal close awaits accepted ${mutation.command} and rejects a new request`, async () => {
    const gate = Promise.withResolvers<void>();
    let calls = 0, closed = false;
    await withBackend(async command => {
      assert.equal(command, mutation.command);
      calls += 1;
      await gate.promise;
      return {};
    }, async backend => {
      const accepted = mutation.start(backend);
      sealSaveAdmission();
      const close = flushAllSaves().then(() => { closed = true; });
      try {
        await turn();
        assert.equal(calls, 1);
        assert.equal(closed, false);
        await assert.rejects(mutation.start(backend), /app is closing/);
        assert.equal(calls, 1, "new requests cannot reach native storage");
      } finally {
        gate.resolve();
        await Promise.all([accepted, close]);
      }
      assert.equal(closed, true);
    });
  });
}

test("expected export rejections leave close available", async () => {
  const rejection = (command: string) => ({
    command,
    message: `${command} rejected`,
  });
  const cases: Array<{ command: string; run: (backend: Backend) => Promise<unknown> }> = [
    { command: "export_import_report", run: async backend =>
      backend.exportImportReport({ projectId: "report-close", destination: "/synthetic/report.jsonl" }) },
    { command: "export_iocs", run: async backend =>
      backend.exportIocs({ projectId: "ioc-close", destination: "/synthetic/rules.csv" }) },
    { command: "export_project", run: async backend =>
      backend.exportProject({ projectId: "project-close", destination: "/synthetic/rows.csv" }) },
    { command: "export_definition_file", run: async () =>
      exportDefinitionFile("theme", "/synthetic/theme.json", "{}") },
  ];
  for (const entry of cases) {
    const failure = rejection(entry.command);
    await withBackend(async command => {
      assert.equal(command, entry.command);
      throw { rejection: failure.message };
    }, async backend => {
      await assert.rejects(entry.run(backend), new RegExp(failure.message));
      await flushAllSaves();
    });
  }
});

test("an actual export definition write failure still blocks close", async () => {
  await withBackend(async command => {
    assert.equal(command, "export_definition_file");
    throw new Error("Disk full.");
  }, async () => {
    await assert.rejects(exportDefinitionFile("pattern", "/synthetic/pattern.json", "{}"), /Disk full/);
    await assert.rejects(flushAllSaves(), /save or export failed/);
  });
});

test("a caught direct storage failure still prevents a normal close", async () => {
  await withBackend(async command => {
    assert.equal(command, "save_iocs");
    throw new Error("synthetic database failure");
  }, async backend => {
    await assert.rejects(backend.saveIocs({ expected: [], projectId: "failed-case", entries: [] }), /database failure/);
    await assert.rejects(flushAllSaves(), /save or export failed/);
    await flushAllSaves();
  });
});

test("IOC import validation leaves close available but an actual write failure blocks it", async () => {
  const projectId = "ioc-import-close-case";
  const existing: IocEntry = { flag: "safe", tag: "existing", query: "original rule" };
  const project = { project: { meta: { id: projectId } }, columns: ["c1"] } as LoadProjectResponse;
  for (const rejection of [{ sourceError: "IOC CSV line 3: invalid flag" }, "Database write failed."]) {
    const gate = Promise.withResolvers<void>();
    let closeSettled = false;
    await withBackend(async (command, args) => {
      assert.equal(command, "import_iocs");
      assert.deepEqual(args, { payload: { projectId, path: "/approved/rules.csv", expected: [existing] } });
      await gate.promise;
      throw rejection;
    }, async backend => {
      const editor = createIocEditor({ backend: () => backend, project: () => project, saved() {
        assert.fail("A rejected import must not replace the saved rule set.");
      } });
      editor.initialize(projectId, [existing]);
      const importing = editor.importFile("/approved/rules.csv");
      const closing = flushAllSaves().then(() => null, error => error).finally(() => { closeSettled = true; });
      await turn();
      assert.equal(closeSettled, false, "closing waits for the accepted import to resolve");
      gate.resolve();
      assert.equal(await importing, false);
      assert.equal(get(editor.state).entries[0].tag, "existing");
      assert.equal(editor.hasUnsavedChanges(), false);
      const failure = await closing;
      assert.equal(get(editor.state).error, typeof rejection === "string" ? rejection : rejection.sourceError);
      if (typeof rejection === "string") assert.match(failure?.message ?? "", /A save or export failed/);
      else assert.equal(failure, null);
      editor.dispose();
    });
  }
});

test("an invalid IOC query can be corrected without poisoning export or close", async () => {
  const projectId = "ioc-save-validation-case";
  const project = { project: { meta: { id: projectId } }, columns: ["c1"] } as LoadProjectResponse;
  const message = 'IOC rule 1: unknown query column "hostname" in this project.';
  const order: string[] = [];
  await withBackend((command, args) => {
    order.push(command);
    if (command === "save_iocs" || command === "export_iocs") {
      const { payload } = args as { payload: { entries: IocEntry[] } };
      if (payload.entries[0].query === "hostname:alpha") throw { sourceError: message };
      return;
    }
    if (command === "bulk_preview") return { count: 1, annotation_snapshot: { revision: 0 }, previewToken: "checked" };
    if (command === "bulk_update") return { updated: 1, revision: 1 };
    assert.equal(command, "export_project");
    return { rows: 1 };
  }, async backend => {
    const editor = createIocEditor({ backend: () => backend, project: () => project, saved() {} });
    editor.initialize(projectId, []);
    const invalid: IocEntry = { flag: "critical", tag: "review", query: "hostname:alpha" };
    await assert.rejects(backend.saveIocs({ expected: [], projectId, entries: [invalid] }), /unknown query column/);
    await assert.rejects(backend.exportIocs({ projectId, entries: [invalid], destination: "/synthetic/iocs.csv" }), /unknown query column/);
    const id = editor.add();
    editor.update(id, "query", invalid.query);
    assert.equal(await editor.save(), false);
    assert.deepEqual(order, ["save_iocs", "export_iocs", "save_iocs"]);
    assert.equal(get(editor.state).error, message);
    assert.equal(get(editor.state).draftId, id);
    assert.equal(get(editor.state).applyId, id);
    assert.equal(editor.hasUnsavedChanges(), true);

    // This snapshot must be usable immediately after the rejected rule.
    const output = await backend.exportProject({ projectId, destination: "/synthetic/rows.csv" });
    assert.equal(output.rows, 1);

    editor.update(id, "query", "host:alpha");
    const corrected = editor.save();
    sealSaveAdmission();
    const [saved] = await Promise.all([corrected, flushAllSaves()]);
    assert.equal(saved, true);
    assert.equal(editor.hasUnsavedChanges(), false);
    assert.deepEqual(order, ["save_iocs", "export_iocs", "save_iocs", "export_project", "save_iocs", "bulk_preview", "bulk_update", "save_iocs"]);
    editor.dispose();
  });
});

for (const rejection of [
  "No bulk operation to undo.",
  "Annotation changed since the bulk operation; undo would overwrite it.",
]) {
  test(`Bulk and IOC Undo keep export and close available after: ${rejection}`, async () => {
    const projectId = rejection;
    const gate = Promise.withResolvers<void>();
    const order: string[] = [];
    await withBackend(async command => {
      order.push(command);
      if (command === "bulk_undo") {
        await gate.promise;
        throw { rejection, refreshAnnotations: true };
      }
      assert.equal(command, "export_project");
      return { rows: 2 };
    }, async backend => {
      const project = { project: { meta: { id: projectId } } } as LoadProjectResponse;
      const editor = createIocEditor({ backend: () => backend, project: () => project, saved() {} });
      editor.initialize(projectId, []);
      const direct = assert.rejects(backend.bulkUndo({ projectId }), { message: rejection });
      const fromIoc = editor.undo();
      const exporting = backend.exportProject({ projectId, destination: "/synthetic/rows.csv" });
      sealSaveAdmission();
      let flushed = false;
      const closing = flushAllSaves().then(() => { flushed = true; });
      try {
        await turn();
        assert.deepEqual(order, ["bulk_undo"]);
        assert.equal(flushed, false);
      } finally {
        gate.resolve();
      }

      const [, undone, exported] = await Promise.all([direct, fromIoc, exporting, closing]);
      assert.equal(undone, false);
      assert.equal(get(editor.state).error, rejection);
      assert.equal(exported.rows, 2);
      assert.deepEqual(order, ["bulk_undo", "bulk_undo", "export_project"]);
      editor.dispose();
    });
  });
}

test("queue limits reject bulk edits and IOC undo without blocking export or close", async () => {
  const projectId = "queue-admission";
  let previewed = false;
  await withBackend(command => {
    if (command === "export_project") return { rows: 2 };
    if (command === "bulk_preview" && previewed) return { count: 1, annotation_snapshot: { revision: 0 }, previewToken: "checked" };
    previewed = true;
    assert.ok(["bulk_preview", "bulk_update", "bulk_undo"].includes(command));
    throw ERROR_MESSAGES.operationQueueFull;
  }, async backend => {
    const args = { projectId, target: "all", flag: "safe" } as const;
    await assert.rejects(backend.bulkApply(args, () => true), /operation queue is full/);
    await assert.rejects(backend.bulkApply(args, () => true), /operation queue is full/);
    const project = { project: { meta: { id: projectId } } } as LoadProjectResponse;
    const editor = createIocEditor({ backend: () => backend, project: () => project, saved() {} });
    editor.initialize(projectId, []);
    assert.equal(await editor.undo(), false);
    assert.equal(get(editor.state).error, ERROR_MESSAGES.operationQueueFull);
    editor.dispose();
    assert.equal((await backend.exportProject({ projectId, destination: "/synthetic/rows.csv" })).rows, 2);
    await flushAllSaves();
  });
});

test("a Bulk Undo storage failure remains visible to close and export", async () => {
  const projectId = "undo-storage-failure";
  const order: string[] = [];
  await withBackend(command => {
    order.push(command);
    if (command === "bulk_undo") throw "disk full";
    assert.equal(command, "export_project");
    return { rows: 2 };
  }, async backend => {
    await assert.rejects(backend.bulkUndo({ projectId }), /disk full/);
    await assert.rejects(flushAllSaves(), /save or export failed/);
    const args = { projectId, destination: "/synthetic/rows.csv" };
    await assert.rejects(backend.exportProject(args), /annotation could not be saved/);
    assert.deepEqual(order, ["bulk_undo"]);
    assert.equal((await backend.exportProject(args)).rows, 2);
    assert.deepEqual(order, ["bulk_undo", "export_project"]);
  });
});

test("Save & apply reserves the case before the first IOC write and drains before later annotations or exports", async () => {
  const firstSave = Promise.withResolvers<void>(), statusSave = Promise.withResolvers<void>();
  const order: string[] = [];
  const projectId = "ioc-ordered-case";
  let flag = "";
  let exportedFlag: string | undefined;
  await withBackend(async (command, args) => {
    const { payload } = args as { payload: { projectId: string; entries?: IocEntry[]; flag?: string } };
    assert.equal(payload.projectId, projectId);
    order.push(command);
    if (command === "save_iocs") {
      await (payload.entries?.[0].pendingApply ? firstSave.promise : statusSave.promise);
    } else if (command === "bulk_preview") {
      return { count: 1, annotation_snapshot: { revision: 0 }, previewToken: "checked" };
    } else if (command === "bulk_update") {
      flag = payload.flag!;
      return { updated: 1, revision: 1 };
    } else if (command === "export_project") {
      exportedFlag = flag;
      return { rows: 1 };
    } else {
      assert.equal(command, "update_flag");
      flag = payload.flag!;
      return { entry: { flag, memo: "", tags: [], bookmarked: false }, revision: 2, flaggedRecords: 1 };
    }
  }, async backend => {
    const project = { project: { meta: { id: projectId } }, columns: ["c1"] } as LoadProjectResponse;
    const editor = createIocEditor({ backend: () => backend, project: () => project, saved() {} });
    editor.initialize(projectId, []);
    editor.addCell("c1", "selected evidence");
    const applying = editor.save();
    const exporting = backend.exportProject({ projectId, destination: "/synthetic/ioc-result.csv" });
    const annotating = backend.updateFlag({ projectId, rowIndex: 0, flag: "safe" });
    sealSaveAdmission();
    const closing = flushAllSaves();
    try {
      await turn();
      assert.deepEqual(order, ["save_iocs"]);
      firstSave.resolve();
      await turn();
      assert.deepEqual(order, ["save_iocs", "bulk_preview", "bulk_update", "save_iocs"]);
      assert.equal(flag, "critical");
    } finally {
      firstSave.resolve(); statusSave.resolve();
      const [saved] = await Promise.all([applying, exporting, annotating, closing]);
      assert.equal(saved, true);
      editor.dispose();
    }
    assert.deepEqual(order, ["save_iocs", "bulk_preview", "bulk_update", "save_iocs", "export_project", "update_flag"]);
    assert.equal(exportedFlag, "critical");
    assert.equal(flag, "safe");
  });
});

for (const conflict of [true, false]) {
  test(`IOC status ${conflict ? "conflict" : "write failure"} keeps annotations exportable and only disk failures block close`, async () => {
    const projectId = `ioc-status-failure-${conflict}`;
    const rule: IocEntry = { flag: "critical", tag: "test", query: "message:beacon", pendingApply: true };
    const order: string[] = [];
    await withBackend(command => {
      order.push(command);
      if (command === "bulk_preview") return { count: 1, annotation_snapshot: { revision: 0 }, previewToken: "checked" };
      if (command === "bulk_update") return { updated: 1, revision: 1 };
      if (command === "save_iocs") {
        if (order.includes("bulk_update")) throw conflict ? { sourceError: "IOC rules changed." } : new Error("disk full");
        return;
      }
      assert.equal(command, "export_project");
      return { rows: 1 };
    }, async backend => {
      const project = { project: { meta: { id: projectId } }, columns: ["c1"] } as LoadProjectResponse;
      const editor = createIocEditor({ backend: () => backend, project: () => project, saved() {} });
      editor.initialize(projectId, [rule]);
      editor.selectForApply(get(editor.state).entries[0].id!, true);
      const applying = editor.save();
      const exporting = backend.exportProject({ projectId, destination: "/synthetic/ioc-result.csv" });
      const [saved, result] = await Promise.all([applying, exporting]);
      assert.equal(saved, false);
      assert.equal(result.rows, 1);
      assert.deepEqual(order, ["save_iocs", "bulk_preview", "bulk_update", "save_iocs", "export_project"]);
      if (conflict) {
        assert.match(get(editor.state).error, /IOC rules changed/);
        await flushAllSaves();
      } else {
        await assert.rejects(flushAllSaves(), /save or export failed/);
      }
      editor.dispose();
    });
  });
}

for (const [reason, visible] of [
  ["Target changed; preview again.", "Target changed. Apply again."],
  ["Annotations changed; preview again.", "Target changed. Apply again."],
  [ERROR_MESSAGES.currentResultsChanged, ERROR_MESSAGES.currentResultsChanged],
] as const) {
  test(`a stale bulk apply during IOC Save keeps export, retry and close available: ${reason}`, async () => {
    const projectId = `ioc-stale-apply-${reason}`;
    const order: string[] = [];
    let stale = true;
    await withBackend(async command => {
      order.push(command);
      if (command === "save_iocs") return;
      if (command === "bulk_preview") return { count: 1, annotation_snapshot: { revision: 0 }, previewToken: "checked" };
      if (command === "bulk_update") {
        if (stale) {
          stale = false;
          throw new Error(reason);
        }
        return { updated: 1, revision: 1 };
      }
      assert.equal(command, "export_project");
      return { rows: 1 };
    }, async backend => {
      const project = { project: { meta: { id: projectId } }, columns: ["c1"] } as LoadProjectResponse;
      const editor = createIocEditor({ backend: () => backend, project: () => project, saved() {} });
      editor.initialize(projectId, []);
      editor.addCell("c1", "selected evidence");
      const applying = editor.save();
      const exporting = backend.exportProject({ projectId, destination: "/synthetic/ioc-stale.csv" });
      const [saved, exported] = await Promise.all([applying, exporting]);
      assert.equal(saved, false);
      assert.equal(exported.rows, 1);
      assert.equal(get(editor.state).error, `Rules saved. Apply failed: ${visible}`);
      assert.equal(get(editor.state).entries[0].pendingApply, true);
      assert.equal(get(editor.state).applyId, null);
      await flushAllSaves();

      editor.selectForApply(get(editor.state).entries[0].id!, true);
      assert.equal(await editor.save(), true);
      await flushAllSaves();
      assert.equal(get(editor.state).error, "");
      assert.equal(get(editor.state).entries[0].pendingApply, undefined);
      assert.deepEqual(order, [
        "save_iocs", "bulk_preview", "bulk_update", "export_project",
        "save_iocs", "bulk_preview", "bulk_update", "save_iocs",
      ]);
      editor.dispose();
    });
  });
}

test("an accepted view queue dispatches its deferred native save after admission is sealed", async () => {
  const gate = Promise.withResolvers<void>();
  let calls = 0;
  const state: ViewState = { search: "final state", searchColumns: [],
    hiddenColumns: [], condition: null, flagFilter: "all", bookmarkedOnly: false,
    sortKey: null, sortDirection: "asc", columnWidths: {}, logicalRow: 0 };
  await withBackend(async command => { assert.equal(command, "save_view_state"); calls += 1; }, async backend => {
    const accepted = saveWorkspaceView({ saveViewState: async args => {
      await gate.promise;
      return backend.saveViewState(args);
    } }, "view-drain-case", state);
    sealSaveAdmission();
    const close = flushAllSaves();
    try {
      await turn();
      assert.equal(calls, 0);
    } finally {
      gate.resolve();
      await Promise.all([accepted, close]);
    }
    assert.equal(calls, 1);
  });
});

test("sealing save admission leaves lifecycle reads available", async () => {
  await withBackend(async command => {
    if (command === "list_projects") return { projects: [], warnings: [] };
    assert.equal(command, "list_formats");
    return { entries: [], warnings: [] };
  }, async backend => {
    sealSaveAdmission();
    assert.deepEqual(await backend.listProjects(), { projects: [], warnings: [] });
    assert.deepEqual(await backend.listFormats(), { entries: [], warnings: [] });
    await flushAllSaves();
  });
});

test("native deletion waits for queued teardown views and annotations in that case only", async () => {
  const viewGates = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
  const annotationGate = Promise.withResolvers<void>();
  const projectId = "delete-after-teardown";
  const order: string[] = [];
  let exists = true, viewCalls = 0;
  const state: ViewState = { search: "initial", searchColumns: [],
    hiddenColumns: [], condition: null, flagFilter: "all", bookmarkedOnly: false,
    sortKey: null, sortDirection: "asc", columnWidths: {}, logicalRow: 0 };
  await withBackend(async (command, args) => {
    const wire = args as { payload?: { projectId: string; state?: ViewState }; request?: { projectId: string } };
    const owner = wire.payload?.projectId ?? wire.request?.projectId;
    if (command === "delete_project") {
      if (owner === "unrelated-case") { order.push("other-delete"); return; }
      assert.equal(owner, projectId);
      assert.ok(order.includes("view-2-committed") && order.includes("annotation-committed"), order.join(","));
      order.push("delete"); exists = false;
      return;
    }
    assert.equal(owner, projectId);
    assert.ok(exists, "no native write may start after deleting its case");
    if (command === "save_view_state") {
      const index = viewCalls++;
      if (index === 1) assert.deepEqual(wire.payload?.state?.hiddenColumns, ["c1"]);
      order.push(`view-${index + 1}-started`);
      await viewGates[index].promise;
      assert.ok(exists);
      order.push(`view-${index + 1}-committed`);
      return;
    }
    if (command === "update_flag") {
      await annotationGate.promise;
      assert.ok(exists); order.push("annotation-committed");
      return { entry: { flag: "safe", memo: "", tags: [], bookmarked: false }, revision: 1, flaggedRecords: 1 };
    }
    assert.fail(`Unexpected command ${command}`);
  }, async backend => {
    const firstView = saveWorkspaceView(backend, projectId, state);
    await turn();
    const teardown = saveWorkspaceView(backend, projectId, { ...state, search: "final teardown", hiddenColumns: ["c1"] });
    const annotation = backend.updateFlag({ projectId, rowIndex: 0, flag: "safe" });
    const deleting = backend.deleteProject(projectId);
    await backend.deleteProject("unrelated-case");
    assert.ok(order.includes("other-delete"), "one case's pending saves must not block another case");
    assert.ok(!order.includes("delete"));
    annotationGate.resolve(); viewGates[0].resolve();
    await Promise.all([firstView, annotation]); await turn();
    assert.equal(viewCalls, 2);
    assert.ok(!order.includes("delete"), "the queued final view, not just the running view, must settle");
    viewGates[1].resolve();
    await Promise.all([teardown, deleting]);
    assert.equal(order.at(-1), "delete");
    await flushAllSaves();
  });
});

test("a cancelled project load does not start after annotation writes drain", async () => {
  const started = Promise.withResolvers<void>(), gate = Promise.withResolvers<void>();
  const commands: string[] = [];
  let loads = 0;
  await withBackend(async (command) => {
    commands.push(command);
    if (command === "update_flag") {
      started.resolve();
      await gate.promise;
      return { entry: { flag: "safe", memo: null, tags: [], bookmarked: false }, revision: 1, flaggedRecords: 1 };
    }
    if (command === "cancel_request_jobs") return 1;
    if (command === "load_project") { loads++; throw new Error("A cancelled load must not start."); }
    throw new Error(`Unexpected IPC ${command}`);
  }, async backend => {
    const projectId = "cancelled-load";
    const editing = backend.updateFlag({ projectId, rowIndex: 0, flag: "safe" });
    await started.promise;
    const loading = backend.loadProject(projectId, "load-request");
    await turn();
    await backend.cancelRequest("load-request");
    gate.resolve();
    await editing;
    await assert.rejects(loading, /Cancelled/);
    assert.equal(loads, 0);
    assert.deepEqual(commands, ["update_flag", "cancel_request_jobs"]);
  });
});

for (const read of ["loadProject", "countLog"] as const) {
  test(`a failed queued annotation write rejects ${read} without reading stale data and allows retry`, async () => {
    const projectId = `checked-read-${read}`;
    const started = Promise.withResolvers<void>(), gate = Promise.withResolvers<void>();
    const commands: string[] = [];
    await withBackend(async command => {
      commands.push(command);
      if (command === "update_flag") {
        started.resolve();
        await gate.promise;
        throw new Error("disk full");
      }
      if (command === "load_project") return { project: { meta: { id: projectId } }, columns: [], column_kinds: {}, iocs: [] };
      if (command === "count_log") return { expectedCount: 7 };
      throw new Error(`Unexpected IPC ${command}`);
    }, async backend => {
      const editing = assert.rejects(backend.updateFlag({ projectId, rowIndex: 0, flag: "safe" }), /disk full/);
      await started.promise;
      const readProject = () => backend.loadProject(projectId, "load-request");
      const readCount = () => backend.countLog({
        projectId, requestId: "count-request", filters: {}, literal: "alice", time: null,
      });
      const reading = read === "loadProject" ? readProject() : readCount();
      await turn();
      assert.deepEqual(commands, ["update_flag"], "the read waits for the queued write");
      gate.resolve();
      await editing;
      const failure = read === "loadProject" ? /Project stopped/ : /Log results stopped/;
      await assert.rejects(reading, failure);
      assert.deepEqual(commands, ["update_flag"], "the stale read never reaches storage");
      if (read === "loadProject") assert.equal((await readProject()).project.meta.id, projectId);
      else assert.equal((await readCount()).expectedCount, 7);
      assert.deepEqual(commands, ["update_flag", read === "loadProject" ? "load_project" : "count_log"]);
    });
  });
}

test("project loads and log counts surface each distinct annotation failure once", async () => {
  const projectId = "checked-read-repeated-failure";
  const commands: string[] = [];
  let failing = true;
  await withBackend(command => {
    commands.push(command);
    if (command === "update_flag") {
      if (failing) throw new Error("disk full");
      return { entry: { flag: "safe", memo: "", tags: [], bookmarked: false }, revision: 1, flaggedRecords: 1 };
    }
    if (command === "load_project") return { project: { meta: { id: projectId } }, columns: [], column_kinds: {}, iocs: [] };
    if (command === "count_log") return { expectedCount: 2 };
    throw new Error(`Unexpected IPC ${command}`);
  }, async backend => {
    await assert.rejects(backend.updateFlag({ projectId, rowIndex: 0, flag: "safe" }), /disk full/);
    await assert.rejects(backend.loadProject(projectId), /Project stopped because an annotation could not be saved/);
    assert.equal((await backend.countLog({ projectId, requestId: "count", filters: {}, literal: "a", time: null })).expectedCount, 2);
    await assert.rejects(backend.updateFlag({ projectId, rowIndex: 1, flag: "safe" }), /disk full/);
    await assert.rejects(backend.countLog({ projectId, requestId: "count", filters: {}, literal: "a", time: null }),
      /Log results stopped because an annotation could not be saved/);
    assert.equal((await backend.loadProject(projectId)).project.meta.id, projectId);
    failing = false;
    assert.equal((await backend.updateFlag({ projectId, rowIndex: 2, flag: "safe" })).flaggedRecords, 1);
    assert.deepEqual(commands, [
      "update_flag", "count_log", "update_flag", "load_project", "update_flag",
    ]);
  });
});

test("ambiguous delete replies are reconciled against the same case before recording a save failure", async () => {
  const projectId = "delete-ack-case";
  for (const outcome of ["removed", "present", "check-failed", "native-rejection"]) {
    const commands: string[] = [];
    await withBackend((command, args) => {
      assert.deepEqual(args, { request: { projectId } });
      commands.push(command);
      if (command === "delete_project") {
        if (outcome === "native-rejection") throw { deleteError: "Deletion workspace is inaccessible." };
        throw "Deletion acknowledgement was lost.";
      }
      assert.equal(command, "project_exists");
      if (outcome === "check-failed") throw "Could not inspect case.";
      return outcome === "present";
    }, async backend => {
      if (outcome === "removed") {
        await backend.deleteProject(projectId);
        await flushAllSaves();
      } else {
        await assert.rejects(backend.deleteProject(projectId),
          outcome === "native-rejection" ? /Deletion workspace is inaccessible/ : /acknowledgement was lost/);
        await assert.rejects(flushAllSaves(), /A save or export failed/);
      }
      assert.deepEqual(commands, outcome === "native-rejection" ? ["delete_project"] : ["delete_project", "project_exists"]);
    });
  }
});

test("analysis payloads omit request ownership and leave missing options to the engine", async () => {
  const calls: unknown[] = [];
  const args = { projectId: "case", column: "c1", requestId: "owned" };
  await withBackend((command, payload) => { calls.push([command, payload]); }, async api => {
    await api.timeAnalysis(args);
    await api.histogram({ ...args, focus: false, tagBreakdown: true, bookmarkedOnly: false });
  });
  assert.deepEqual(calls, [
    ["time_analysis", { requestId: "owned", payload: { projectId: "case", column: "c1" } }],
    ["histogram", { requestId: "owned", payload: {
      projectId: "case", column: "c1", focus: false, tagBreakdown: true, bookmarkedOnly: false,
    } }],
  ]);
});

const logSource = (projectId: string) => ({
  projectId, literal: "alice", filters: {}, time: null, fields: [], name: projectId,
  expectedCount: 2, expectedResultToken: null, expectedDatetimeFormats: {},
});

test("matched logs copy edits in request order on the source, independently of the launching tab", async () => {
  const scan = Promise.withResolvers<void>(), order: string[] = [];
  await withBackend(async (command, args) => {
    if (command === "open_logs_csv") {
      order.push("matches");
      await scan.promise;
      return;
    }
    assert.equal(command, "update_flag");
    const { flag } = (args as { payload: { flag: string } }).payload;
    order.push(flag);
    if (flag === "suspicious") throw new Error("storage failed");
    return { entry: { flag }, revision: 1, flaggedRecords: 1 };
  }, async backend => {
    const edit = (flag: FlagSymbol) => backend.updateFlag({ projectId: "source", rowIndex: 0, flag });
    const open = () => backend.openLogsCsv({ projectId: "launcher", logs: [logSource("source")], requestId: "read" });
    await assert.rejects(edit("suspicious"), /storage failed/);
    await assert.rejects(open(), /Log results stopped/);
    const earlier = edit("safe"), result = open(), later = edit("critical");
    try {
      await turn();
      assert.deepEqual(order, ["suspicious", "safe", "matches"]);
    } finally { scan.resolve(); }
    await Promise.all([earlier, result, later]);
    assert.equal(order.at(-1), "critical");
  });
});

test("cancelling a result frees writes on every input and still returns late files for cleanup", async () => {
  const scan = Promise.withResolvers<void>(), order: string[] = [];
  await withBackend(async command => {
    order.push(command);
    if (command === "open_logs_csv") { await scan.promise; return { meta: { id: "discard" } }; }
    if (command === "update_flag") return { entry: { flag: "safe" }, revision: 1, flaggedRecords: 1 };
    if (command === "cancel_request_jobs") return 0;
    assert.equal(command, "load_project");
  }, async backend => {
    const ids = ["first", "second"];
    const result = backend.openLogsCsv({ projectId: "first", requestId: "merge",
      logs: ids.map(id => ({ ...logSource(id), time: "ts" })) });
    await turn();
    const reopen = backend.loadProject("first");
    const edits = ids.map(projectId => backend.updateFlag({ projectId, rowIndex: 0, flag: "safe" }));
    try {
      await turn();
      assert.deepEqual(order, ["open_logs_csv", "load_project"]);
      await backend.cancelRequest("merge");
      await turn();
      assert.deepEqual(order.slice(2), ["cancel_request_jobs", "update_flag", "update_flag"]);
    } finally { scan.resolve(); }
    await Promise.all([reopen, ...edits]);
    assert.equal((await result).meta.id, "discard");
  });
});

test("a stale match invalidates the searched log and leaves the launching tab alone", async () => {
  const launcher = "search-start", source = "search-target";
  await withBackend(() => { throw new Error("The current results changed. Refresh the table and try again."); },
    async backend => {
      await assert.rejects(backend.openLogsCsv({ projectId: launcher, logs: [logSource(source)] }), /results changed/);
      assert.equal(annotationWriteVersion(source), 1);
      assert.equal(annotationWriteVersion(launcher), 0);
    });
});

test("a rejected row edit stops a waiting export but allows refresh, retry and close", async () => {
  for (const rejection of [
    { rejection: "Invalid flag: invalid. Choose a severity." },
    ERROR_MESSAGES.storageQueueFull,
  ]) {
    const projectId = "flag-rejection";
    let exports = 0;
    await withBackend(async command => {
      if (command === "export_project") return { rows: ++exports };
      if (command === "count_log") return { expectedCount: 1 };
      assert.equal(command, "update_flag");
      throw rejection;
    }, async backend => {
      const output = () => backend.exportProject({ projectId, destination: "/synthetic/rows.csv" });
      const edit = backend.updateFlag({ projectId, rowIndex: 0, flag: "safe" });
      await Promise.all([
        assert.rejects(edit, typeof rejection === "string" ? /storage queue is full/ : /Invalid flag/),
        assert.rejects(output(), /annotation could not be saved/),
        backend.countLog({ projectId, filters: {}, literal: "a", time: null }),
      ]);
      assert.equal((await output()).rows, 1);
      await flushAllSaves();
    });
  }
  await withBackend(async command => {
    assert.equal(command, "update_flag");
    throw new Error("disk full");
  }, async backend => {
    await assert.rejects(
      backend.updateFlag({ projectId: "flag-write-failure", rowIndex: 0, flag: "safe" }),
      /disk full/,
    );
    await assert.rejects(flushAllSaves(), /save or export failed/);
    await flushAllSaves();
  });
});
