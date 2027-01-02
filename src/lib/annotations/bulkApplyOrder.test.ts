import assert from "node:assert/strict";
import { test } from "node:test";
import { clearMocks, mockIPC } from "@tauri-apps/api/mocks";
import { createBackend } from "../backend.ts";
import { flushAllSaves } from "../workspace/saveDrain.ts";
import { get } from "svelte/store";
import {
  annotationVersions, captureAnnotationReview, confirmAnnotationPage, flagCountChanges,
  forgetAnnotationVersion, invalidateAnnotationAnalyses,
} from "./annotationVersions.ts";
import type { BulkAnnotateArgs, BulkUndoArgs, UpdateFlagArgs } from "../backend.ts";

const turn = () => new Promise<void>(done => setImmediate(done));

async function withBackend(handler: Parameters<typeof mockIPC>[0], run: (api: ReturnType<typeof createBackend>) => Promise<void>) {
  const previous = Object.getOwnPropertyDescriptor(globalThis, "window");
  Object.defineProperty(globalThis, "window", { value: {}, configurable: true, writable: true });
  mockIPC(handler);
  try { await run(createBackend()); }
  finally {
    clearMocks();
    if (previous) Object.defineProperty(globalThis, "window", previous);
    else Reflect.deleteProperty(globalThis, "window");
  }
}

test("stale bulk and export targets trigger a refresh and leave the save queue usable", async () => {
  const projectId = "swapped-result";
  const stale = "The current results changed. Refresh the table and try again.";
  const commands: string[] = [];
  await withBackend(async (command, args) => {
    commands.push(command);
    const { payload } = args as { payload: Record<string, unknown> };
    if (payload.expectedResultToken === "old") throw new Error(stale);
    assert.equal(payload.expectedResultToken, "fresh");
    return { rows: 1, columns: [], columnIds: [], warnings: [] };
  }, async api => {
    const target = { projectId, expectedResultToken: "old", flagFilter: "critical" as const };
    const output = { ...target, destination: "/synthetic/result.csv" };
    await assert.rejects(api.bulkApply({ ...target, target: "filtered", memo: "note" }, () => true), /results changed/);
    await assert.rejects(api.exportProject(output), /results changed/);
    assert.equal(get(annotationVersions)[projectId]?.all, 2);
    await api.exportProject({ ...output, expectedResultToken: "fresh" });
    assert.deepEqual(commands, ["bulk_preview", "export_project", "export_project"]);
  });
  forgetAnnotationVersion(projectId);
});

test("a stale bulk preview refreshes the results without blocking a retry, export or close", async () => {
  for (const reason of ["Target changed; preview again.", "Annotations changed; preview again."]) {
    const projectId = reason;
    let attempts = 0;
    await withBackend(async command => {
      if (command === "bulk_preview") return { count: 1, annotation_snapshot: { revision: 0 }, previewToken: "token" };
      if (command === "bulk_update") {
        if (++attempts === 1) throw { rejection: reason };
        return { updated: 1 };
      }
      assert.equal(command, "export_project");
      return { rows: 1, columns: [], columnIds: [], warnings: [] };
    }, async api => {
      const apply = () => api.bulkApply({ projectId, target: "filtered", memo: "note" }, () => true);
      await assert.rejects(apply(), /Target changed. Apply again/);
      assert.equal(get(annotationVersions)[projectId]?.all, 1);
      assert.deepEqual(await apply(), { updated: 1 });
      await api.exportProject({ projectId, destination: "/synthetic/result.csv" });
      await flushAllSaves();
    });
    forgetAnnotationVersion(projectId);
  }
});

test("late annotation replies preserve the page already reviewed, including a restored copy", async () => {
  for (const operation of ["edit", "unchanged", "apply", "empty", "undo"]) {
    const projectId = `late-${operation}`;
    const start = { revision: 2, generation: "original" };
    const reply = { revision: 3, generation: "saved" };
    const page = { revision: operation === "edit" ? 4 : 2, generation: "other" };
    invalidateAnnotationAnalyses(projectId, start);
    confirmAnnotationPage(projectId, start);
    await withBackend(command => {
      if (command === "bulk_preview" && operation !== "empty") return { count: 1, annotation_snapshot: start, previewToken: "ok" };
      invalidateAnnotationAnalyses(projectId, page);
      confirmAnnotationPage(projectId, page);
      if (command === "bulk_preview") return { count: 0, annotation_snapshot: reply };
      if (command === "update_flag") return { ...reply, flaggedRecords: 1, previousGeneration: start.generation,
        change: operation === "edit" ? { previousFlag: "", flag: "safe" } : null };
      return { ...reply, updated: 1 };
    }, async api => {
      if (operation === "edit" || operation === "unchanged") await api.updateFlag({ projectId, rowIndex: 0, flag: "safe" });
      else if (operation === "undo") await api.bulkUndo({ projectId });
      else await api.bulkApply({ projectId, target: "all", flag: "safe" }, () => true);
      assert.deepEqual(captureAnnotationReview(projectId)(), page);
      assert.equal(get(flagCountChanges)?.flagged, undefined, "Recent must not reuse the late count");
    });
    forgetAnnotationVersion(projectId);
  }
});

test("a stale screen cannot replace notes or apply an IOC until the rows have refreshed", async () => {
  for (const operation of ["replace", "clear", "ioc"]) {
    const projectId = `external-edit-${operation}`;
    const previous = { revision: 2, generation: "original" };
    const edited = { revision: operation === "clear" ? 2 : 3, generation: "external" };
    invalidateAnnotationAnalyses(projectId, previous);
    confirmAnnotationPage(projectId, previous);
    let updates = 0;
    await withBackend(command => {
      if (command === "save_iocs") return;
      if (command === "bulk_preview") return { count: 1, annotation_snapshot: edited, previewToken: "checked" };
      if (command === "export_project") return { rows: 1 };
      assert.equal(command, "bulk_update");
      updates++;
      return { updated: 1, revision: edited.revision + 1 };
    }, async api => {
      const rule = { query: "alert", tag: "", flag: "critical" };
      const apply = () => operation === "ioc"
        ? api.applyIocRule({ projectId, entries: [rule], expected: [rule], index: 0, saveDefinitions: false }, () => {})
        : api.bulkApply({ projectId, target: "selection", rowIndices: [1], memo: operation === "clear" ? null : "replace" }, () => true);
      await assert.rejects(apply(), /Annotations changed/);
      assert.equal(updates, 0);
      assert.equal(get(annotationVersions)[projectId].generation, previous.generation);
      await api.exportProject({ projectId, destination: "/synthetic/rows.csv" });
      await flushAllSaves();
      invalidateAnnotationAnalyses(projectId, edited);
      confirmAnnotationPage(projectId, edited);
      await apply();
      assert.equal(updates, 1);
    });
    forgetAnnotationVersion(projectId);
  }
});

test("a background read cannot authorize an already queued Apply or Undo", async () => {
  const projectId = "queued-review";
  const reviewed = { revision: 1, generation: "seen" };
  const changed = { revision: 2, generation: "external" };
  invalidateAnnotationAnalyses(projectId, reviewed);
  confirmAnnotationPage(projectId, reviewed);
  const held = Promise.withResolvers<void>();
  await withBackend(async (command, args) => {
    if (command === "export_project") { await held.promise; return { rows: 1 }; }
    if (command === "bulk_preview") return { count: 1, annotation_snapshot: changed, previewToken: "new" };
    assert.equal(command, "bulk_undo");
    assert.deepEqual((args as Record<string, unknown>).expectedAnnotations, reviewed);
    throw { rejection: "Annotations changed.", refreshAnnotations: true };
  }, async api => {
    const previous = api.exportProject({ projectId, destination: "/synthetic/rows.csv" });
    const undo = api.bulkUndo({ projectId });
    const apply = api.bulkApply({ projectId, target: "all", memo: "reviewed" }, () => true);
    invalidateAnnotationAnalyses(projectId, changed);
    confirmAnnotationPage(projectId, changed);
    held.resolve();
    await Promise.all([previous, assert.rejects(apply, /Annotations changed/), assert.rejects(undo, /Annotations changed/)]);
    await flushAllSaves();
  });
  forgetAnnotationVersion(projectId);
});

test("the whole Apply follows earlier edits and precedes export and later edits, even while its preview waits", async () => {
  const first = Promise.withResolvers<void>();
  const preview = Promise.withResolvers<void>();
  const output = Promise.withResolvers<void>();
  const order: string[] = [];
  let flag = "", revision = 0;
  await withBackend(async (command, args) => {
    const p = (args as { payload: Record<string, unknown> }).payload;
    if (p.projectId === "independent") { order.push("other case"); return { entry: { flag: "safe" }, revision: 1, flaggedRecords: 1 }; }
    assert.equal(p.projectId, "whole-apply-order");
    if (command === "update_flag") {
      if (p.flag === "safe") await first.promise;
      flag = String(p.flag); order.push(flag);
      return { entry: { flag }, revision: ++revision, generation: "local", flaggedRecords: 1, change: { previousFlag: "", flag } };
    }
    if (command === "bulk_preview") {
      assert.equal(flag, "safe"); order.push("preview"); await preview.promise;
      return { count: 1, annotation_snapshot: { revision, generation: "local" }, previewToken: "after-first-save" };
    }
    if (command === "bulk_update") {
      assert.equal(p.previewToken, "after-first-save");
      flag = String(p.flag); order.push("apply"); return { updated: 1 };
    }
    assert.equal(command, "export_project");
    assert.equal(flag, "critical", "Export must include the earlier accepted Apply");
    order.push("export"); await output.promise;
    return { rows: 1, columns: [], columnIds: [], warnings: [] };
  }, async api => {
    const before = api.updateFlag({ projectId: "whole-apply-order", rowIndex: 0, flag: "safe" });
    const apply = api.bulkApply({ projectId: "whole-apply-order", target: "all", flag: "critical" }, () => true);
    const exported = api.exportProject({ projectId: "whole-apply-order", destination: "/synthetic/result.csv" });
    const after = api.updateFlag({ projectId: "whole-apply-order", rowIndex: 0, flag: "suspicious" });
    const pending = [before, apply, exported, after];
    try {
      await api.updateFlag({ projectId: "independent", rowIndex: 0, flag: "safe" });
      assert.deepEqual(order, ["other case"]);
      first.resolve(); await before; await turn();
      assert.deepEqual(order, ["other case", "safe", "preview"]);
      preview.resolve(); assert.deepEqual(await apply, { updated: 1 }); await turn();
      assert.deepEqual(order, ["other case", "safe", "preview", "apply", "export"]);
      output.resolve(); await Promise.all(pending);
      assert.deepEqual(order, ["other case", "safe", "preview", "apply", "export", "suspicious"]);
    } finally { first.resolve(); preview.resolve(); output.resolve(); await Promise.allSettled(pending); }
  });
});

test("Apply keeps the same case, selection and patch through the queue and preview", async () => {
  const held = Promise.withResolvers<void>();
  const preview = Promise.withResolvers<void>();
  const payloads: Record<string, unknown>[] = [];
  await withBackend(async (command, args) => {
    const p = (args as { payload: Record<string, unknown> }).payload;
    if (command === "update_flag") { await held.promise; return { entry: { flag: "safe" }, revision: 1, flaggedRecords: 1 }; }
    payloads.push(p);
    if (command === "bulk_preview") {
      await preview.promise;
      return { count: 1, annotation_snapshot: { revision: 0 }, previewToken: "captured" };
    }
    assert.equal(command, "bulk_update");
    return { updated: 1 };
  }, async api => {
    const first = api.updateFlag({ projectId: "apply-captured", rowIndex: 0, flag: "safe" });
    const args: BulkAnnotateArgs = { projectId: "apply-captured", target: "selection", rowIndices: [2], add_tags: ["original"],
      searchColumns: ["c1"], condition: { column: "c1", op: "eq", values: ["source"], negated: false } };
    const applying = api.bulkApply(args, () => true);
    args.projectId = "other"; args.rowIndices!.push(99); args.add_tags!.push("changed");
    held.resolve(); await first; await turn();
    assert.equal(payloads.length, 1);
    args.searchColumns!.push("c2");
    (args.condition as { values: string[] }).values[0] = "changed";
    preview.resolve();
    assert.deepEqual(await applying, { updated: 1 });
    assert.equal(payloads.length, 2);
    assert.equal(Object.hasOwn(payloads[0], "previewToken"), false);
    assert.equal(payloads[1].previewToken, "captured");
    for (const p of payloads) {
      assert.equal(p.projectId, "apply-captured"); assert.deepEqual(p.rowIndices, [2]);
      assert.deepEqual(p.searchColumns, ["c1"]);
      assert.deepEqual(p.add_tags, ["original"]);
      assert.deepEqual(p.condition, { column: "c1", op: "eq", values: ["source"], negated: false });
    }
  });
});

test("IOC Apply saves, previews and applies the same rule even if the draft changes", async () => {
  const projectId = "ioc-snapshot";
  const rule = { query: "host:evil | beacon", flag: "critical", tag: "C2" };
  const commands: string[] = [];
  await withBackend((command, args) => {
    commands.push(command);
    const { payload } = args as { payload: Record<string, unknown> };
    assert.equal(payload.projectId, projectId);
    if (command === "save_iocs") return assert.deepEqual(payload.entries, [rule]);
    assert.equal(payload.search, rule.query);
    assert.equal(payload.flag, rule.flag);
    assert.deepEqual(payload.add_tags, [rule.tag]);
    if (command === "bulk_preview") return { count: 2, annotation_snapshot: { revision: 0 }, previewToken: "checked" };
    assert.equal(payload.previewToken, "checked");
    return { updated: 2 };
  }, async api => {
    const draft = { ...rule };
    const applying = api.applyIocRule({ projectId, entries: [draft], expected: [], index: 0, saveDefinitions: true }, () => {});
    draft.flag = "safe"; draft.query = "different"; draft.tag = "different";
    assert.equal((await applying).updated, 2);
    assert.deepEqual(commands, ["save_iocs", "bulk_preview", "bulk_update"]);
  });
  forgetAnnotationVersion(projectId);
});

test("a stale queued Apply skips both native stages and does not block a subsequent export", async () => {
  const held = Promise.withResolvers<void>();
  const calls: string[] = [];
  let current = true;
  await withBackend(async command => {
    calls.push(command);
    if (command === "update_flag") { await held.promise; return { entry: { flag: "safe" }, revision: 1, flaggedRecords: 1 }; }
    assert.equal(command, "export_project"); return { rows: 1, columns: [], columnIds: [], warnings: [] };
  }, async api => {
    const before = api.updateFlag({ projectId: "stale-whole-apply", rowIndex: 0, flag: "safe" });
    const applying = api.bulkApply({ projectId: "stale-whole-apply", target: "all", flag: "critical" }, () => current);
    const undo = assert.rejects(api.bulkUndo({ projectId: "stale-whole-apply" }), /Undo cancelled/);
    const output = api.exportProject({ projectId: "stale-whole-apply", destination: "/synthetic/result.csv" });
    current = false; held.resolve();
    await before; assert.equal(await applying, null); await undo; await output;
    assert.deepEqual(calls, ["update_flag", "export_project"]);
  });
});

test("empty bulk and IOC previews reconcile external changes without writing or replacing Undo", async () => {
  const projectId = "empty-whole-apply";
  const calls: string[] = [];
  const snapshot = { revision: 2, generation: "external" };
  await withBackend(command => {
    calls.push(command);
    if (command === "save_iocs") return;
    if (command === "bulk_preview") return { count: 0, previewToken: "empty", annotation_snapshot: snapshot };
    assert.equal(command, "export_project"); return { rows: 0, columns: [], columnIds: [], warnings: [] };
  }, async api => {
    const entries = [{ query: "@tag:needle", tag: "", flag: "critical" }];
    const result = await api.applyIocRule({ projectId, entries, expected: entries, index: 0, saveDefinitions: false }, () => {});
    assert.equal(result.updated, 0);
    assert.equal(get(annotationVersions)[projectId].generation, snapshot.generation);
    await assert.rejects(api.bulkUndo({ projectId }), /Annotations changed/);
    confirmAnnotationPage(projectId, snapshot);
    assert.deepEqual(await api.bulkApply({ projectId, target: "filtered", flag: "critical" }, () => true), { updated: 0 });
    assert.equal(get(annotationVersions)[projectId].all, 2);
    await api.exportProject({ projectId, destination: "/synthetic/empty.csv" });
    assert.deepEqual(calls, ["save_iocs", "bulk_preview", "bulk_preview", "export_project"]);
  });
  forgetAnnotationVersion(projectId);
});

test("rejections in either bulk stage leave export and close available", async () => {
  for (const [stage, rejection] of [
    ["bulk_preview", "Project not found."],
    ["bulk_update", "This edit is too large to undo. Select fewer rows."],
  ]) {
    await withBackend(command => {
      if (command === stage) throw { rejection };
      if (command === "bulk_preview") return { count: 1, annotation_snapshot: { revision: 0 }, previewToken: "checked" };
      assert.equal(command, "export_project");
      return { rows: 1 };
    }, async api => {
      const projectId = `rejected-${stage}`;
      const apply = api.bulkApply({ projectId, target: "all", memo: "reviewed" }, () => true);
      const undo = assert.rejects(api.bulkUndo({ projectId }), /Undo cancelled/);
      await assert.rejects(apply, { message: rejection });
      await undo;
      await api.exportProject({ projectId, destination: "/synthetic/result.csv" });
      await flushAllSaves();
    });
  }
});

test("a failed accepted Apply stops the already queued export before it can write stale annotations", async () => {
  let exports = 0;
  await withBackend(command => {
    if (command === "bulk_preview") throw new Error("Could not evaluate the selected rows.");
    if (command === "export_project") { exports++; return { rows: 1, columns: [], columnIds: [], warnings: [] }; }
    throw new Error(`Unexpected ${command}`);
  }, async api => {
    const applying = api.bulkApply({ projectId: "failed-whole-apply", target: "all", flag: "critical" }, () => true);
    const output = api.exportProject({ projectId: "failed-whole-apply", destination: "/synthetic/result.csv" });
    await Promise.all([assert.rejects(applying, /Could not evaluate/), assert.rejects(output, /annotation could not be saved/)]);
    assert.equal(exports, 0);
    await api.exportProject({ projectId: "failed-whole-apply", destination: "/synthetic/retried.csv" });
    assert.equal(exports, 1);
  });
});

test("Undo queued behind an empty IOC apply leaves the previous bulk edit for an explicit Undo", async () => {
  const projectId = "empty-ioc-undo";
  let undos = 0;
  await withBackend(command => {
    if (command === "save_iocs") return;
    if (command === "bulk_preview") return { count: 0, annotation_snapshot: { revision: 0 } };
    assert.equal(command, "bulk_undo");
    undos++;
    return { updated: 1, revision: 1 };
  }, async api => {
    const entries = [{ query: "absent", tag: "", flag: "critical" }];
    const apply = api.applyIocRule({ projectId, entries, expected: entries, index: 0, saveDefinitions: false }, () => {});
    await assert.rejects(api.bulkUndo({ projectId }), /Undo cancelled/);
    assert.equal((await apply).updated, 0);
    assert.equal(undos, 0);
    await api.bulkUndo({ projectId });
    assert.equal(undos, 1);
  });
  forgetAnnotationVersion(projectId);
});

test("a queued Undo cannot follow a restored copy back to an older undo record", async () => {
  const projectId = "restored-before-undo";
  const original = { revision: 1, generation: "original" };
  const restore = () => {
    invalidateAnnotationAnalyses(projectId, original);
    confirmAnnotationPage(projectId, original);
  };
  restore();
  await withBackend(command => {
    if (command === "bulk_preview") return { count: 1, annotation_snapshot: original, previewToken: "ok" };
    if (command === "bulk_update") return { updated: 1, revision: 2, generation: "new" };
    assert.equal(command, "export_project");
    restore();
    return { rows: 1 };
  }, async api => {
    const apply = api.bulkApply({ projectId, target: "all", flag: "critical" }, () => true);
    const output = api.exportProject({ projectId, destination: "/synthetic/rows.csv" });
    await Promise.all([apply, output, assert.rejects(api.bulkUndo({ projectId }), /Undo cancelled/)]);
  });
  forgetAnnotationVersion(projectId);
});

test("queued Undo keeps its project and follows earlier local saves", async () => {
  const projectId = "local-edits";
  const held = Promise.withResolvers<void>();
  const order: string[] = [];
  await withBackend(async (command, args) => {
    const { payload, expectedAnnotations } = args as { payload: Record<string, unknown>; expectedAnnotations: unknown };
    assert.equal(payload.projectId, projectId);
    order.push(command);
    if (command === "update_flag") {
      await held.promise;
      assert.equal(payload.row_index, 2);
      assert.equal(payload.memo, "original");
      assert.deepEqual(payload.tags, ["review"]);
      return { entry: { memo: payload.memo }, change: { tagsChanged: true }, revision: 1, generation: "mine" };
    }
    if (command === "bulk_preview") return { count: 1, previewToken: "ok", annotation_snapshot: { revision: 1, generation: "mine" } };
    if (command === "bulk_update") return { updated: 1, revision: 2, generation: "bulk" };
    assert.equal(command, "bulk_undo");
    assert.deepEqual(expectedAnnotations, { revision: 2, generation: "bulk" });
    return { updated: 1, revision: 3 };
  }, async api => {
    const note: UpdateFlagArgs = { projectId, rowIndex: 2, memo: "original", tags: ["review"] };
    const undo: BulkUndoArgs = { projectId };
    const pending = [api.updateFlag(note), api.bulkApply({ projectId, target: "all", add_tags: ["bulk"] }, () => true), api.bulkUndo(undo)];
    note.projectId = undo.projectId = "other";
    note.rowIndex = 99; note.memo = "changed"; note.tags!.push("changed");
    held.resolve();
    await Promise.all(pending);
    assert.deepEqual(order, ["update_flag", "bulk_preview", "bulk_update", "bulk_undo"]);
  });
  forgetAnnotationVersion(projectId);
});
