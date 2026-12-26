import assert from "node:assert/strict";
import { afterEach, test } from "node:test";
import { queueAfterAnnotationWrites, queueAnnotationWrite } from "../annotations/annotationWrites.ts";
import { saveWorkspaceView, waitForWorkspaceSave } from "./session.ts";
import { clearMocks, mockIPC } from "@tauri-apps/api/mocks";
import { createBackend } from "../backend.ts";
import { acceptSave, flushAllSaves, reopenSaveAdmission, sealSaveAdmission, trackAcceptedSave } from "./saveDrain.ts";
import type { ViewState } from "../types.ts";

function deferred() {
  let resolve!: () => void, reject!: (error: Error) => void;
  const promise = new Promise<void>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
function view(search: string): ViewState {
  return { search, searchColumns: [], flagFilter: "all", bookmarkedOnly: false,
    condition: { type: "group", id: "root", kind: "and", collapsed: false, children: [] },
    sortKey: null, sortDirection: "asc", hiddenColumns: [], columnWidths: {}, logicalRow: 0 };
}

afterEach(async () => {
  reopenSaveAdmission();
  await flushAllSaves().catch(() => {});
});

test("global close waits annotation, view, and export work from every case", async () => {
  const annotation = deferred(), workspace = deferred(), exporting = deferred();
  const saves = [
    queueAnnotationWrite("close-tab-a", () => annotation.promise),
    saveWorkspaceView({ saveViewState: () => workspace.promise.then(() => "saved") }, "closed-tab-b", view("new")),
    queueAfterAnnotationWrites("closed-tab-c", () => exporting.promise),
  ];
  let ready = false;
  const closing = flushAllSaves().then(() => { ready = true; });
  annotation.resolve(); workspace.resolve();
  await turn();
  assert.equal(ready, false, "an export owned by an inactive/closed case still matters");
  exporting.resolve();
  await Promise.all([...saves, closing]);
  assert.equal(ready, true);
});

test("sealing rejects new producers while already queued saves finish in order", async () => {
  const held = deferred();
  const calls: string[] = [];
  const backend = { saveViewState: async ({ state }: { state: ViewState }) => { calls.push(state.search); return "saved"; } };
  const first = queueAnnotationWrite("close-accepted-a", () => held.promise);
  const second = queueAnnotationWrite("close-accepted-a", async () => { calls.push("annotation"); });
  const workspace = saveWorkspaceView(backend, "close-accepted-a", view("view"));
  sealSaveAdmission();
  const rejected = [
    queueAnnotationWrite("close-blocked", async () => assert.fail("new flag must not start")),
    queueAfterAnnotationWrites("close-blocked", async () => assert.fail("new export must not start")),
    saveWorkspaceView(backend, "close-blocked", view("blocked")),
  ].map(promise => assert.rejects(promise, /app is closing/));
  held.resolve();
  await Promise.all([first, second, workspace, ...rejected, flushAllSaves()]);
  assert.deepEqual(calls.sort(), ["annotation", "view"]);
});

test("settled failures survive caller catches and queue cleanup until a close warns", async () => {
  await assert.rejects(queueAnnotationWrite("close-old-failure", async () => { throw new Error("flag failed"); }));
  await assert.rejects(saveWorkspaceView({ saveViewState: async () => { throw new Error("view failed"); } },
    "close-old-failure", view("unsaved")));
  await assert.rejects(queueAfterAnnotationWrites("close-output-failure", async () => { throw new Error("disk full"); }));
  // A later successful save cannot turn this same close attempt into success.
  await queueAnnotationWrite("close-old-failure", async () => {});
  await turn();
  const first = flushAllSaves(), duplicate = flushAllSaves();
  assert.equal(first, duplicate, "duplicate close events share one attempt");
  await Promise.all([first, duplicate].map(promise => assert.rejects(promise, /save or export failed/)));
  await flushAllSaves(); // Explicit later close after reviewing the confirmed state.
});

test("a failed draining save is never silently skipped by a later successful one", async () => {
  const held = deferred();
  const failed = saveWorkspaceView({ saveViewState: () => held.promise.then(() => "saved") }, "close-inflight-failure", view("failed"));
  const rejected = assert.rejects(failed, /storage failed/);
  const later = saveWorkspaceView({ saveViewState: async () => "saved" }, "close-inflight-failure", view("later"));
  const closing = assert.rejects(flushAllSaves(), /Check your changes before closing again/);
  held.reject(new Error("storage failed"));
  await Promise.all([rejected, later, closing]);
  reopenSaveAdmission();
  await saveWorkspaceView({ saveViewState: async () => "saved" }, "close-inflight-failure", view("retried"));
  await flushAllSaves();
});

test("the whole accepted bulk flow survives a close while its preview is pending", async () => {
  const preview = deferred(), update = deferred();
  const calls: string[] = [];
  const previous = Object.getOwnPropertyDescriptor(globalThis, "window");
  Object.defineProperty(globalThis, "window", { value: {}, configurable: true });
  mockIPC(async command => {
    if (command === "bulk_preview") { calls.push("preview"); await preview.promise; return { count: 1, annotation_snapshot: { revision: 0 }, previewToken: "checked" }; }
    assert.equal(command, "bulk_update");
    calls.push("update"); await update.promise; return { updated: 1 };
  });
  const operation = createBackend().bulkApply({ projectId: "close-bulk-parent", target: "all", flag: "critical" }, () => true);
  try {
    let ready = false;
    const closing = flushAllSaves().then(() => { ready = true; });
    await turn(); assert.equal(ready, false);
    preview.resolve(); await turn();
    assert.deepEqual(calls, ["preview", "update"]);
    assert.equal(ready, false, "the whole queued transaction remains pending through its write");
    update.resolve();
    assert.deepEqual(await operation, { updated: 1 });
    await closing; sealSaveAdmission();
  } finally {
    preview.resolve(); update.resolve(); await operation.catch(() => {});
    clearMocks();
    if (previous) Object.defineProperty(globalThis, "window", previous);
    else Reflect.deleteProperty(globalThis, "window");
  }
});

test("accepted direct callbacks can finish after sealing and their failures remain visible", async () => {
  const held = deferred();
  const operation = acceptSave(() => held.promise);
  const rejected = assert.rejects(operation, /direct save failed/);
  sealSaveAdmission();
  const nested = deferred();
  const acceptedCallback = trackAcceptedSave(nested.promise);
  const closing = assert.rejects(flushAllSaves(), /save or export failed/);
  held.reject(new Error("direct save failed")); nested.resolve();
  await Promise.all([rejected, acceptedCallback, closing]);
});

test("workspace revisit waits for a later accepted view save queued while an earlier save is pending", async () => {
  const old = deferred(), next = deferred();
  const first = saveWorkspaceView({ saveViewState: () => old.promise.then(() => "saved") }, "close-view-revisit", view("old"));
  let ready = false;
  const revisiting = waitForWorkspaceSave("close-view-revisit").then(() => { ready = true; });
  const second = saveWorkspaceView({ saveViewState: () => next.promise.then(() => "saved") }, "close-view-revisit", view("new"));
  old.resolve(); await turn();
  assert.equal(ready, false);
  next.resolve(); await Promise.all([first, second, revisiting]);
});

test("expected failures remain tracked without blocking close", async () => {
  class ExpectedSaveError extends Error {}
  const expected = (error: unknown) => error instanceof ExpectedSaveError;
  await assert.rejects(
    acceptSave(() => Promise.reject(new ExpectedSaveError("invalid input")), expected),
    /invalid input/,
  );
  await flushAllSaves();
  await assert.rejects(
    acceptSave(() => Promise.reject(new Error("disk full")), expected),
    /disk full/,
  );
  await assert.rejects(flushAllSaves(), /save or export failed/);
  await flushAllSaves();
});

test("direct tracked saves ignore storage rejections but still report write failures", async () => {
  await assert.rejects(
    trackAcceptedSave(Promise.reject({ rejection: "Invalid preference." })),
    (error: unknown) => (error as { rejection?: string }).rejection === "Invalid preference.",
  );
  await assert.rejects(
    trackAcceptedSave(Promise.reject("The storage queue is full. Wait for a save to finish.")),
    /storage queue is full/,
  );
  await flushAllSaves();
  await assert.rejects(
    trackAcceptedSave(Promise.reject(new Error("disk full"))),
    /disk full/,
  );
  await assert.rejects(flushAllSaves(), /save or export failed/);
  await flushAllSaves();
});

test("an acknowledged annotation failure still rejects export without poisoning a later close", async () => {
  const projectId = "annotation-acked-export";
  await assert.rejects(queueAnnotationWrite(projectId, async () => {
    throw new Error("flag write failed");
  }), /flag write failed/);
  // The first close acknowledges the failed annotation write itself.
  await assert.rejects(flushAllSaves(), /save or export failed/);
  // The blocked export reports the earlier failure but is not a new write failure.
  await assert.rejects(queueAfterAnnotationWrites(projectId, async () => assert.fail("must not export")),
    /annotation could not be saved/);
  await flushAllSaves();
});
