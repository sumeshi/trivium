import assert from "node:assert/strict";
import { test } from "node:test";
import { setImmediate as settle } from "node:timers/promises";
import { get } from "svelte/store";
import type { Backend, UpdateFlagArgs, UpdateFlagResult } from "../backend.ts";
import type { FlagEntry, LoadProjectResponse, ProjectRow } from "../types.ts";
import { queueAnnotationWrite } from "../annotations/annotationWrites.ts";
import { errorMessage } from "../errors.ts";
import { normalizeRow } from "../table/state.ts";
import { createWorkspaceState } from "./state.ts";

const baseline: FlagEntry = { flag: "", memo: "Sender: <alice@example.org>", tags: ["review"], bookmarked: true };
function row(id = 2, entry = baseline): ProjectRow {
  return { row_index: id, cells: { c1: { truncated: false, length: Array.from(String(id)).length,  kind: "string", text: String(id) } }, ...entry };
}
function setup(id: string, entries = new Map([[2, { ...baseline }]]), tabName?: (id: string) => string) {
  const errors: string[] = [];
  const workspace = createWorkspaceState((message) => errors.push(message), tabName);
  const detail = { project: { meta: { id } } } as LoadProjectResponse;
  workspace.projectDetail.set(detail);
  workspace.currentProjectId.set(id);
  const gates: PromiseWithResolvers<void>[] = [];
  let revision = 0;
  workspace.backend.set({ updateFlag: (args: UpdateFlagArgs) => {
    const gate = Promise.withResolvers<void>();
    gates.push(gate);
    return queueAnnotationWrite(id, async () => {
      await gate.promise;
      const { projectId: _, rowIndex, ...patch } = args;
      const entry = { ...(entries.get(rowIndex) ?? baseline), ...patch };
      entries.set(rowIndex, entry);
      return { entry, revision: ++revision,
        changed: true, flaggedRecords: [...entries.values()].filter((entry) => Boolean(entry.flag)).length };
    });
  } } as Backend);
  workspace.registerLoadedPage(0, 0, [...entries].map(([id, entry]) => normalizeRow(row(id, entry))));
  const initialCount = [...entries.values()].filter((entry) => Boolean(entry.flag)).length;
  workspace.applyAnnotationCounts(initialCount, initialCount);
  return { workspace, entries, errors, gates };
}
function assertAnnotation(state: ReturnType<typeof setup>, flag: string, count: number) {
  const cached = get(state.workspace.rowsCache).get(2)!;
  assert.equal(cached.flag, flag);
  assert.equal(cached.memo, baseline.memo);
  assert.deepEqual(cached.tags, baseline.tags);
  assert.equal(cached.bookmarked, baseline.bookmarked);
  assert.equal(get(state.workspace.flaggedCount), count);
  assert.equal(get(state.workspace.filteredFlaggedCount), count);
}

for (const firstSucceeds of [true, false]) {
  for (const lastSucceeds of [true, false]) {
    test(`rapid flag saves reconcile confirmed values: first=${firstSucceeds}, last=${lastSucceeds}`, async () => {
      const state = setup(`flag-${firstSucceeds}-${lastSucceeds}`);
      const clicked = get(state.workspace.rowsCache).get(2)!;
      const first = state.workspace.setFlag(clicked, "safe");
      const last = state.workspace.setFlag(clicked, "critical");
      assertAnnotation(state, "critical", 1);
      if (firstSucceeds) state.gates[0].resolve(); else state.gates[0].reject(new Error("disk full"));
      await first;
      assertAnnotation(state, "critical", 1);
      if (lastSucceeds) state.gates[1].resolve(); else state.gates[1].reject(new Error("disk full"));
      await last;
      const expected = lastSucceeds ? "critical" : firstSucceeds ? "safe" : "";
      assert.equal(state.entries.get(2)?.flag, expected);
      assertAnnotation(state, expected, expected ? 1 : 0);
      assert.equal(state.errors.length, Number(!firstSucceeds) + Number(!lastSucceeds));
      for (const message of state.errors) assert.match(message, /Failed to save flag/);
      state.workspace.dispose();
    });
  }
}

test("row details reconcile bookmarks outside the page cache without changing a later target", async () => {
  const state = setup("detail");
  const { workspace, gates, entries } = state;
  const target = normalizeRow(row(8));
  workspace.openCell("detail", "c1", target);
  const open = get(workspace.expandedCell)!;
  const failed = workspace.saveAnnotation("detail", target, { bookmarked: false });
  assert.equal(open.row.bookmarked, false);
  gates[0].reject(new Error("disk full"));
  await assert.rejects(failed, /disk full/);
  assert.equal(get(workspace.expandedCell), open);
  assert.deepEqual(open.row, target);

  const saving = workspace.saveAnnotation("detail", target, { bookmarked: false });
  const read = workspace.prepareDetailRead("detail", "c1");
  assert.equal(read.open(row(8), { revision: 0 }), true);
  assert.equal(get(workspace.expandedCell)?.row.bookmarked, false, "pending bookmark overrides the saved value");
  workspace.openCell("detail", "c1", normalizeRow(row()));
  const late = workspace.prepareDetailRead("detail", "c1");
  gates[1].resolve();
  await saving;
  assert.deepEqual(entries.get(8), { ...baseline, bookmarked: false });
  assert.equal(late.open(row(8), { revision: 0 }), false);
  assert.equal(get(workspace.expandedCell)?.rowIndex, 2);
  assert.equal(get(workspace.expandedCell)?.row.bookmarked, true);
  assertAnnotation(state, "", 0);
  workspace.dispose();
});

test("a newer detail invalidates old table pages and refreshes once, including result membership", () => {
  const { workspace } = setup("external");
  workspace.observeAnnotations({ revision: 1 });
  workspace.applyAnnotationCounts(0, 0);
  workspace.appliedFilters.update(filters => ({ ...filters, bookmarkedOnly: true }));
  workspace.appliedResultStatus.set("ready");
  workspace.toggleRowSelection(2);
  const detail = workspace.prepareDetailRead("external", "c1");
  const external = row(2, { ...baseline, bookmarked: false, memo: "changed" });
  assert.ok(detail.open(external, { revision: 2 }));
  assert.equal(get(workspace.expandedCell)?.row.memo, "changed");
  assert.equal(workspace.annotationSnapshot().revision, 2);
  assert.ok(get(workspace.selectionNeedsValidation));
  assert.equal(get(workspace.rowsCache).size, 0);
  assert.equal(detail.open(row(), { revision: 1 }), false);
  assert.ok(detail.open(external, { revision: 2 }));
  const open = get(workspace.expandedCell)!;
  workspace.observeAnnotations({ revision: 3 });
  workspace.registerLoadedPage(0, 0, [normalizeRow({ ...row(), cells: {} })]);
  assert.equal(get(workspace.expandedCell), open);
  assert.equal(open.row.bookmarked, true);
  assert.equal(open.row.cells.c1.text, "2");
  assert.equal(get(workspace.annotationRefreshRequested), 1);
  workspace.prepareDetailRead("external", "c1").refresh({ revision: 4 }, { ...external, cells: {} });
  detail.refresh({ revision: 3 }, row());
  assert.equal(get(workspace.expandedCell), open);
  assert.equal(open.row.bookmarked, false);
  assert.equal(open.row.cells.c1.text, "2");
  assert.equal(get(workspace.annotationRefreshRequested), 2);
  workspace.dispose();
});

test("failed toggle-off restores a preceding successful flag, including counts", async () => {
  const state = setup("flag-toggle");
  const clicked = get(state.workspace.rowsCache).get(2)!;
  const first = state.workspace.setFlag(clicked, "safe");
  const last = state.workspace.setFlag(clicked, "safe");
  assertAnnotation(state, "", 0);
  state.gates[0].resolve(); await first;
  assertAnnotation(state, "", 0);
  state.gates[1].reject(new Error("read-only")); await last;
  assertAnnotation(state, "safe", 1);
  state.workspace.dispose();
});

for (const noteFirst of [true, false]) {
  for (const flagSucceeds of [true, false]) {
    for (const noteSucceeds of [true, false]) {
      test(`note/flag saves share confirmed fields: noteFirst=${noteFirst}, flag=${flagSucceeds}, note=${noteSucceeds}`, async () => {
        const state = setup(`note-${noteFirst}-${flagSucceeds}-${noteSucceeds}`);
        const clicked = get(state.workspace.rowsCache).get(2)!;
        const draft = { memo: "<CommandLine>whoami</CommandLine>", tags: ["changed"], bookmarked: false };
        const saveNote = () => state.workspace.saveAnnotation(get(state.workspace.currentProjectId)!, clicked, draft)
          .then(() => true, () => false);
        let note: Promise<boolean>, flag: Promise<void>;
        if (noteFirst) { note = saveNote(); flag = state.workspace.setFlag(clicked, "critical"); }
        else { flag = state.workspace.setFlag(clicked, "critical"); note = saveNote(); }
        assert.equal(get(state.workspace.rowsCache).get(2)?.memo, draft.memo);
        for (let index = 0; index < 2; index++) {
          const isNote = noteFirst ? index === 0 : index === 1;
          const success = isNote ? noteSucceeds : flagSucceeds;
          if (success) state.gates[index].resolve(); else state.gates[index].reject(new Error("save failed"));
          await settle();
        }
        await Promise.all([note!, flag!]);
        const cached = get(state.workspace.rowsCache).get(2)!;
        const persisted = state.entries.get(2)!;
        assert.equal(cached.flag, flagSucceeds ? "critical" : "");
        assert.equal(cached.memo, noteSucceeds ? draft.memo : baseline.memo);
        assert.deepEqual(cached.tags, noteSucceeds ? draft.tags : baseline.tags);
        assert.equal(cached.bookmarked, noteSucceeds ? draft.bookmarked : baseline.bookmarked);
        assert.equal(cached.memo, persisted.memo);
        assert.equal(cached.flag, persisted.flag);
        assert.equal(get(state.workspace.flaggedCount), flagSucceeds ? 1 : 0);
        assert.equal(get(state.workspace.filteredFlaggedCount), flagSucceeds ? 1 : 0);
        state.workspace.dispose();
      });
    }
  }
}

test("counts include other rows' pending flags while successes publish committed counts", async () => {
  const state = setup("flag-cross-row", new Map([[2, { ...baseline }], [3, { ...baseline }]]));
  const first = state.workspace.setFlag(get(state.workspace.rowsCache).get(2)!, "safe");
  const last = state.workspace.setFlag(get(state.workspace.rowsCache).get(3)!, "critical");
  assert.equal(get(state.workspace.flaggedCount), 2);
  state.gates[0].resolve(); await first;
  assert.equal(get(state.workspace.flaggedCount), 2);
  assert.equal(get(state.workspace.filteredFlaggedCount), 2);
  state.gates[1].reject(new Error("save failed")); await last;
  assert.equal(get(state.workspace.rowsCache).get(2)?.flag, "safe");
  assert.equal(get(state.workspace.rowsCache).get(3)?.flag, "");
  assert.equal(get(state.workspace.flaggedCount), 1);
  assert.equal(get(state.workspace.filteredFlaggedCount), 1);
  state.workspace.dispose();
});

test("save acknowledgments retain cached pages only when the local write accounts for the revision", async () => {
  for (const { revision, changed, keepCached, previousGeneration = "original" } of [
    { revision: 6, changed: true, keepCached: true },
    { revision: 6, changed: true, keepCached: false, previousGeneration: "replacement" },
    { revision: 6, changed: false, keepCached: false },
    { revision: 7, changed: true, keepCached: false },
  ]) {
    const { workspace } = setup("revision-after-save");
    const cached = normalizeRow(row());
    workspace.observeAnnotations({ revision: 5, generation: "original" });
    workspace.registerLoadedPage(0, 0, [cached]);
    const memo = changed ? "saved locally" : baseline.memo;
    workspace.backend.set({ ...get(workspace.backend)!,
      updateFlag: async () => ({ entry: { ...baseline, memo }, revision, changed, previousGeneration, generation: "saved", flaggedRecords: 0 }),
    });
    await workspace.saveAnnotation("revision-after-save", cached, { memo });
    assert.equal(get(workspace.loadedPages).has(0), keepCached, `revision ${revision}, changed ${changed}`);
    assert.equal(get(workspace.annotationRefreshRequested), keepCached ? 0 : 1);
    workspace.dispose();
  }
});

test("page publication retains pending flags, counts, and the confirmed rollback baseline", async () => {
  const state = setup("flag-page-pending");
  const first = state.workspace.setFlag(get(state.workspace.rowsCache).get(2)!, "safe");
  const last = state.workspace.setFlag(get(state.workspace.rowsCache).get(2)!, "critical");
  state.workspace.applyAnnotationCounts(0, 0);
  state.workspace.registerLoadedPage(0, 0, [normalizeRow(row())]);
  assertAnnotation(state, "critical", 1);
  state.gates[0].reject(new Error("save failed")); await first;
  state.gates[1].reject(new Error("save failed")); await last;
  assertAnnotation(state, "", 0);
  state.workspace.dispose();
});

test("a pending second flag edit does not count a row that left the same filter", async () => {
  const critical = { ...baseline, flag: "critical" };
  const { workspace, gates } = setup("flag-membership", new Map([[2, critical], [3, critical]]));
  workspace.appliedFilters.update(filters => ({ ...filters, flagFilter: "critical" }));
  workspace.resultToken.set("both");
  workspace.observeAnnotations({ revision: 0 });
  const clicked = get(workspace.rowsCache).get(2)!;
  const clear = workspace.setFlag(clicked, "critical");
  const safe = workspace.setFlag(clicked, "safe");
  gates[0].resolve();
  await clear;

  workspace.resultToken.set("remaining");
  workspace.registerLoadedPage(0, 0, [normalizeRow(row(3, critical))]);
  workspace.applyAnnotationCounts(1, 1);
  assert.equal(get(workspace.filteredFlaggedCount), 1);
  gates[1].resolve();
  await safe;
  assert.equal(get(workspace.filteredFlaggedCount), 1);
  assert.equal(get(workspace.flaggedCount), 2);
  assert.equal(get(workspace.annotationRefreshRequested), 1);
  workspace.dispose();
});

test("saving a note opened before a bulk edit cannot count a row outside the refreshed result", async () => {
  const id = "note-after-bulk";
  const { workspace, entries, gates } = setup(id);
  workspace.appliedFilters.update(filters => ({ ...filters, flagFilter: "none" }));
  workspace.observeAnnotations({ revision: 0 });
  const opened = get(workspace.rowsCache).get(2)!;
  entries.set(2, { ...baseline, flag: "critical" });
  workspace.observeAnnotations({ revision: 1 });
  workspace.resultToken.set("empty");
  workspace.applyAnnotationCounts(1, 0);

  const save = workspace.saveAnnotation(id, opened, { memo: "new note" });
  gates[0].resolve();
  await save;
  assert.equal(get(workspace.filteredFlaggedCount), 0);
  assert.equal(get(workspace.flaggedCount), 1);
  assert.equal(get(workspace.annotationRefreshRequested), 1);
  workspace.dispose();
});

test("a failed save after a filter change adjusts project counts without subtracting from new results", async () => {
  const state = setup("flag-scope-change");
  const save = state.workspace.setFlag(get(state.workspace.rowsCache).get(2)!, "critical");
  state.workspace.appliedFilters.set({ ...get(state.workspace.appliedFilters), search: "new scope" });
  state.workspace.applyAnnotationCounts(0, 0);
  assert.equal(get(state.workspace.flaggedCount), 1);
  assert.equal(get(state.workspace.filteredFlaggedCount), 0);
  state.gates[0].reject(new Error("save failed")); await save;
  assert.equal(get(state.workspace.flaggedCount), 0);
  assert.equal(get(state.workspace.filteredFlaggedCount), 0);
  state.workspace.dispose();
});

for (const success of [true, false]) {
  for (const change of ["dispose", "project", "reload"] as const) {
    test(`a late flag ${success ? "success" : "failure"} leaves ${change} state intact`, async () => {
      const id = `flag-late-${change}-${success}`;
      const state = setup(id, undefined, projectId => `origin.csv [${projectId}]`);
      get(state.workspace.projectDetail)!.project.meta.source_file_name = "origin.csv";
      const saving = state.workspace.setFlag(get(state.workspace.rowsCache).get(2)!, "critical");
      if (change === "dispose") state.workspace.dispose();
      else {
        state.workspace.invalidateViewRequests();
        if (change === "project") {
          state.workspace.projectDetail.set({ project: { meta: { id: "other" } } } as LoadProjectResponse);
          state.workspace.currentProjectId.set("other");
        }
        state.workspace.rowsCache.set(new Map([[2, normalizeRow(row(2, { ...baseline, flag: "suspicious" }))]]));
        state.workspace.flaggedCount.set(42);
      }
      if (success) state.gates[0].resolve(); else state.gates[0].reject(new Error("save failed"));
      await saving;
      if (change === "dispose") assert.equal(get(state.workspace.rowsCache).size, 0);
      else {
        assert.equal(get(state.workspace.rowsCache).get(2)?.flag, "suspicious");
        assert.equal(get(state.workspace.flaggedCount), 42);
      }
      assert.deepEqual(state.errors, success ? [] : [`Failed to save flag for origin.csv [${id}].`]);
      assert.equal(state.entries.get(2)?.flag, success ? "critical" : "");
      state.workspace.dispose();
    });
  }
}

test("settled annotation baselines are released so a later external annotation becomes the next baseline", async () => {
  const state = setup("flag-baseline-release");
  const first = state.workspace.setFlag(get(state.workspace.rowsCache).get(2)!, "safe");
  state.gates[0].resolve(); await first;
  const external = { ...baseline, flag: "suspicious" };
  state.workspace.registerLoadedPage(0, 0, [normalizeRow(row(2, external))]);
  const last = state.workspace.setFlag(get(state.workspace.rowsCache).get(2)!, "critical");
  state.gates[1].reject(new Error("save failed")); await last;
  assertAnnotation(state, "suspicious", 1);
  state.workspace.dispose();
});

test("pending tag edits replay over a fresh annotation baseline and roll back only their own changes", async () => {
  const state = setup("tag-delta-pending");
  const clicked = get(state.workspace.rowsCache).get(2)!;
  const add = ["draft", "draft"];
  const patch = { add_tags: add, remove_tags: ["review"] };
  const save = state.workspace.saveAnnotation("tag-delta-pending", clicked, patch);
  assert.deepEqual(get(state.workspace.rowsCache).get(2)?.tags, ["draft"]);
  add.push("not accepted");

  const background = { ...baseline, tags: ["review", "background"] };
  state.workspace.registerLoadedPage(0, 0, [normalizeRow(row(2, background))]);
  assert.deepEqual(get(state.workspace.rowsCache).get(2)?.tags, ["background", "draft"]);

  state.gates[0].reject(new Error("save failed"));
  await assert.rejects(save, /save failed/);
  assert.deepEqual(get(state.workspace.rowsCache).get(2)?.tags, ["review", "background"]);
  state.workspace.dispose();
});

test("recreating the same filter object preserves pending filtered counts without a refresh", async () => {
  const state = setup("flag-same-scope");
  const save = state.workspace.setFlag(get(state.workspace.rowsCache).get(2)!, "critical");
  state.workspace.appliedFilters.set(structuredClone(get(state.workspace.appliedFilters)));
  state.workspace.applyAnnotationCounts(0, 0);
  assert.equal(get(state.workspace.filteredFlaggedCount), 1);
  state.gates[0].resolve(); await save;
  assertAnnotation(state, "critical", 1);
  assert.equal(get(state.workspace.annotationRefreshRequested), 0);
  state.workspace.dispose();
});

for (const succeeds of [true, false]) {
  test(`a changed result containing the pending row has correct filtered counts after ${succeeds ? "success" : "failure"}`, async () => {
    const state = setup(`flag-new-included-${succeeds}`);
    const save = state.workspace.setFlag(get(state.workspace.rowsCache).get(2)!, "critical");
    state.workspace.appliedFilters.set({ ...get(state.workspace.appliedFilters), search: "2" });
    state.workspace.rowsCache.set(new Map());
    state.workspace.positionToRowIndex.set(new Map());
    // Production publishes fresh rows before reconciling committed counts.
    state.workspace.registerLoadedPage(0, 0, [normalizeRow(row())]);
    state.workspace.applyAnnotationCounts(0, 0);
    assertAnnotation(state, "critical", 1);
    if (succeeds) state.gates[0].resolve(); else state.gates[0].reject(new Error("save failed"));
    await save;
    assertAnnotation(state, succeeds ? "critical" : "", succeeds ? 1 : 0);
    assert.equal(get(state.workspace.annotationRefreshRequested), 0);
    state.workspace.dispose();
  });
}

for (const initialFlag of ["", "critical"]) {
  test(`a page counting a pending flag ${initialFlag ? "removal" : "addition"} before its save reply reconciles once`, async () => {
    const { workspace, gates } = setup(`flag-across-pages-${initialFlag}`, new Map([
      [2, { ...baseline, flag: initialFlag }], [3, { ...baseline, flag: "safe" }],
    ]));
    const before = initialFlag ? 2 : 1, after = initialFlag ? 1 : 2;
    workspace.observeAnnotations({ revision: 0 });
    workspace.applyAnnotationCounts(before, before);
    const saving = workspace.setFlag(get(workspace.rowsCache).get(2)!, "critical");
    workspace.applyAnnotationCounts(before, before);
    assert.equal(get(workspace.filteredFlaggedCount), after);
    workspace.observeAnnotations({ revision: 1 });
    workspace.registerLoadedPage(1, 250, [normalizeRow(row(250))]);
    workspace.applyAnnotationCounts(after, after);
    assert.equal(get(workspace.flaggedCount), after);
    assert.equal(get(workspace.filteredFlaggedCount), after);
    gates[0].resolve();
    await saving;
    assert.equal(get(workspace.flaggedCount), after);
    assert.equal(get(workspace.filteredFlaggedCount), after);
    assert.equal(get(workspace.annotationRefreshRequested), 1);
    workspace.dispose();
  });
}

for (const externalFlag of ["critical", ""]) {
  test(`fresh page becomes the rollback baseline after an external ${externalFlag || "clear"} while a note is pending`, async () => {
    const state = setup(`flag-external-${externalFlag || "clear"}`);
    const clicked = get(state.workspace.rowsCache).get(2)!;
    const flag = state.workspace.setFlag(clicked, "safe");
    const note = state.workspace.saveAnnotation(get(state.workspace.currentProjectId)!, clicked, { memo: "draft" })
      .then(() => true, () => false);
    state.gates[0].resolve(); await flag;
    const external = { ...baseline, flag: externalFlag, memo: "external note", tags: ["bulk"], bookmarked: false };
    state.entries.set(2, external);
    state.workspace.registerLoadedPage(0, 0, [normalizeRow(row(2, external))]);
    state.workspace.applyAnnotationCounts(externalFlag ? 1 : 0, externalFlag ? 1 : 0);
    assert.equal(get(state.workspace.rowsCache).get(2)?.memo, "draft");
    assert.equal(get(state.workspace.rowsCache).get(2)?.flag, externalFlag);
    assert.deepEqual(get(state.workspace.rowsCache).get(2)?.tags, ["bulk"]);
    state.gates[1].reject(new Error("save failed")); await note;
    const cached = get(state.workspace.rowsCache).get(2)!;
    assert.equal(cached.flag, externalFlag);
    assert.equal(cached.memo, external.memo);
    assert.deepEqual(cached.tags, external.tags);
    assert.equal(cached.bookmarked, false);
    assert.equal(get(state.workspace.flaggedCount), externalFlag ? 1 : 0);
    assert.equal(get(state.workspace.filteredFlaggedCount), externalFlag ? 1 : 0);
    state.workspace.dispose();
  });
}

for (const externalFlag of ["critical", ""]) {
  test(`a delayed revision-1 save cannot replace a newer revision-2 ${externalFlag || "clear"} page baseline`, async () => {
    const state = setup(`flag-delayed-revision-${externalFlag || "clear"}`);
    const oldReply = Promise.withResolvers<UpdateFlagResult>(), noteReply = Promise.withResolvers<UpdateFlagResult>();
    let calls = 0;
    state.workspace.backend.set({ ...get(state.workspace.backend)!,
      updateFlag: () => (++calls === 1 ? oldReply.promise : noteReply.promise) });
    const clicked = get(state.workspace.rowsCache).get(2)!;
    const saving = state.workspace.setFlag(clicked, "safe");
    const note = state.workspace.saveAnnotation(get(state.workspace.currentProjectId)!, clicked, { memo: "draft" })
      .then(() => true, () => false);
    // The first save committed Safe at revision 1, but its IPC reply is held.
    // A separate process then changes the persisted annotation at revision 2.
    const external = { ...baseline, flag: externalFlag, memo: "external revision 2" };
    state.entries.set(2, external);
    state.workspace.observeAnnotations({ revision: 2 });
    state.workspace.registerLoadedPage(0, 0, [normalizeRow(row(2, external))]);
    state.workspace.applyAnnotationCounts(externalFlag ? 1 : 0, externalFlag ? 1 : 0);
    oldReply.resolve({ entry: { ...baseline, flag: "safe" }, revision: 1, changed: true, flaggedRecords: 1 });
    await saving;
    assert.equal(get(state.workspace.rowsCache).get(2)?.flag, externalFlag);
    assert.equal(get(state.workspace.rowsCache).get(2)?.memo, "draft");
    assert.equal(get(state.workspace.flaggedCount), externalFlag ? 1 : 0);
    assert.equal(get(state.workspace.filteredFlaggedCount), externalFlag ? 1 : 0);
    noteReply.reject(new Error("disk full")); await note;
    assert.equal(get(state.workspace.rowsCache).get(2)?.flag, externalFlag);
    assert.equal(get(state.workspace.rowsCache).get(2)?.memo, external.memo);
    assert.equal(get(state.workspace.flaggedCount), externalFlag ? 1 : 0);
    assert.equal(get(state.workspace.filteredFlaggedCount), externalFlag ? 1 : 0);
    assert.equal(get(state.workspace.annotationRefreshRequested), 1);
    state.workspace.dispose();
  });
}

for (const kind of ["bookmark", "memo"] as const) {
  test(`a detached ${kind} save failure is reported by the workspace and rolled back for retry`, async () => {
    const state = setup(`detached-${kind}`);
    const projectId = get(state.workspace.currentProjectId)!;
    const clicked = get(state.workspace.rowsCache).get(2)!;
    const options = kind === "bookmark"
      ? { detachedFailure: (error: unknown) => errorMessage(error, "Failed to save bookmark."), isAttached: () => false }
      : { detachedFailure: () => "Failed to update note.", isAttached: () => false };
    const patch = kind === "bookmark" ? { bookmarked: false } : { memo: "draft note" };
    const first = state.workspace.saveAnnotation(projectId, clicked, patch, options);
    if (kind === "bookmark") assert.equal(get(state.workspace.rowsCache).get(2)?.bookmarked, false);
    else assert.equal(get(state.workspace.rowsCache).get(2)?.memo, "draft note");
    state.gates[0].reject(new Error("disk full"));
    assert.equal(await first, false);
    assert.deepEqual(state.errors, [kind === "bookmark" ? "disk full" : "Failed to update note."]);
    const rolledBack = get(state.workspace.rowsCache).get(2)!;
    assert.equal(rolledBack.bookmarked, baseline.bookmarked);
    assert.equal(rolledBack.memo, baseline.memo);
    assert.deepEqual(rolledBack.tags, baseline.tags);

    const retry = state.workspace.saveAnnotation(projectId, clicked, patch, options);
    state.gates[1].resolve();
    assert.equal(await retry, true);
    const persisted = state.entries.get(2)!;
    assert.equal(persisted.bookmarked, kind === "bookmark" ? false : baseline.bookmarked);
    assert.equal(persisted.memo, kind === "memo" ? "draft note" : baseline.memo);
    assert.deepEqual(state.errors, [kind === "bookmark" ? "disk full" : "Failed to update note."]);
    state.workspace.dispose();
  });
}
