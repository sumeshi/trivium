import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import type { Backend } from "../backend.ts";
import type { LoadViewStateResult, ViewState } from "../types.ts";
import { createWorkspaceController } from "./controller.ts";
import { createWorkspaceView } from "./view.ts";
import { restoreView } from "./viewStateMapping.ts";
import { normalizeRow } from "../table/state.ts";
import { ERROR_MESSAGES } from "../errors.ts";
import { flushAllSaves } from "./saveDrain.ts";
import type { SavedGroupPanel } from "../analysis/grouping.ts";
import { workspaceDetail } from "../../../tests/ui/projectFixture.ts";

const detail = (id: string) => workspaceDetail(id, 5199);

function saved(search = "restored"): ViewState {
  return { search, searchColumns: ["c1"], flagFilter: "critical", bookmarkedOnly: true,
    condition: { type: "group", id: "root", kind: "and", collapsed: false, children: [] },
    sortKey: "c1", sortDirection: "desc", hiddenColumns: [], columnWidths: { c1: 155 }, logicalRow: 2999 };
}
function setup(api: Partial<Backend> = {}, id = "view-test", groupPanel?: () => SavedGroupPanel) {
  const writes: ViewState[] = [], notices: string[] = [];
  const backend = { loadViewState: async () => ({ state: null, status: "missing", revision: "loaded" }),
    saveViewState: async ({ state }: { state: ViewState }) => { writes.push(state); return "saved"; }, ...api } as Backend;
  const workspace = createWorkspaceController();
  workspace.currentProjectId.set(id);
  const project = detail(id);
  workspace.projectDetail.set(project);
  workspace.columnWidths.initialize(project);
  workspace.columnWidths.apply({ c1: 155 });
  workspace.columnWidths.note.set(154);
  workspace.setHistoryProject(id);
  const view = createWorkspaceView(workspace, { backend, isReady: () => true,
    groupPanel,
    logicalRow: () => 2999, scrollLeft: () => 200,
    signature: () => "applied scope", notify: (message) => notices.push(message) });
  return { workspace, view, writes, notices, backend };
}

test("workspace snapshots capture owned controls/history/IDs and flush a stable state before disposal", async () => {
  const { workspace, view, writes } = setup();
  workspace.search.set("query");
  workspace.searchColumns.set(["c1"]);
  workspace.flagFilter.set("critical");
  workspace.bookmarkedOnly.set(true);
  workspace.sortKey.set("c1");
  workspace.sortDirection.set("desc");
  workspace.filterByValue("c1", "filter");
  workspace.recordAppliedCondition(4, get(workspace.conditionTree), 2999);
  workspace.rowSelection.set({ ids: new Set([2, 4567]) });
  workspace.columnOrder.set(['c1']);
  workspace.columnFormatPreferences.set({ c1: 'iso' });
  workspace.hiddenColumns.set(new Set(["c1"]));
  workspace.frozenThrough.set("");
  workspace.registerLoadedPage(0, 0, [normalizeRow({ row_index: 2,
    cells: { c1: { truncated: false, length: Array.from("never retain this row").length,  kind: "string", text: "never retain this row" } }, flag: "", memo: "", tags: [], bookmarked: false })]);
  const snapshot = view.snapshotSession("switch")!;
  workspace.appliedResultStatus.set("ready");
  workspace.toggleRowSelection(2);
  assert.deepEqual(get(workspace.rowSelection).ids, new Set([4567]));
  workspace.rememberOffset(1);
  workspace.search.set("later");
  workspace.dispose();
  await snapshot.saving;
  assert.equal(snapshot.view.search, "query");
  assert.equal(snapshot.view.logicalRow, 2999);
  assert.equal(snapshot.view.sortDirection, "desc");
  assert.deepEqual(snapshot.view.columnOrder, ['c1']);
  assert.deepEqual(snapshot.view.columnFormats, { c1: 'iso' });
  assert.deepEqual(snapshot.rowSelection.ids, new Set([2, 4567]));
  assert.equal(snapshot.history.index, 1);
  assert.equal(snapshot.history.entries[1].offset, 2999);
  assert.ok(!("rowsCache" in snapshot));
  assert.equal(snapshot.scrollLeft, 200);
  assert.equal(JSON.stringify(snapshot).includes("never retain this row"), false);
  assert.deepEqual(writes[0], {
    search: "query", searchColumns: ["c1"], flagFilter: "critical", bookmarkedOnly: true,
    condition: snapshot.view.condition, sortKey: "c1", sortDirection: "desc", hiddenColumns: ["c1"], frozenThrough: "",
    columnWidths: { c1: 155 }, noteColumnWidth: 154, columnOrder: ["c1"], columnFormats: { c1: "iso" }, logicalRow: 2999,
  });
  assert.equal((writes[0].condition!.children as unknown[]).length, 1);
  assert.equal(view.snapshotSession(), null);
});

test("a tab switch checks and saves a single serialization of its own snapshot", async t => {
  const { workspace, view, writes } = setup();
  view.markRestored(null);
  const stringify = t.mock.method(JSON, "stringify");
  for (const search of ["", "edited"]) {
    workspace.search.set(search);
    const session = view.snapshotSession("switch")!;
    assert.equal(session.canReload, search === "");
    assert.ok(session.saving);
    await session.saving;
    assert.equal(stringify.mock.calls.filter(({ arguments: [state] }) => state === session.view).length, 1);
  }
  assert.deepEqual(writes.map(state => state.search), ["edited"]);
  workspace.dispose();
});

test("saved views restore only edited widths over the project's defaults", () => {
  const { workspace, view } = setup();
  const widths = workspace.columnWidths;
  const project = { columns: ["c1", "c2"], column_max_chars: { c1: 20, c2: 30 } };
  widths.initialize(project);
  const defaults = get(widths);
  assert.deepEqual(view.buildViewState().columnWidths, {});
  widths.resize([["c2", 420]]);
  const state = view.buildViewState();
  assert.deepEqual(state.columnWidths, { c2: 420 });
  widths.initialize(project);
  view.restoreControls(restoreView(state, project.columns));
  assert.equal(get(widths).get("c1"), defaults.get("c1"));
  assert.equal(get(widths).get("c2"), 420);
  widths.resize([["c2", defaults.get("c2")!]]);
  assert.deepEqual(view.buildViewState().columnWidths, {});
  workspace.dispose();
});

test("tab and disk views keep the preset join order when a search column is unchecked", async () => {
  const { workspace, view, backend, writes } = setup();
  const project = { ...detail("view-test"), columns: ["to", "c1", "from"] };
  workspace.projectDetail.set(project);
  const scope = workspace.searchColumns;
  scope.restore({ searchColumns: ["from"] });
  assert.equal(view.buildViewState().searchJoinOrder, undefined);
  scope.restore({ searchColumns: ["from"], searchJoinOrder: ["from"] });
  scope.restore(view.buildViewState());
  scope.update(columns => [...columns, "to"]);
  assert.deepEqual(get(scope), ["from", "to"]);

  scope.restore({ searchColumns: ["from", "to"] });
  scope.update(() => ["to"]);
  const session = view.snapshotSession()!;
  await view.flushPersist("view-test");
  backend.loadViewState = async () => ({ state: writes[0], status: "ok", revision: "saved" });
  for (const tab of [session, null]) {
    scope.set([]);
    const state = (await view.loadSavedView(project, tab, () => true))!.saved!;
    scope.restore(state);
    assert.deepEqual(get(scope), ["to"]);
    scope.update(columns => [...columns, "from"]);
    assert.deepEqual(get(scope), ["from", "to"]);
  }
  workspace.dispose();
});

test("All data columns persists a reset even when every preset column is already unchecked", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { workspace, view, writes } = setup();
  workspace.projectDetail.set({ ...detail("view-test"), columns: ["c1", "c2"] });
  const scope = workspace.searchColumns;
  scope.restore({ searchColumns: ["c2", "c1"] });
  scope.update(() => []);
  await view.flushPersist("view-test");
  assert.deepEqual(writes[0].searchJoinOrder, ["c2", "c1"]);
  view.watch();
  scope.set([]);
  t.mock.timers.tick(250);
  await Promise.resolve(); await Promise.resolve();
  assert.equal(writes[1].searchJoinOrder, undefined);
  workspace.dispose();
});

test("removing the last group level keeps the time column and sort preferences", async () => {
  const panel = { open: false, columns: [], granularities: {}, filter: null,
    timeColumn: "c1", sortBy: "name", sortDirection: "asc" } satisfies SavedGroupPanel;
  const { view, workspace, writes } = setup({}, "no-levels", () => panel);
  assert.deepEqual(view.snapshotSession()?.view.groupPanel, panel);
  await view.flushPersist("no-levels");
  assert.deepEqual(writes[0].groupPanel, panel);
  workspace.dispose();
});

test("closed-tab group settings and exact ownership round-trip with the saved view", async () => {
  const source = setup({}, "group-view", () => ({ open: true, columns: ["c1"], granularities: { stale: "year" },
    sortBy: "name", sortDirection: "asc", filter: source.workspace.snapshotGroupFilter() }));
  source.workspace.filterByValue("c1", "independent");
  const manual = get(source.workspace.conditionPayload);
  source.workspace.filterByGroupPath(["c1"], [{ label: "1", valueKind: "string", quoted: true }]);
  const ownership = source.workspace.snapshotGroupFilter()!;
  const grouped = get(source.workspace.conditionPayload);
  const session = source.view.snapshotSession()!;
  const saving = source.view.flushPersist("group-view");
  get(source.workspace.conditionTree).children.length = 0;
  await saving;
  source.workspace.dispose();
  const wire: ViewState = JSON.parse(JSON.stringify(source.writes[0]));
  assert.deepEqual(session.view.condition, wire.condition);
  assert.deepEqual(wire.groupPanel, { open: true, columns: ["c1"], granularities: {},
    sortBy: "name", sortDirection: "asc", filter: { ids: ownership.ids, selection: ownership.selection } });
  assert.deepEqual(session.view.groupPanel, wire.groupPanel);

  const reopened = setup({ loadViewState: async () => ({ status: "ok", revision: "loaded", state: wire }) }, "group-view");
  const restored = (await reopened.view.loadSavedView(detail("group-view"), null, () => true))?.saved;
  assert.ok(restored?.groupPanel);
  reopened.workspace.restoreViewConditions(restored.condition);
  reopened.workspace.restoreGroupFilter(restored.groupPanel.filter);
  assert.deepEqual(get(reopened.workspace.conditionPayload), grouped);
  assert.deepEqual(get(reopened.workspace.groupRuleIds), ownership.ids);
  assert.equal(get(reopened.workspace.groupSelection)?.path[0].valueKind, "string");
  assert.equal(get(reopened.workspace.groupSelection)?.path[0].quoted, true);
  reopened.workspace.clearGroupFilter();
  assert.deepEqual(get(reopened.workspace.conditionPayload), manual);
  reopened.workspace.dispose();
});

test("tab and disk restores retain only the live range alongside a period restored from history", async () => {
  for (const source of ["timeline", "time-analysis"]) {
    const original = setup();
    const { workspace, view } = original;
    workspace.filterByRange("c1", "2026-01-01", "2026-01-31", source);
    workspace.conditionTree.set(structuredClone(get(workspace.conditionTree)));
    const history = get(workspace.conditionPayload);
    for (const live of [false, true]) {
      if (live) workspace.filterByRange("c1", "2026-01-10", "2026-01-15", source);
      const session = view.snapshotSession()!;
      await view.flushPersist("view-test");
      const wire = JSON.parse(JSON.stringify(original.writes.at(-1)));
      assert.deepEqual(session.view, wire);
      for (const tab of [session, null]) {
        const reopened = setup({ loadViewState: async () => ({ status: "ok", revision: "loaded", state: wire }) });
        const state = (await reopened.view.loadSavedView(detail("view-test"), tab, () => true))?.saved;
        assert.ok(state);
        reopened.workspace.restoreViewConditions(state.condition);
        assert.deepEqual(get(reopened.workspace.conditionPayload), get(workspace.conditionPayload));
        const period = reopened.workspace.activePeriod(source);
        assert.deepEqual(period, workspace.activePeriod(source));
        if (source === "timeline") reopened.workspace.clearTimelineRange();
        else if (period) reopened.workspace.removeNode(period.id);
        assert.deepEqual(get(reopened.workspace.conditionPayload), history);
        reopened.workspace.dispose();
      }
    }
    workspace.dispose();
  }
});

test("session restores bypass disk while preserving read-only view protection", async () => {
  let loads = 0;
  const { workspace, view, writes } = setup({ loadViewState: async () => { loads += 1; throw new Error("must not load"); } });
  const snapshot = view.snapshotSession()!;
  snapshot.view = saved("tab state");
  snapshot.writable = false;
  const result = (await view.loadSavedView(detail("view-test"), snapshot, () => true))?.saved;
  assert.equal(result?.search, "tab state");
  assert.equal(result?.logicalRow, 2999);
  assert.equal(loads, 0);
  await view.flushPersist("view-test");
  assert.deepEqual(writes, []);
  assert.equal(view.snapshotSession()?.writable, false);
  workspace.dispose();
});

test("a tab cannot restore rules for missing columns through Back or Forward", async () => {
  const { workspace, view, notices } = setup();
  const current = detail("view-test");
  const original = { ...current, columns: ["c1", "removed"] };
  workspace.projectDetail.set(original);
  const record = () => workspace.recordAppliedCondition(0, get(workspace.conditionTree), 0);
  workspace.filterByValue("c1", "previous");
  record();
  const previous = get(workspace.conditionTree);
  workspace.filterByValue("removed", "before");
  record();
  workspace.removeNode(get(workspace.conditionTree).children.at(-1)!.id);
  workspace.patchCondition(previous.children[0].id, { value: "current" });
  record();
  workspace.filterByValue("removed", "after");
  record();
  const stale = view.snapshotSession()!;
  workspace.goBack();
  workspace.restoreViewConditions(get(workspace.historyRestore)!.tree);
  const tab = view.snapshotSession()!;
  assert.equal((await view.loadSavedView(original, tab, () => true))?.session?.history, tab.history);

  const restored = (await view.loadSavedView(current, tab, () => true))!;
  assert.deepEqual(restored.saved?.condition, tab.view.condition);
  workspace.restoreHistory(restored.session!.history);
  assert.equal(get(workspace.canGoForward), false);
  workspace.goBack();
  assert.deepEqual(get(workspace.historyRestore)?.tree, previous);
  assert.equal(view.canFlush("view-test"), true);
  assert.match(notices[0], /history/);

  assert.deepEqual(await view.loadSavedView(current, stale, () => true), { saved: null, session: null });
  assert.equal(view.canFlush("view-test"), false);
  workspace.dispose();
});

test("Reload only replaces a clean tab when a different saved revision can be read", async () => {
  const id = "reload";
  let disk: LoadViewStateResult = { status: "ok", revision: "one", state: saved() };
  const gate = Promise.withResolvers<string>();
  const { workspace, view } = setup({ loadViewState: async () => disk, saveViewState: () => gate.promise }, id);
  await view.loadSavedView(detail(id), null, () => true);
  workspace.search.set("restored");
  view.markRestored(null);
  workspace.rowSelection.set({ ids: new Set([42]) });
  const reload = () => view.loadSavedView(detail(id), view.snapshotSession()!, () => true, true);
  assert.deepEqual((await reload())?.session?.rowSelection.ids, new Set([42]));
  disk = { status: "ok", revision: "external", state: saved("external") };
  workspace.search.set("local");
  assert.equal((await reload())?.saved?.search, "local", "a pending debounce protects edits");
  const saving = view.flushPersist(id);
  const pending = reload();
  gate.resolve("two");
  await saving;
  assert.equal((await pending)?.saved?.search, "local", "a save in flight also protects edits");
  const replacement = await reload();
  assert.equal(replacement?.session, null);
  assert.equal(replacement?.saved?.search, "external");
  workspace.search.set("external");
  view.markRestored(null);
  disk = { status: "unreadable", revision: "bad", state: null };
  assert.equal((await reload())?.saved?.search, "external");
  assert.equal(view.snapshotSession()?.writable, false);
  disk = { status: "ok", revision: "external", state: saved("external") };
  assert.deepEqual((await reload())?.session?.rowSelection.ids, new Set([42]));
  assert.equal(view.snapshotSession()?.writable, true);
  disk = { status: "missing", revision: "missing", state: null };
  assert.deepEqual(await reload(), { saved: null, session: null });
  assert.equal(view.snapshotSession()?.writable, true);
  workspace.dispose();
});

test("read-only sessions preserve local edits on Reload", async () => {
  const { workspace, view, writes, notices } = setup({
    loadViewState: async () => ({ state: saved(), status: "ok", revision: "loaded" }),
  });
  const project = { ...detail("view-test"), read_only: true };
  assert.equal((await view.loadSavedView(project, null, () => true))?.saved?.search, "restored");
  view.markRestored(null);
  assert.equal(view.snapshotSession()?.canReload, true);
  workspace.search.set("temporary search");
  const session = view.snapshotSession()!;
  assert.equal(session.writable, false);
  assert.equal(session.canReload, false);
  assert.equal((await view.loadSavedView(detail("view-test"), session, () => true, true))?.saved?.search, "temporary search");
  await view.flushPersist("view-test", "close");
  assert.deepEqual(writes, []);
  assert.equal(notices.length, 1);
  assert.match(notices[0], /read-only/);
  assert.equal(view.snapshotSession()?.canReload, false);

  assert.equal((await view.loadSavedView(detail("view-test"), null, () => true))?.saved?.search, "restored");
  view.markRestored(null);
  assert.equal(view.snapshotSession()?.canReload, true);
  workspace.search.set("persistent search");
  await view.flushPersist("view-test", "close");
  assert.equal(writes.length, 1);
  workspace.dispose();
});

test("a transient view read can be retried without making the fallback writable", async () => {
  let loads = 0;
  const id = "retry-view-read";
  const loadViewState = async (): Promise<LoadViewStateResult> => {
    if (++loads === 1) throw new Error("Temporary read error");
    return { status: "ok", revision: "loaded", state: saved() };
  };
  const original = setup({ loadViewState }, id);
  assert.equal((await original.view.loadSavedView(detail(id), null, () => true))?.saved, null);
  original.view.markRestored(null);
  const fallback = original.view.snapshotSession()!;
  assert.equal(fallback.writable, false);
  assert.equal(fallback.canReload, true);
  original.workspace.dispose();

  const reopened = setup({ loadViewState }, id);
  await reopened.view.loadSavedView(detail(id), fallback, () => true);
  assert.equal(loads, 1, "switching tabs retains the existing fallback");
  assert.equal(reopened.view.snapshotSession()?.canReload, true);
  await reopened.view.flushPersist(id);
  assert.deepEqual(reopened.writes, []);

  const restored = (await reopened.view.loadSavedView(detail(id), fallback, () => true, true))?.saved;
  assert.equal(restored?.search, "restored");
  assert.equal(loads, 2);
  assert.equal(reopened.view.snapshotSession()?.writable, true);
  reopened.workspace.dispose();
});

test("unreadable or invalid saved views are never replaced by default settings", async () => {
  for (const result of [
    { status: "unreadable", revision: "loaded", state: null },
    { status: "ok", revision: "loaded", state: { ...saved(), condition: { bad: true } } },
  ] satisfies LoadViewStateResult[]) {
    const { workspace, view, writes, notices } = setup({ loadViewState: async () => result });
    await view.loadSavedView(detail("view-test"), null, () => true);
    await view.flushPersist("view-test");
    assert.deepEqual(writes, []);
    assert.equal(view.snapshotSession()?.writable, false);
    assert.match(notices.join(" "), /will not overwrite/);
    workspace.dispose();
  }
});

test("unsupported saved settings survive idle saves, close flushes and tab restoration", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const unsupported: Partial<ViewState>[] = [
    { searchColumns: ["removed"] },
    { searchJoinOrder: ["removed", "c1"] },
    { flagFilter: "future-value" as never },
    { sortKey: "removed" },
    { sortDirection: "natural" as never },
    { frozenThrough: "removed" },
    { hiddenColumns: ["removed"] },
    { columnOrder: ["removed", "c1"] },
    { columnFormats: { c1: "future-format" } },
    { columnWidths: { removed: 200 } },
    { columnWidths: { c1: -10 } },
    { noteColumnWidth: -10 },
  ];
  for (const [index, fields] of unsupported.entries()) {
    const id = `unsupported-view-${index}`, stored = { ...saved(), ...fields };
    const original = JSON.stringify(stored);
    const state = setup({ loadViewState: async () => ({ state: stored, status: "ok", revision: "loaded" }) }, id);
    state.view.watch();
    const restored = (await state.view.loadSavedView(detail(id), null, () => true))?.saved;
    assert.equal(restored, null);
    state.workspace.search.set("a temporary session query");
    state.view.schedulePersist();
    t.mock.timers.tick(1000);
    await Promise.resolve(); await Promise.resolve();
    await state.view.flushPersist(id, "close");
    assert.deepEqual(state.writes, [], "neither autosave nor the final close flush may replace unsupported data");
    assert.equal(JSON.stringify(stored), original);
    assert.match(state.notices.join(" "), /not overwrite|without overwriting/);
    const snapshot = state.view.snapshotSession()!;
    assert.equal(snapshot.writable, false);
    state.workspace.dispose();

    const next = setup({ loadViewState: async () => assert.fail("a retained tab uses its session") }, id);
    await next.view.loadSavedView(detail(id), snapshot, () => true);
    await next.view.flushPersist(id);
    assert.equal(next.view.snapshotSession()?.writable, false, "a sanitized tab snapshot must retain the original file's protection");
    assert.deepEqual(next.writes, []);
    next.workspace.dispose();
  }
});

test("protecting unsupported view settings still allows annotations to be saved", async () => {
  const annotations: string[] = [];
  const id = "unsupported-view-with-annotations";
  const state = setup({
    loadViewState: async () => ({ state: { ...saved(), flagFilter: "future-value" as never }, status: "ok", revision: "loaded" }),
    updateFlag: async args => {
      annotations.push(String(args.memo));
      return { entry: { flag: "", memo: args.memo ?? null, tags: [], bookmarked: false }, revision: 1, changed: true, flaggedRecords: 0 };
    },
  }, id);
  state.workspace.backend.set(state.backend);
  await state.view.loadSavedView(detail(id), null, () => true);
  const row = normalizeRow({ row_index: 2, cells: { c1: { truncated: false, length: Array.from("evidence").length,  kind: "string", text: "evidence" } },
    flag: "", memo: "", tags: [], bookmarked: false });
  state.workspace.registerLoadedPage(0, 0, [row]);
  assert.equal(await state.workspace.saveAnnotation(id, row, { memo: "finding" }), true);
  await state.view.flushPersist(id);
  assert.deepEqual(annotations, ["finding"]);
  assert.deepEqual(state.writes, []);
  state.workspace.dispose();
});

test("a late view restore cannot revive a disposed case or publish warnings into its replacement", async () => {
  const gate = Promise.withResolvers<LoadViewStateResult>();
  const a = setup({ loadViewState: () => gate.promise }, "old-view");
  const restoring = a.view.loadSavedView(detail("old-view"), null, () => true);
  await Promise.resolve(); await Promise.resolve();
  a.workspace.dispose();
  const b = setup({}, "new-view");
  gate.resolve({ state: saved("old"), status: "unreadable", revision: "loaded" });
  assert.equal(await restoring, undefined);
  assert.deepEqual(a.notices, []);
  assert.deepEqual(b.notices, []);
  assert.equal(b.view.snapshotSession()?.projectId, "new-view");
  assert.equal(b.view.snapshotSession()?.view.search, "");
  b.workspace.dispose();
});

test("scroll and control changes save one latest view after idle and unsubscribe on disposal", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { workspace, view, writes } = setup();
  view.watch();
  view.watch();
  workspace.scrollTop.set(32);
  workspace.search.set("first");
  t.mock.timers.tick(200);
  assert.equal(writes.length, 0);
  workspace.scrollTop.set(160);
  workspace.search.set("latest");
  t.mock.timers.tick(249);
  workspace.scrollLeft.set(200);
  assert.equal(writes.length, 0);
  t.mock.timers.tick(1);
  await Promise.resolve(); await Promise.resolve();
  assert.equal(writes.length, 1, "horizontal scrolling must not postpone a pending save");
  assert.equal(writes[0].search, "latest");
  workspace.scrollLeft.set(400);
  workspace.dispose();
  t.mock.timers.tick(1000);
  await Promise.resolve(); await Promise.resolve();
  assert.equal(writes.length, 1);
});

test("idle changes during a slow view save write only the latest state with the new revision", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const first = Promise.withResolvers<string>();
  const writes: string[][] = [];
  const { workspace, view } = setup({ saveViewState: async ({ state, expectedRevision }) => {
    writes.push([state.search, expectedRevision]);
    return writes.length === 1 ? first.promise : "saved";
  } });
  view.watch();
  for (const search of ["first", "intermediate", "latest"]) {
    workspace.search.set(search);
    t.mock.timers.tick(250);
  }
  first.resolve("first revision");
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(writes, [["first", "missing"], ["latest", "first revision"]]);
  workspace.dispose();
});

test("strict close waits for identical saves and preserves a revert queued during another write", async () => {
  const id = "pending-view";
  const writes: string[] = [];
  const held = Promise.withResolvers<void>();
  const { workspace, view } = setup({ saveViewState: async ({ state }) => {
    writes.push(state.search);
    await held.promise;
    return "saved";
  } }, id);
  view.markRestored(null);
  workspace.search.set("in flight");
  const idle = view.flushPersist(id);
  let closed = false;
  const close = view.flushPersist(id, "close").then(() => { closed = true; });
  workspace.search.set("");
  const reverted = view.flushPersist(id, "close");
  await Promise.resolve(); await Promise.resolve();
  assert.equal(closed, false);
  assert.deepEqual(writes, ["in flight"]);
  held.resolve();
  await Promise.all([idle, close, reverted]);
  assert.deepEqual(writes, ["in flight", ""]);
  workspace.dispose();
});

test("a tab switch during Back keeps the history row instead of the outgoing viewport", () => {
  const { workspace, view } = setup();
  const height = get(workspace.rowHeight);
  const body = { isConnected: true, scrollTop: 34 * height, clientHeight: 320 };
  workspace.bodyScrollEl.set(body as HTMLDivElement);
  workspace.totalFilteredRows.set(5199);
  workspace.appliedResultStatus.set("ready");
  view.watch();
  const restore = { resetScroll: false, restoredRow: 2999 };
  workspace.pendingFilters.set(restore);
  const pending = view.snapshotSession()!;
  assert.equal(pending.view.logicalRow, 2999);
  assert.equal(pending.scrollLeft, 200);
  assert.equal(pending.viewport, undefined);

  workspace.pendingFilters.set(null);
  workspace.appliedResultStatus.set("pending");
  assert.equal(view.snapshotSession()?.viewport, undefined);
  workspace.appliedResultStatus.set("ready");
  body.scrollTop = 2999 * height + 5;
  assert.deepEqual(view.snapshotSession()?.viewport, {
    top: body.scrollTop, height: body.clientHeight, rowHeight: height, totalRows: 5199,
  });
  workspace.pendingFilters.set(restore);
  body.isConnected = false;
  assert.equal(view.snapshotSession()?.viewport, undefined, "teardown cannot revive a capture before Back");
  workspace.dispose();
});

test("tab teardown preserves the last live viewport ahead of its published stores", async () => {
  const workspace = createWorkspaceController(), writes: ViewState[] = [];
  workspace.currentProjectId.set("detach");
  workspace.projectDetail.set(detail("detach"));
  workspace.totalFilteredRows.set(5199);
  workspace.scrollTop.set(32);
  workspace.scrollLeft.set(10);
  const body = { isConnected: true, scrollTop: 320, scrollLeft: 200 };
  workspace.bodyScrollEl.set(body as HTMLDivElement);
  let signature = "first";
  const view = createWorkspaceView(workspace, {
    backend: { saveViewState: async ({ state }: { state: ViewState }) => { writes.push(state); return "saved"; } } as unknown as Backend,
    isReady: () => true, signature: () => signature,
    logicalRow: () => Math.floor((body.isConnected ? body.scrollTop : get(workspace.scrollTop)) / 32),
    scrollLeft: () => body.isConnected ? body.scrollLeft : get(workspace.scrollLeft), notify: () => {},
  });
  view.watch();
  view.captureViewport();
  body.isConnected = false;
  body.scrollTop = body.scrollLeft = 0;
  workspace.bodyScrollEl.set(null);
  const detached = view.snapshotSession()!;
  assert.equal(detached.view.logicalRow, 10);
  assert.equal(detached.scrollLeft, 200);
  assert.equal(detached.history.entries[detached.history.index].offset, 10);
  await view.flushPersist("detach");
  assert.equal(writes[0].logicalRow, 10, "the teardown save must agree with the retained tab");
  body.isConnected = true;
  body.scrollTop = 640;
  body.scrollLeft = 350;
  workspace.bodyScrollEl.set(body as HTMLDivElement);
  workspace.scrollTop.set(640);
  workspace.scrollLeft.set(350);
  body.isConnected = false;
  body.scrollTop = body.scrollLeft = 0;
  workspace.bodyScrollEl.set(null);
  const afterImport = view.snapshotSession()!;
  assert.equal(afterImport.view.logicalRow, 20, "scrolling after an earlier import capture must use its newer published position");
  assert.equal(afterImport.scrollLeft, 350);
  await view.flushPersist("detach");
  assert.equal(writes[1].logicalRow, 20);
  signature = "different query";
  workspace.scrollTop.set(0);
  assert.equal(view.snapshotSession()?.view.logicalRow, 0, "a new result scope must not reuse the previous viewport");
  workspace.dispose();
});

test("pausing closes the debounce window while a strict close flush saves the latest view", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { workspace, view, writes } = setup({}, "close-paused-view");
  view.watch();
  workspace.search.set("queued before close");
  view.suspendPersistence(true);
  workspace.search.set("latest accepted state");
  t.mock.timers.tick(1000);
  await Promise.resolve(); await Promise.resolve();
  assert.equal(writes.length, 0);
  await view.flushPersist("close-paused-view", "close");
  assert.equal(writes.length, 1);
  assert.equal(writes[0].search, "latest accepted state");
  workspace.search.set("after keep open");
  view.suspendPersistence(false);
  view.schedulePersist();
  t.mock.timers.tick(250);
  await Promise.resolve(); await Promise.resolve();
  assert.equal(writes.length, 2);
  assert.equal(writes[1].search, "after keep open");
  workspace.dispose();
});

test("an incomplete query keeps the saved revision without blocking close or later edits", async () => {
  const id = "incomplete-query";
  const attempts: string[] = [];
  const { workspace, view, notices } = setup({ saveViewState: async ({ state, expectedRevision }) => {
    attempts.push(state.search);
    if (state.search.endsWith("|")) throw { rejection: "Invalid search query" };
    assert.equal(expectedRevision, "missing");
    return "saved";
  } }, id);
  view.markRestored(null);
  workspace.search.set("login |");
  await view.flushPersist(id);
  await view.flushPersist(id, "close");
  await flushAllSaves();
  assert.deepEqual(notices, ["Invalid search query"]);
  assert.equal(view.snapshotSession()?.canReload, false);
  workspace.search.set("");
  await view.flushPersist(id);
  assert.equal(view.snapshotSession()?.canReload, true, "undoing a rejected edit restores the saved baseline");
  workspace.search.set("login | logout");
  await view.flushPersist(id, "close");
  assert.deepEqual(attempts, ["login |", "login | logout"]);
  assert.equal(view.snapshotSession()?.canReload, true);
  workspace.dispose();
});

test("a busy storage queue leaves the same view eligible for retry without recording a failed write", async () => {
  const id = "busy-view";
  const attempts: string[] = [];
  const { workspace, view } = setup({ saveViewState: async ({ state }) => {
    attempts.push(state.search);
    if (attempts.length === 1) throw { rejection: ERROR_MESSAGES.storageQueueFull };
    return "saved";
  } }, id);
  workspace.search.set("login");
  await assert.rejects(view.flushPersist(id, "close"), { rejection: ERROR_MESSAGES.storageQueueFull });
  await flushAllSaves();
  await view.flushPersist(id, "close");
  assert.deepEqual(attempts, ["login", "login"]);
  workspace.dispose();
});

test("a pending autosave and its final flush share one failure notice unless close owns the warning", async () => {
  for (const switching of [true, false]) {
    const id = switching ? "switching" : "closing";
    const gate = Promise.withResolvers<void>();
    let writes = 0;
    const { workspace, view, notices } = setup({ saveViewState: async () => {
      writes++;
      await gate.promise;
      throw Error("Storage offline");
    } }, id);
    const autosave = view.flushPersist(id);
    const final = switching ? view.snapshotSession("switch")!.saving! : view.flushPersist(id, "close");
    if (switching) workspace.dispose();
    gate.resolve();
    await assert.rejects(final, /Storage offline/);
    await autosave;
    await assert.rejects(flushAllSaves(), /save or export failed/);
    assert.equal(writes, 1);
    assert.deepEqual(notices, switching ? ["Storage offline"] : []);
    if (!switching) workspace.dispose();
  }
});

test("a strict close retries failed changes but accepts a revert to the last confirmed view", async () => {
  let fail = true;
  const writes: ViewState[] = [];
  const { workspace, view, notices } = setup({ saveViewState: async ({ state }) => {
    if (fail) throw new Error("view storage failed");
    writes.push(state);
    return "saved";
  } }, "strict-close-view");
  view.markRestored(null);
  workspace.search.set("unsaved");
  await assert.rejects(view.flushPersist("strict-close-view", "close"), /view storage failed/);
  await flushAllSaves().catch(() => {});
  assert.equal(view.snapshotSession()?.canReload, false);
  assert.deepEqual(notices, [], "the close coordinator owns the persistent failure dialog");
  workspace.search.set("");
  await view.flushPersist("strict-close-view", "close");
  assert.equal(writes.length, 0);
  workspace.search.set("unsaved");
  fail = false;
  await view.flushPersist("strict-close-view", "close");
  workspace.search.set("reviewed latest");
  await view.flushPersist("strict-close-view", "close");
  assert.deepEqual(writes.map(state => state.search), ["unsaved", "reviewed latest"]);
  workspace.dispose();
});

test("queued view saves advance the same writer and keep conflicting edits local until the tab is reopened", async () => {
  const attempts: string[] = [];
  const gate = Promise.withResolvers<string>();
  let revision = "first";
  const id = "shared-view";
  const { workspace, view, notices } = setup({
    loadViewState: async () => ({ revision, state: saved(), status: "ok" }),
    saveViewState: async ({ expectedRevision }) => {
      attempts.push(expectedRevision);
      if (attempts.length === 1) return gate.promise;
      return expectedRevision === revision ? "updated" : null;
    },
  }, id);
  await view.loadSavedView(detail(id), null, () => true);
  view.markRestored(null);
  workspace.search.set("in flight");
  const first = view.flushPersist(id);
  workspace.search.set("queued");
  const second = view.flushPersist(id);
  workspace.search.set("later");
  const third = view.flushPersist(id, "close");
  revision = "external";
  gate.resolve("second");
  await Promise.all([first, second, third, flushAllSaves()]);
  assert.deepEqual(attempts, ["first", "second"]);
  assert.equal(notices.length, 1);
  assert.match(notices[0], /changed elsewhere/);
  const session = view.snapshotSession()!;
  assert.equal(session.writable, false);
  assert.equal(session.canReload, false);
  const conflict = await view.loadSavedView(detail(id), session, () => true, true);
  assert.equal(conflict?.saved?.search, "later");
  await view.loadSavedView(detail(id), null, () => true);
  await view.flushPersist(id);
  assert.deepEqual(attempts, ["first", "second", "external"]);
  workspace.dispose();
});

test("a restored tab inherits the final teardown revision without advancing the previous snapshot", async () => {
  const id = "copied-view";
  const gate = Promise.withResolvers<string>();
  const original = setup({
    loadViewState: async () => ({ revision: "first", state: null, status: "missing" }),
    saveViewState: async () => gate.promise,
  }, id);
  await original.view.loadSavedView(detail(id), null, () => true);
  const tab = original.view.snapshotSession()!;
  const saving = original.view.flushPersist(id);
  original.workspace.dispose();
  const attempts: string[] = [];
  const resumed = setup({ saveViewState: async ({ expectedRevision }) => {
    attempts.push(expectedRevision);
    return "new";
  } }, id);
  const restoring = resumed.view.loadSavedView(detail(id), tab, () => true);
  gate.resolve("final");
  await Promise.all([saving, restoring]);
  await resumed.view.flushPersist(id);
  assert.deepEqual(attempts, [], "the teardown already saved this state");
  resumed.workspace.search.set("next edit");
  await resumed.view.flushPersist(id);
  assert.deepEqual(attempts, ["final"]);
  assert.equal(tab.writer?.revision, "final");
  assert.equal(resumed.view.snapshotSession()?.writer?.revision, "new");
  resumed.workspace.dispose();
});
