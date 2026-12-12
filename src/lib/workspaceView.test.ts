import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import type { Backend } from "./backend.ts";
import type { LoadProjectResponse, LoadViewStateResult, ViewState } from "./types.ts";
import { createWorkspaceController } from "./workspaceController.ts";
import { createWorkspaceView } from "./workspaceView.ts";
import { copyWorkspaceSession } from "./workspaceSession.ts";
import { createWorkspaceQuery } from "./workspaceQuery.ts";
import { normalizeRow } from "./components/project_view/state.ts";
import { flushAllSaves } from "./saveDrain.ts";
import type { GroupPanelState } from "./grouping.ts";

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((yes) => { resolve = yes; });
  return { promise, resolve };
}
function detail(id: string): LoadProjectResponse {
  return { project: { meta: { description: null, source_sha256: null, source_file_name: null, source_format: null, source_size: null, source_path: null, storage_version: 2, columns: [], id, name: id, created_at: "2026", total_records: 5199, flagged_records: 0 } }, columns: ["c1"], columns_meta: [], column_max_chars: {},
    column_kinds: {}, color_rules: [], iocs: [] };
}
function saved(search = "restored"): ViewState {
  return { version: 1, search, searchColumns: ["c1"], flagFilter: "critical", bookmarkedOnly: true,
    condition: { type: "group", id: "root", kind: "and", collapsed: false, children: [] },
    sortKey: "c1", sortDirection: "desc", hiddenColumns: [], columnWidths: { c1: 155 }, logicalRow: 2999 };
}
function setup(api: Partial<Backend> = {}, id = "view-test", groupPanel?: () => GroupPanelState) {
  const writes: ViewState[] = [], notices: string[] = [];
  const backend = { loadViewState: async () => ({ state: null, status: "missing", revision: "loaded" }),
    saveViewState: async ({ state }: { state: ViewState }) => { writes.push(state); return "saved"; }, ...api } as Backend;
  const workspace = createWorkspaceController();
  workspace.currentProjectId.set(id);
  workspace.projectDetail.set(detail(id));
  workspace.setHistoryProject(id);
  const view = createWorkspaceView(workspace, { backend, isReady: () => true,
    columnWidths: () => new Map([["c1", 155]]), noteColumnWidth: () => 154,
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
  workspace.selectedRowIds.set(new Set([2, 4567]));
  workspace.columnOrder.set(['c1']);
  workspace.columnFormats.set({ c1: 'iso' });
  workspace.hiddenColumns.set(new Set(["c1"]));
  workspace.frozenThrough.set("");
  workspace.registerLoadedPage(0, 0, [normalizeRow({ color: null,  row_index: 2,
    cells: { c1: { truncated: false, length: Array.from("never retain this row").length,  kind: "string", text: "never retain this row" } }, flag: "", memo: "", tags: [], bookmarked: false })]);
  const snapshot = view.snapshotSession()!;
  const saving = view.flushPersist("view-test");
  workspace.dispose();
  await saving;
  assert.equal(snapshot.view.search, "query");
  assert.equal(snapshot.view.logicalRow, 2999);
  assert.equal(snapshot.view.sortDirection, "desc");
  assert.deepEqual(snapshot.view.columnOrder, ['c1']);
  assert.deepEqual(snapshot.view.columnFormats, { c1: 'iso' });
  assert.deepEqual(snapshot.selectedRowIds, [2, 4567]);
  assert.equal(snapshot.history.index, 1);
  assert.equal(snapshot.scrollLeft, 200);
  assert.equal(JSON.stringify(snapshot).includes("never retain this row"), false);
  assert.deepEqual(writes[0], {
    version: 1, search: "query", searchColumns: ["c1"], flagFilter: "critical", bookmarkedOnly: true,
    condition: snapshot.view.condition, sortKey: "c1", sortDirection: "desc", hiddenColumns: ["c1"], frozenThrough: "",
    columnWidths: { c1: 155 }, noteColumnWidth: 154, columnOrder: ["c1"], columnFormats: { c1: "iso" }, logicalRow: 2999,
  });
  assert.equal((writes[0].condition!.children as unknown[]).length, 1);
  assert.equal(view.snapshotSession(), null);
});

test("closed-tab group settings and exact ownership round-trip with the saved view", async () => {
  const source = setup({}, "group-view", () => ({ open: true, columns: ["c1"], granularities: { stale: "year" },
    sortBy: "name", sortDirection: "asc", filter: source.workspace.snapshotGroupFilter() }));
  source.workspace.filterByValue("c1", "independent");
  const manual = get(source.workspace.conditionPayload);
  source.workspace.filterByGroupPath(["c1"], [{ label: "alpha", value: "alpha", count: 1, children: [] }]);
  const ownership = source.workspace.snapshotGroupFilter()!;
  const grouped = get(source.workspace.conditionPayload);
  const session = source.view.snapshotSession()!;
  await source.view.flushPersist("group-view");
  source.workspace.dispose();
  const wire: ViewState = JSON.parse(JSON.stringify(source.writes[0]));
  assert.deepEqual(wire.groupPanel, { open: true, columns: ["c1"], granularities: {},
    sortBy: "name", sortDirection: "asc", filter: { ids: ownership.ids, selection: ownership.selection } });
  assert.deepEqual(session.view.groupPanel, wire.groupPanel);

  const reopened = setup({ loadViewState: async () => ({ status: "ok", revision: "loaded", state: wire }) }, "group-view");
  const restored = await reopened.view.loadSavedView(detail("group-view"), null, () => true);
  assert.ok(restored?.groupPanel);
  reopened.workspace.restoreViewConditions(restored.condition);
  reopened.workspace.restoreGroupFilter(restored.groupPanel.filter);
  assert.deepEqual(get(reopened.workspace.conditionPayload), grouped);
  assert.deepEqual(get(reopened.workspace.groupRuleIds), ownership.ids);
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
        const state = await reopened.view.loadSavedView(detail("view-test"), tab, () => true);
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

test("a retired Groups filter pauses rows and keeps the saved view across tab restores", async () => {
  const projectId = "old-groups";
  const state = saved("retain this query");
  state.condition = { type: "group", id: "root", kind: "and", collapsed: false, children: [
    { type: "condition", id: "not-empty", column: "c1", op: "ne", value: "", exact: true, negated: false },
    { type: "condition", id: "old-null", column: "c1", op: "regex", value: "\\A\\z", exact: true, negated: false },
    { type: "condition", id: "manual", column: "c1", op: "eq", value: "keep", exact: true, negated: false },
  ] };
  state.groupPanel = { open: true, columns: ["c1"], granularities: {}, sortBy: "name", sortDirection: "asc",
    filter: { ids: ["not-empty", "old-null"], selection: {
      columns: ["c1"], path: [{ value: null, label: "", count: 1, children: [] }],
    } } };
  const original = setup({ loadViewState: async () => ({ state, status: "ok", revision: "loaded" }) }, projectId);
  const restored = await original.view.loadSavedView(detail(projectId), null, () => true);
  assert.ok(restored);
  original.workspace.restoreViewConditions(restored.condition);
  original.workspace.restoreGroupFilter(restored.groupPanel?.filter);
  assert.match(original.notices[0], /older missing-value rules/);
  assert.deepEqual(get(original.workspace.conditionTree), state.condition);
  assert.equal(get(original.workspace.groupSelection), null);
  original.workspace.removeNode("not-empty");
  assert.ok(original.view.obsoleteGroupWarning(), "one remaining old rule keeps the view blocked");
  await original.view.flushPersist(projectId);
  assert.deepEqual(original.writes, []);
  const session = original.view.snapshotSession()!;
  assert.equal(session.writable, false);
  assert.deepEqual(session.obsoleteGroups?.rules.map(rule => rule.id), ["not-empty", "old-null"]);
  original.workspace.dispose();

  let requests = 0;
  const reopened = setup({ queryProjectRows: async () => {
    requests++;
    return { offset: 0, rows: [], total_rows: 5199, total_filtered_rows: 0, annotated_total: 0,
      annotated_filtered: 0, annotation_revision: 0 };
  } }, projectId);
  const next = await reopened.view.loadSavedView(detail(projectId), session, () => true);
  assert.ok(next);
  reopened.workspace.restoreViewConditions(next.condition);
  const queries = createWorkspaceQuery(reopened.workspace, {
    backend: reopened.backend, isReady: () => true, blockReason: reopened.view.obsoleteGroupWarning,
    restoreViewport: async () => {}, scopeChanged: () => {}, summary: () => {}, notify: () => {},
  });
  const filters = () => ({ search: next.search, flagFilter: next.flagFilter, bookmarkedOnly: next.bookmarkedOnly,
    searchColumns: next.searchColumns, condition: get(reopened.workspace.conditionPayload) });
  assert.equal(queries.initialize(filters()), false);
  assert.match(get(reopened.workspace.queryError)?.message ?? "", /recreate the filter in Groups/);
  queries.ensureRangeLoaded(0, 20);
  await queries.requestPage(0, true);
  await queries.retryFailedPage();
  await queries.applyFilters({ ...filters(), search: "another query" }, false, true);
  assert.equal(await queries.runLookup(() => true, async () => true), undefined);
  assert.equal(requests, 0);
  assert.equal(get(reopened.workspace.queryCountKnown), false);

  reopened.workspace.resetHistory(get(reopened.workspace.conditionTree), 0);
  reopened.workspace.removeNode("old-null");
  reopened.workspace.recordAppliedCondition(0, get(reopened.workspace.conditionTree), 0);
  await queries.applyFilters(filters(), false, false);
  assert.equal(requests, 1);
  assert.equal(get(reopened.workspace.queryError), null);
  assert.deepEqual(get(reopened.workspace.conditionPayload), { column: "c1", op: "eq", values: ["keep"], negated: false });
  await reopened.view.flushPersist(projectId);
  assert.equal(reopened.writes.length, 1, "an explicit repair makes the supported view writable");
  assert.deepEqual(reopened.writes[0].condition, get(reopened.workspace.conditionTree));
  const repaired = reopened.view.snapshotSession()!;
  reopened.workspace.dispose();

  assert.equal(repaired.writable, true);
  const tab = setup({}, projectId);
  const restoredTab = await tab.view.loadSavedView(detail(projectId), repaired, () => true);
  assert.ok(restoredTab);
  tab.workspace.restoreViewConditions(restoredTab.condition);
  assert.equal(tab.view.obsoleteGroupWarning(), null);
  tab.workspace.restoreHistory(repaired.history);
  tab.workspace.goBack();
  tab.workspace.conditionTree.set(get(tab.workspace.historyRestore)!.tree);
  assert.ok(tab.view.obsoleteGroupWarning(), "Back can restore old rules even after a repair and tab change");
  await tab.view.flushPersist(projectId);
  assert.deepEqual(tab.writes, []);
  tab.workspace.dispose();
});

test("session restores bypass disk while preserving read-only view protection", async () => {
  let loads = 0;
  const { workspace, view, writes } = setup({ loadViewState: async () => { loads += 1; throw new Error("must not load"); } });
  const snapshot = view.snapshotSession()!;
  snapshot.view = saved("tab state");
  snapshot.writable = false;
  const result = await view.loadSavedView(detail("view-test"), snapshot, () => true);
  assert.equal(result?.search, "tab state");
  assert.equal(result?.logicalRow, 2999);
  assert.equal(loads, 0);
  await view.flushPersist("view-test");
  assert.deepEqual(writes, []);
  assert.equal(view.snapshotSession()?.writable, false);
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
  assert.equal(await original.view.loadSavedView(detail(id), null, () => true), null);
  const fallback = original.view.snapshotSession()!;
  assert.equal(fallback.writable, false);
  assert.equal(fallback.retryViewLoad, true);
  original.workspace.dispose();

  const reopened = setup({ loadViewState }, id);
  await reopened.view.loadSavedView(detail(id), fallback, () => true);
  assert.equal(loads, 1, "switching tabs retains the existing fallback");
  assert.equal(reopened.view.snapshotSession()?.retryViewLoad, true);
  await reopened.view.flushPersist(id);
  assert.deepEqual(reopened.writes, []);

  const restored = await reopened.view.loadSavedView(detail(id), null, () => true);
  assert.equal(restored?.search, "restored");
  assert.equal(loads, 2);
  assert.equal(reopened.view.snapshotSession()?.retryViewLoad, undefined);
  assert.equal(reopened.view.snapshotSession()?.writable, true);
  reopened.workspace.dispose();
});

test("unreadable, invalid or newer saved views are never replaced by default settings", async () => {
  for (const result of [
    { status: "unreadable", revision: "loaded", state: null },
    { status: "newer", revision: "loaded", state: saved() },
    { status: "ok", revision: "loaded", state: { ...saved(), condition: { bad: true } } },
    { status: "ok", revision: "loaded", state: { ...saved(), version: 0 } },
    { status: "ok", revision: "loaded", state: { ...saved(), version: 2 } },
  ] satisfies LoadViewStateResult[]) {
    const { workspace, view, writes, notices } = setup({ loadViewState: async () => result });
    await view.loadSavedView(detail("view-test"), null, () => true);
    await view.flushPersist("view-test");
    assert.deepEqual(writes, []);
    assert.equal(view.snapshotSession()?.writable, false);
    assert.equal(view.snapshotSession()?.retryViewLoad, undefined);
    assert.match(notices.join(" "), /kept/);
    workspace.dispose();
  }
});

test("unsupported saved settings survive idle saves, close flushes and tab restoration", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const unsupported: Partial<ViewState>[] = [
    { searchColumns: ["removed"] },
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
    const restored = await state.view.loadSavedView(detail(id), null, () => true);
    const malformed = fields.flagFilter !== undefined || fields.sortDirection !== undefined
      || fields.columnFormats !== undefined || fields.noteColumnWidth !== undefined
      || Object.values(fields.columnWidths ?? {}).some(width => width <= 0);
    if (malformed) assert.equal(restored, null);
    else assert.ok(restored, "valid current fields still open when some column references are unavailable");
    state.workspace.search.set("a temporary session query");
    state.view.schedulePersist();
    t.mock.timers.tick(1000);
    await Promise.resolve(); await Promise.resolve();
    await state.view.flushPersist(id, false, true);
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
  const row = normalizeRow({ color: null,  row_index: 2, cells: { c1: { truncated: false, length: Array.from("evidence").length,  kind: "string", text: "evidence" } },
    flag: "", memo: "", tags: [], bookmarked: false });
  state.workspace.registerLoadedPage(0, 0, [row]);
  assert.equal(await state.workspace.saveAnnotation(id, row, { memo: "finding" }), true);
  await state.view.flushPersist(id);
  assert.deepEqual(annotations, ["finding"]);
  assert.deepEqual(state.writes, []);
  state.workspace.dispose();
});

test("a late view restore cannot revive a disposed case or publish warnings into its replacement", async () => {
  const gate = deferred<LoadViewStateResult>();
  const a = setup({ loadViewState: () => gate.promise }, "old-view");
  const restoring = a.view.loadSavedView(detail("old-view"), null, () => true);
  await Promise.resolve(); await Promise.resolve();
  a.workspace.dispose();
  const b = setup({}, "new-view");
  gate.resolve({ state: saved("old"), status: "newer", revision: "loaded" });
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
  assert.equal(writes.length, 0);
  t.mock.timers.tick(1);
  await Promise.resolve(); await Promise.resolve();
  assert.equal(writes.length, 1);
  assert.equal(writes[0].search, "latest");
  workspace.scrollLeft.set(400);
  workspace.dispose();
  t.mock.timers.tick(1000);
  await Promise.resolve(); await Promise.resolve();
  assert.equal(writes.length, 1);
});

test("strict close waits for identical saves and preserves a revert queued during another write", async () => {
  const id = "pending-view";
  const writes: string[] = [];
  const held = deferred<void>();
  const { workspace, view } = setup({ saveViewState: async ({ state }) => {
    writes.push(state.search);
    await held.promise;
    return "saved";
  } }, id);
  view.markRestored(null);
  workspace.search.set("in flight");
  const idle = view.flushPersist(id);
  let closed = false;
  const close = view.flushPersist(id, false, true).then(() => { closed = true; });
  workspace.search.set("");
  const reverted = view.flushPersist(id, false, true);
  await Promise.resolve(); await Promise.resolve();
  assert.equal(closed, false);
  assert.deepEqual(writes, ["in flight"]);
  held.resolve();
  await Promise.all([idle, close, reverted]);
  assert.deepEqual(writes, ["in flight", ""]);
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
    isReady: () => true, columnWidths: () => new Map(), signature: () => signature,
    logicalRow: () => Math.floor((body.isConnected ? body.scrollTop : get(workspace.scrollTop)) / 32),
    scrollLeft: () => body.isConnected ? body.scrollLeft : get(workspace.scrollLeft), notify: () => {},
  });
  view.watch();
  const live = view.snapshotSession()!;
  assert.equal(live.view.logicalRow, 10);
  assert.equal(live.scrollLeft, 200);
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
  await view.flushPersist("close-paused-view", false, true);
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
  await assert.rejects(view.flushPersist("strict-close-view", false, true), /view storage failed/);
  await flushAllSaves().catch(() => {});
  assert.deepEqual(notices, [], "the close coordinator owns the persistent failure dialog");
  workspace.search.set("");
  await view.flushPersist("strict-close-view", false, true);
  assert.equal(writes.length, 0);
  workspace.search.set("unsaved");
  fail = false;
  await view.flushPersist("strict-close-view", false, true);
  workspace.search.set("reviewed latest");
  await view.flushPersist("strict-close-view", false, true);
  assert.deepEqual(writes.map(state => state.search), ["unsaved", "reviewed latest"]);
  workspace.dispose();
});

test("queued view saves advance the same writer and stop on external changes until refresh", async () => {
  const attempts: string[] = [];
  const gate = deferred<string>();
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
  const third = view.flushPersist(id, false, true);
  revision = "external";
  gate.resolve("second");
  await Promise.all([first, second, third, flushAllSaves()]);
  assert.deepEqual(attempts, ["first", "second"]);
  assert.equal(notices.length, 1);
  assert.match(notices[0], /changed elsewhere/);
  const session = view.snapshotSession()!;
  assert.equal(session.writable, false);
  assert.equal(session.retryViewLoad, true);
  await view.loadSavedView(detail(id), null, () => true);
  await view.flushPersist(id);
  assert.deepEqual(attempts, ["first", "second", "external"]);
  workspace.dispose();
});

test("a copied tab inherits the final teardown revision but never advances a stale copy", async () => {
  const id = "copied-view";
  const gate = deferred<string>();
  const original = setup({
    loadViewState: async () => ({ revision: "first", state: null, status: "missing" }),
    saveViewState: async () => gate.promise,
  }, id);
  await original.view.loadSavedView(detail(id), null, () => true);
  const tab = copyWorkspaceSession(original.view.snapshotSession()!);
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
  assert.deepEqual(attempts, ["final"]);
  assert.equal(tab.writer?.revision, "final");
  assert.equal(resumed.view.snapshotSession()?.writer?.revision, "new");
  resumed.workspace.dispose();
});
