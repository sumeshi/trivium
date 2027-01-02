import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";
import { setImmediate as settle } from "node:timers/promises";
import { get, type Readable } from "svelte/store";
import type { Backend, LocateProjectRowResponse, QueryProjectRowsArgs, QueryProjectRowsResponse } from "../backend.ts";
import { workspaceDetail } from "../../../tests/ui/projectFixture.ts";
import { emptyFilters } from "../filters/searchScope.ts";
import { PAGE_SIZE } from "../table/state.ts";
import { tableColumnLayout } from "../columns/columnWindow.ts";
import { createWorkspaceController } from "./controller.ts";
import { createWorkspaceQuery } from "./query.ts";
import { createFilterUpdates } from "./filterUpdates.ts";
import { createWorkspaceNavigation } from "./navigation.ts";
import { ERROR_MESSAGES } from "../errors.ts";
import { annotationChanges, annotationVersions, captureAnnotationReview, markAnnotationsChanged, markBulkAnnotationsChanged, forgetAnnotationVersion } from "../annotations/annotationVersions.ts";
import { applyPresetView } from "../presets/presetView.ts";

const TOTAL = PAGE_SIZE * 100;

function textCell(text: string) {
  return { kind: "string" as const, text, length: Array.from(text).length, truncated: false };
}

function queryFixture(id: string, columns: string[], queryProjectRows: Backend["queryProjectRows"], hidden: string[] = []) {
  const notices: string[] = [], cancelled: string[] = [];
  const backend = {
    queryProjectRows,
    cancelRequest: async (requestId: string) => { cancelled.push(requestId); return 1; },
  } as Backend;
  const workspace = createWorkspaceController();
  workspace.currentProjectId.set(id);
  workspace.projectDetail.set({ ...workspaceDetail(id, TOTAL), columns });
  workspace.hiddenColumns.set(new Set(hidden));
  const queries = createWorkspaceQuery(workspace, {
    backend, isReady: () => true, restoreViewport: async () => {}, notify: message => notices.push(message),
  });
  queries.initialize(emptyFilters());
  return { workspace, queries, backend, notices, cancelled };
}

function setup(columns = ["c1"]) {
  const calls: Array<{ page: number; args: QueryProjectRowsArgs; resolve: (matching?: number[], token?: string, readsTags?: boolean) => void }> = [];
  let active = 0, maximumActive = 0;
  const { workspace, queries, notices, cancelled } = queryFixture("queue-test", columns, args => {
    const offset = args.offset ?? 0;
    active += 1;
    maximumActive = Math.max(maximumActive, active);
    return new Promise<QueryProjectRowsResponse>(resolve => {
      let resolved = false;
      calls.push({ page: offset / PAGE_SIZE, args, resolve: (matching, result_token, reads_tags) => {
        if (resolved) return;
        resolved = true;
        active -= 1;
        const cells = { c1: textCell(String(offset)) };
        resolve({ offset, result_token, reads_tags, rows: [{ row_index: offset, cells,
          flag: "", memo: "", tags: [], bookmarked: false }], total_rows: TOTAL,
          total_filtered_rows: TOTAL, annotated_total: 0, annotated_filtered: 0, annotation_revision: 0,
          ...(matching ? { matching_selected_row_ids: matching } : {}) });
      } });
    });
  });
  workspace.totalFilteredRows.set(TOTAL);
  const show = (page: number) => queries.ensureRangeLoaded(page * PAGE_SIZE, page * PAGE_SIZE + 40);
  const pages = () => calls.map((call) => call.page);
  const finish = async () => {
    workspace.dispose();
    for (const call of calls) call.resolve();
    await settle();
    assert.equal(active, 0);
    assert.equal(get(workspace.pendingPageCount), 0);
    assert.ok(maximumActive <= 2, `Native page concurrency exceeded two: ${maximumActive}`);
    assert.deepEqual(notices, []);
  };
  return { workspace, queries, calls, cancelled, show, pages, finish };
}

test("only a new filter or project clears a selection before validation", async () => {
  const { workspace, queries, finish } = setup();
  const filters = get(workspace.appliedFilters);
  workspace.appliedResultStatus.set("ready");
  workspace.selectAllRows(true);
  queries.initialize(filters);
  assert.equal(get(workspace.selectedCount), TOTAL);
  const changed = { ...filters, search: "other" };
  const observe = workspace.appliedFilters.subscribe(({ search }) => {
    if (search) assert.equal(get(workspace.selectedCount), 0, "the new scope never publishes an old selection");
  });
  const stop = workspace.search.subscribe(search => { if (search) queries.initialize(changed); });
  workspace.search.set(changed.search);
  stop();
  observe();
  assert.equal(get(workspace.selectedCount), 0);
  workspace.rowSelection.set({ ids: new Set([7]) });
  workspace.currentProjectId.set("another-project");
  queries.initialize(changed);
  assert.equal(get(workspace.selectedCount), 0);
  await finish();
});

test("whole-result selection survives a refresh but never expands to changed results", async () => {
  const { workspace, queries, calls, finish } = setup();
  const first = queries.requestPage(0);
  await settle();
  calls[0].resolve(undefined, "initial");
  await first;
  const confirmed: number[] = [];
  const unsubscribe = workspace.confirmedRows.subscribe(() => confirmed.push(get(workspace.totalFilteredRows)));
  workspace.selectAllRows(true);
  workspace.toggleRowSelection(PAGE_SIZE);
  for (const token of ["initial", "changed"]) {
    const refresh = queries.applyFilters(get(workspace.appliedFilters), false, true);
    await settle();
    const last = calls.at(-1)!;
    assert.equal(last.args.selectedRowIds, undefined);
    last.resolve(undefined, token);
    await refresh;
    assert.equal(get(workspace.selectionNeedsValidation), false);
    assert.equal(get(workspace.selectedCount), token === "initial" ? TOTAL - 1 : 0);
  }
  unsubscribe();
  assert.deepEqual(confirmed, [TOTAL, TOTAL],
    "a refresh never publishes the empty loading placeholder as a confirmed result");
  await finish();
});

test("only the current page's parsed tag dependency controls annotation refresh", async () => {
  const { workspace, queries, calls } = setup();
  const tagEdit = { flag: "", previousFlag: "", bookmarked: false, bookmarkChanged: false, tagsChanged: true };
  for (const [search, readsTags] of [['"@tag:review"', false], ["@tag:review", true]] as const) {
    queries.initialize({ ...get(workspace.appliedFilters), search });
    const page = queries.requestPage(0);
    await settle();
    calls.at(-1)!.resolve(undefined, undefined, readsTags || undefined);
    await page;
    assert.equal(workspace.resultDependsOnAnnotations(tagEdit), readsTags);
  }
  workspace.dispose();
});

test("pages with changed membership restart the result before publishing a new token", async () => {
  const { workspace, queries, calls, pages, finish } = setup();
  const first = queries.requestPage(0);
  await settle();
  calls[0].resolve(undefined, "original");
  await first;
  assert.equal(get(workspace.resultToken), "original");
  workspace.toggleRowSelection(0);
  const next = queries.requestPage(1);
  await settle();
  calls[1].resolve(undefined, "different");
  await next;
  await settle();
  assert.deepEqual(pages(), [0, 1, 0]);
  assert.deepEqual(calls[2].args.selectedRowIds, [0]);
  assert.equal(get(workspace.resultToken), undefined);
  assert.equal(get(workspace.appliedResultStatus), "pending");
  assert.equal(get(workspace.rowsCache).size, 0);
  calls[2].resolve([], "different");
  await settle();
  assert.equal(get(workspace.resultToken), "different");
  assert.equal(get(workspace.rowSelection).ids.size, 0);
  await finish();
});

test("revealing a column rechecks selections when the result changed while the cache was empty", async () => {
  const { workspace, queries, calls, finish } = setup(["c1", "c2"]);
  workspace.hiddenColumns.set(new Set(["c2"]));
  const initial = queries.requestPage(0);
  await settle();
  calls[0].resolve(undefined, "original");
  await initial;
  workspace.toggleRowSelection(0);
  workspace.toggleRowSelection(PAGE_SIZE);

  workspace.hiddenColumns.set(new Set());
  await settle();
  assert.equal(get(workspace.rowsCache).size, 0);
  assert.equal(calls[1].args.selectedRowIds, undefined);
  calls[1].resolve(undefined, "changed");
  await settle();
  assert.equal(get(workspace.selectionNeedsValidation), true);
  assert.deepEqual(calls[2].args.selectedRowIds, [0, PAGE_SIZE]);
  calls[2].resolve([0], "changed");
  await settle();
  assert.equal(get(workspace.resultToken), "changed");
  assert.deepEqual([...get(workspace.rowSelection).ids], [0]);
  assert.equal(get(workspace.selectionNeedsValidation), false);
  assert.equal(calls.length, 3);
  await finish();
});

test("bulk refresh rechecks selected IDs only if the sorted result changes", async () => {
  const { workspace, queries, calls, finish } = setup();
  const filters = createFilterUpdates(workspace, queries, {
    isActive: () => true, currentViewRow: () => 0, cancelNavigation: () => {},
  });
  workspace.sortKey.set("c1");
  queries.initialize(filters.initialize(0));
  const first = queries.requestPage(0);
  await settle();
  calls[0].resolve(undefined, "sorted");
  await first;
  workspace.toggleRowSelection(0);
  workspace.toggleRowSelection(PAGE_SIZE);

  for (const token of ["sorted", "changed"]) {
    markBulkAnnotationsChanged("queue-test");
    workspace.requestAnnotationRefresh();
    assert.equal(get(workspace.pendingPageCount), 0, "the pending annotation query owns the refresh");
    assert.equal(get(workspace.selectionReady), false);
    filters.flush();
    await settle();
    const refresh = calls.at(-1)!;
    assert.equal(refresh.args.selectedRowIds, undefined);
    assert.equal(get(workspace.selectionReady), false);
    refresh.resolve(undefined, token);
    await settle();
    if (token === "changed") {
      assert.equal(get(workspace.selectionReady), false);
      assert.deepEqual(calls.at(-1)!.args.selectedRowIds, [0, PAGE_SIZE]);
      calls.at(-1)!.resolve([0], token);
      await settle();
    }
    assert.equal(get(workspace.selectionReady), true);
    assert.deepEqual([...get(workspace.rowSelection).ids], token === "sorted" ? [0, PAGE_SIZE] : [0]);
  }
  assert.equal(calls.length, 4);
  await finish();
  forgetAnnotationVersion("queue-test");
});

test("annotation refresh keeps only current result selections, including other pages", async () => {
  const { workspace, queries, calls, finish } = setup();
  workspace.appliedResultStatus.set("ready");
  const retained = PAGE_SIZE + 2;
  workspace.toggleRowSelection(12);
  workspace.toggleRowSelection(retained);
  queries.invalidateSelection();
  const pending = queries.requestPage(0, true);
  await settle();
  assert.deepEqual(calls[0].args.selectedRowIds, [12, retained]);
  assert.equal(get(workspace.selectionNeedsValidation), true);
  workspace.toggleRowSelection(22);
  assert.deepEqual([...get(workspace.rowSelection).ids], [12, retained]);

  // A second commit races the first check. It must recheck the current IDs,
  // not trust the first snapshot or clear the pending membership guard.
  markAnnotationsChanged("queue-test");
  queries.invalidateSelection();
  calls[0].resolve([12]);
  await settle();
  assert.deepEqual(calls[1].args.selectedRowIds, [12, retained]);
  assert.deepEqual([...get(workspace.rowSelection).ids], [12, retained]);
  assert.equal(get(workspace.selectionNeedsValidation), true);
  calls[1].resolve([retained]);
  await pending;
  assert.deepEqual([...get(workspace.rowSelection).ids], [retained]);
  assert.equal(get(workspace.selectionNeedsValidation), false);

  const page = queries.requestPage(3);
  await settle();
  assert.equal(calls[2].args.selectedRowIds, undefined);
  calls[2].resolve();
  await page;
  assert.deepEqual([...get(workspace.rowSelection).ids], [retained]);
  await finish();
  forgetAnnotationVersion("queue-test");
});

test("changing sort revalidates manual and whole-result selections", async () => {
  const { workspace, queries, calls, finish } = setup();
  const initial = queries.requestPage(0);
  await settle();
  calls[0].resolve(undefined, "initial");
  await initial;
  workspace.toggleRowSelection(PAGE_SIZE);
  workspace.toggleRowSelection(2 * PAGE_SIZE);

  workspace.sortKey.set("c1");
  workspace.sortDirection.set("desc");
  const sorted = queries.applyFilters(get(workspace.appliedFilters), false, true);
  await settle();
  assert.deepEqual([...get(workspace.rowSelection).ids], [PAGE_SIZE, 2 * PAGE_SIZE]);
  assert.equal(get(workspace.selectionNeedsValidation), true);
  assert.equal(calls[1].args.sortKey, "c1");
  assert.equal(calls[1].args.sortDirection, "desc");
  assert.deepEqual(calls[1].args.selectedRowIds, [PAGE_SIZE, 2 * PAGE_SIZE]);
  calls[1].resolve([PAGE_SIZE], "sorted");
  await sorted;
  assert.deepEqual([...get(workspace.rowSelection).ids], [PAGE_SIZE]);

  workspace.selectAllRows(true);
  workspace.toggleRowSelection(7);
  assert.equal(get(workspace.selectedCount), TOTAL - 1);
  workspace.sortKey.set(null);
  workspace.sortDirection.set("asc");
  const resorted = queries.applyFilters(get(workspace.appliedFilters), false, true);
  await settle();
  assert.equal(get(workspace.selectionNeedsValidation), true);
  assert.equal(get(workspace.rowSelection).all?.token, "sorted");
  assert.equal(calls[2].args.selectedRowIds, undefined);
  calls[2].resolve(undefined, "new-order");
  await resorted;
  assert.equal(get(workspace.rowSelection).all, undefined);
  assert.equal(get(workspace.rowSelection).ids.size, 0);
  assert.equal(get(workspace.selectedCount), 0);
  assert.equal(get(workspace.selectionNeedsValidation), false);

  workspace.selectAllRows(true);
  workspace.toggleRowSelection(9);
  workspace.sortDirection.set("desc");
  const sameResult = queries.applyFilters(get(workspace.appliedFilters), false, true);
  await settle();
  assert.equal(get(workspace.selectionNeedsValidation), true);
  calls[3].resolve(undefined, "new-order");
  await sameResult;
  assert.equal(get(workspace.rowSelection).all?.token, "new-order");
  assert.deepEqual([...get(workspace.rowSelection).ids], [9]);
  assert.equal(get(workspace.selectedCount), TOTAL - 1);
  assert.equal(get(workspace.selectionNeedsValidation), false);
  await finish();
});

test("pages share one applied search snapshot independent of editor and display order", async () => {
  const { workspace, queries, calls, finish } = setup(["z", "a"]);
  workspace.columnOrder.set(["a", "z"]);
  workspace.searchColumns.set(["a", "z"]);
  assert.deepEqual(get(workspace.searchColumns), ["z", "a"]);
  const filters = {
    ...get(workspace.appliedFilters),
    searchColumns: ["a", "z"],
    condition: { column: "", op: "regex" as const, values: ["^one two$"], negated: false },
  };
  const expected = structuredClone(filters);
  const pending = queries.applyFilters(filters, true, false);
  filters.searchColumns.length = 0;
  filters.condition.values[0] = "edited";
  await settle();
  assert.equal(queries.signature, workspace.querySignature(expected));
  assert.deepEqual(calls[0].args.searchColumns, ["z", "a"]);
  assert.deepEqual(calls[0].args.condition, expected.condition);
  calls[0].resolve();
  await pending;
  await queries.applyFilters({ ...expected, searchColumns: ["z", "a"] }, true, false);
  assert.equal(calls.length, 1);
  const next = queries.requestPage(1);
  await settle();
  assert.equal(calls[1].args.searchColumns, calls[0].args.searchColumns);
  assert.equal(calls[1].args.condition, calls[0].args.condition);
  assert.deepEqual(calls[1].args.searchColumns, ["z", "a"]);
  assert.deepEqual(calls[1].args.condition, expected.condition);
  calls[1].resolve();
  await next;
  await finish();
});

test("checkbox edits preserve a restored join order until the scope is replaced", async () => {
  const { workspace, queries, calls, finish } = setup(["to", "other", "from"]);
  applyPresetView(workspace, {
    condition: { column: "", op: "regex", values: ["\\Aalice bob\\z"], negated: false },
    hiddenColumns: [], sortKey: null, sortDirection: null, unknown_columns: [],
    filters: { search: "", searchColumns: ["from", "to"], flagFilter: "all", bookmarkedOnly: false },
  });
  const filters = {
    ...get(workspace.appliedFilters), searchColumns: get(workspace.searchColumns), condition: get(workspace.conditionPayload),
  };
  const first = queries.applyFilters(filters, true, false);
  await settle();
  assert.deepEqual(calls[0].args.searchColumns, ["from", "to"]);
  calls[0].resolve();
  await first;
  assert.deepEqual(get(workspace.appliedFilters).searchColumns, ["from", "to"]);

  const scope = workspace.searchColumns;
  scope.update(columns => [...columns, "other"]);
  assert.deepEqual(get(scope), ["from", "to", "other"]);
  scope.update(columns => columns.filter(column => column !== "other"));
  scope.update(columns => columns.filter(column => column !== "from"));
  scope.update(columns => [...columns, "from"]);
  assert.deepEqual(get(scope), ["from", "to"]);
  await queries.applyFilters({ ...filters, searchColumns: get(scope) }, true, false);
  assert.equal(calls.length, 1);

  scope.set([]);
  scope.update(() => ["from", "to"]);
  assert.deepEqual(get(scope), ["to", "from"]);
  scope.restore({ searchColumns: ["to", "from"] });
  scope.update(columns => [...columns, "other"]);
  assert.deepEqual(get(scope), ["to", "other", "from"]);
  await finish();
});

test("visible rows load before prefetch, with the next page following scroll direction", async () => {
  const { show, calls, pages, finish } = setup();
  show(5);
  await settle();
  assert.deepEqual(pages(), [5, 6], "The old preceding page must not occupy the first native slot");
  show(4);
  calls[0].resolve();
  await settle();
  assert.deepEqual(pages(), [5, 6, 4]);
  calls[1].resolve();
  await settle();
  assert.deepEqual(pages(), [5, 6, 4, 3], "Upward scrolling prefetches the preceding page first");
  await finish();
});

test("a direct jump leaves both slots for its viewport until the rows can paint", async (t) => {
  const frames: FrameRequestCallback[] = [];
  const originalFrame = Object.getOwnPropertyDescriptor(globalThis, "requestAnimationFrame");
  Object.defineProperty(globalThis, "requestAnimationFrame", {
    configurable: true, value: (callback: FrameRequestCallback) => frames.push(callback),
  });
  t.after(() => {
    if (originalFrame) Object.defineProperty(globalThis, "requestAnimationFrame", originalFrame);
    else Reflect.deleteProperty(globalThis, "requestAnimationFrame");
  });
  const { workspace, queries, calls, pages, finish } = setup();
  void queries.requestViewportPage(50);
  queries.ensureRangeLoaded(51 * PAGE_SIZE - 20, 51 * PAGE_SIZE + 20);
  await settle();
  assert.deepEqual(pages(), [50, 51]);
  calls[1].resolve();
  await settle();
  assert.deepEqual(pages(), [50, 51], "The spare slot stays idle while the target page is loading");
  assert.equal(frames.length, 0);
  calls[0].resolve();
  await settle();
  assert.deepEqual([...get(workspace.loadedPages)].sort(), [50, 51]);
  assert.deepEqual(pages(), [50, 51]);
  assert.equal(frames.length, 1);
  frames.shift()?.(0);
  await settle();
  assert.deepEqual(pages(), [50, 51], "Allow a paint before starting speculative work");
  assert.equal(frames.length, 1);
  frames.shift()?.(0);
  await settle();
  assert.deepEqual(pages(), [50, 51, 52, 49]);
  await finish();
});

test("a jump reads the new viewport immediately when a deferred neighbor becomes visible", async () => {
  const { queries, calls, pages, finish } = setup();
  void queries.requestViewportPage(50);
  queries.ensureRangeLoaded(51 * PAGE_SIZE - 20, 51 * PAGE_SIZE + 20);
  await settle();
  calls[0].resolve();
  await settle();
  assert.deepEqual(pages(), [50, 51]);
  queries.ensureRangeLoaded(50 * PAGE_SIZE - 20, 50 * PAGE_SIZE + 20);
  await settle();
  assert.deepEqual(pages(), [50, 51, 49], "Scrolling promotes page 49 into the free slot");
  calls[1].resolve();
  await settle();
  assert.deepEqual(pages(), [50, 51, 49], "The previous viewport cannot release prefetch for the new one");
  calls[2].resolve();
  await settle();
  assert.deepEqual(pages(), [50, 51, 49, 48]);
  await finish();
});

test("viewport page checks read each page-status store once", async () => {
  const { workspace, show, calls, finish } = setup();
  workspace.appliedResultStatus.set("ready");
  workspace.loadedPages.set(new Set([4, 5, 6]));
  const subscriptions = { viewGeneration: 0, largePages: 0, loadedPages: 0 };
  const track = <T>(store: Readable<T>, name: keyof typeof subscriptions) => {
    const subscribe = store.subscribe;
    store.subscribe = (run, invalidate) => {
      subscriptions[name] += 1;
      return subscribe(run, invalidate);
    };
  };
  track(workspace.viewGeneration, "viewGeneration");
  track(workspace.largePages, "largePages");
  track(workspace.loadedPages, "loadedPages");
  show(5);
  assert.deepEqual(subscriptions, { viewGeneration: 1, largePages: 1, loadedPages: 1 });
  assert.equal(calls.length, 0, "already loaded pages keep their normal no-read behavior");
  await finish();
});

test("rapid jumps discard queued offscreen pages without resetting cached rows or selection", async () => {
  const { workspace, queries, show, calls, pages, finish } = setup();
  workspace.appliedResultStatus.set("ready");
  const revision = queries.revision, signature = queries.signature;
  workspace.toggleRowSelection(7);
  show(5);
  await settle();
  show(20);
  show(29); // This queued page must yield when it becomes a neighbor.
  show(30);
  await settle();
  assert.equal(get(workspace.pendingPageCount), 5, "Only two running reads and three current viewport pages remain");
  calls[0].resolve();
  await settle();
  assert.deepEqual(pages(), [5, 6, 30]);
  assert.ok(get(workspace.rowsCache).has(5 * PAGE_SIZE), "A completed old viewport read is still valid cache data");
  calls[1].resolve();
  await settle();
  assert.deepEqual(pages(), [5, 6, 30, 31]);
  calls[2].resolve();
  await settle();
  assert.deepEqual(pages(), [5, 6, 30, 31, 29]);
  assert.equal(queries.revision, revision);
  assert.equal(queries.signature, signature);
  assert.deepEqual([...get(workspace.rowSelection).ids], [7]);
  await finish();
});

test("an explicit jump promotes an existing queued prefetch without duplicating its request", async () => {
  const { queries, show, calls, pages, finish } = setup();
  void queries.requestPage(0);
  void queries.requestPage(1);
  await settle();
  show(5);
  const jump = queries.requestPage(4);
  const duplicate = queries.requestPage(4);
  show(15);
  calls[0].resolve();
  await settle();
  assert.deepEqual(pages(), [0, 1, 4], "The explicit jump outranks newer viewport prefetch");
  calls[1].resolve();
  await settle();
  assert.deepEqual(pages(), [0, 1, 4, 15]);
  calls[2].resolve();
  await Promise.all([jump, duplicate]);
  assert.equal(pages().filter((page) => page === 4).length, 1);
  await finish();
});

test("replacing a jump frees its slot without dropping a page shared with another reader", async () => {
  const { workspace, queries, calls, cancelled, finish } = setup();
  workspace.appliedResultStatus.set("ready");
  const old = queries.requestViewportPage(5);
  const shared = queries.requestViewportPage(10);
  const other = queries.requestPage(10);
  await settle();
  queries.cancelLookup();
  let release!: () => void;
  const replaced = queries.runLookup(() => true, () => new Promise<void>(resolve => { release = resolve; }));
  await settle();
  assert.deepEqual(cancelled, [calls[0].args.requestId]);
  queries.cancelLookup();
  let located = false;
  const lookup = queries.runLookup(() => true, async () => { located = true; });
  await settle();
  assert.ok(located, "no wait for either old IPC reply");
  release();
  calls.forEach(call => call.resolve());
  await Promise.all([old, shared, other, replaced, lookup]);
  assert.deepEqual([...get(workspace.loadedPages)], [10]);
  await finish();
});

test("replacing a jump that reused a running prefetch releases its slot before the old reply", async () => {
  const { workspace, queries, show, calls, cancelled, pages, finish } = setup();
  workspace.appliedResultStatus.set("ready");
  show(5);
  await settle();
  const old = queries.requestViewportPage(6);
  assert.deepEqual(pages(), [5, 6]);
  show(25);
  queries.cancelLookup();
  let release: (() => void) | undefined;
  const next = queries.runLookup(() => true, () => new Promise<void>(resolve => { release = resolve; }));
  await settle();
  assert.deepEqual(cancelled, [calls[1].args.requestId]);
  assert.ok(release, "the new lookup starts before either page replies");
  calls[1].resolve();
  release();
  await Promise.all([old, next]);
  assert.ok(!get(workspace.loadedPages).has(6));
  await finish();
});

test("scrolling away from a cancelled jump drops its queued prefetch", async () => {
  const { workspace, queries, show, calls, pages, finish } = setup();
  workspace.appliedResultStatus.set("ready");
  show(5);
  await settle();
  assert.deepEqual(pages(), [5, 6]);
  const jump = queries.readRowAtPosition(4 * PAGE_SIZE);
  queries.cancelLookup();
  show(25);
  calls[0].resolve();
  await settle();
  assert.deepEqual(pages(), [5, 6, 25]);
  assert.equal(await jump, undefined);
  await finish();
});

test("original-row lookups take the next slot ahead of queued viewport pages", async () => {
  const { queries, show, calls, pages, finish } = setup();
  void queries.requestPage(0);
  void queries.requestPage(1);
  await settle();
  show(5);
  let located = false;
  const lookup = queries.runLookup(() => true, async () => { located = true; return 42; });
  calls[0].resolve();
  await settle();
  assert.equal(located, true);
  assert.equal(await lookup, 42);
  assert.deepEqual(pages(), [0, 1, 5]);
  await finish();
});

test("cancelling a queued lookup settles it while both native slots are still blocked", async () => {
  const { queries, calls, finish } = setup();
  void queries.requestPage(0);
  void queries.requestPage(1);
  await settle();
  let current = true, started = false;
  const lookup = queries.runLookup(() => current, async () => { started = true; return 42; });
  current = false;
  queries.cancelLookup();
  assert.equal(await lookup, undefined);
  assert.equal(started, false);
  assert.equal(calls.length, 2);
  await finish();
});

test("returning immediately to a dropped page keeps the replacement request until it completes", async () => {
  const { workspace, queries, show, calls, pages, finish } = setup();
  void queries.requestPage(0);
  void queries.requestPage(1);
  await settle();
  show(5);
  show(20);
  show(5);
  await settle();
  assert.equal(get(workspace.pendingPageCount), 5);
  calls[0].resolve();
  await settle();
  assert.deepEqual(pages(), [0, 1, 5]);
  assert.equal(get(workspace.pendingPageCount), 4, "Only the completed read has left the queue");
  const replacement = queries.requestPage(5);
  calls[2].resolve();
  await replacement;
  assert.equal(pages().filter(page => page === 5).length, 1);
  assert.ok(get(workspace.loadedPages).has(5));
  await finish();
});

test("a stale annotation prefetch yields its slot to the current visible page instead of retrying offscreen", async () => {
  const { show, calls, pages, finish } = setup();
  show(5);
  await settle();
  assert.deepEqual(pages(), [5, 6]);
  show(20);
  markAnnotationsChanged("queue-test");
  calls[1].resolve();
  await settle();
  assert.deepEqual(pages(), [5, 6, 20]);
  assert.equal(pages().filter((page) => page === 6).length, 1);
  await finish();
  forgetAnnotationVersion("queue-test");
});

function queryStateSetup(columns = ["c1"], hiddenColumns: string[] = []) {
  const calls: Array<{ args: QueryProjectRowsArgs; resolve: (count?: number, revision?: number, rowShift?: number, matching?: number[]) => void; reject: (message: string) => void }> = [];
  const state = queryFixture("query-state", columns, args => new Promise((resolve, reject) => {
    calls.push({ args, reject: message => reject(new Error(message)), resolve: (count = TOTAL, revision = 0, rowShift = 0, matching) => {
      const offset = args.offset ?? 0;
      const cells = Object.fromEntries((args.pageColumns ?? columns).map(column => {
        const text = column === "c1" ? args.search || "source" : column + " source";
        return [column, textCell(text)];
      }));
      resolve({ offset, rows: count > offset ? [{ row_index: offset + rowShift, cells,
        flag: "", memo: "", tags: [], bookmarked: Boolean(args.bookmarkedOnly) }] : [], total_rows: TOTAL,
        total_filtered_rows: count, annotated_total: 0, annotated_filtered: 0, annotation_revision: revision,
        ...(args.bookmarkedOnly ? { result_token: "rows-" + revision } : {}),
        ...(matching ? { matching_selected_row_ids: matching } : {}) });
    } });
  }), hiddenColumns);
  const filters = (search = "") => ({ ...emptyFilters(), search });
  return { ...state, calls, filters };
}

function queryPayload(args: QueryProjectRowsArgs) {
  const { requestId: _, ...payload } = args;
  return payload;
}

test("Retry after restoring a cancelled search refreshes analyses opened before the first page", async () => {
  const { workspace, queries, calls, filters } = queryStateSetup();
  workspace.observeAnnotations({ revision: 8 });
  workspace.invalidateViewRequests();
  queries.initialize({ ...filters(), flagFilter: "critical" }, 0);
  assert.ok(get(workspace.queryError)?.cancelled);
  const before = get(annotationVersions)["query-state"]?.all ?? 0;
  const retry = queries.retryFailedPage();
  await settle();
  calls[0].resolve(299, 9, 1);
  await retry;
  assert.equal(get(workspace.totalFilteredRows), 299);
  assert.equal(get(annotationVersions)["query-state"]?.all, before + 1);
  assert.equal(calls.length, 1);
  workspace.dispose();
  forgetAnnotationVersion("query-state");
});

test("a refresh joined to an in-flight page still reads the newer annotations", async () => {
  const { workspace, queries, calls } = queryStateSetup();
  workspace.observeAnnotations({ revision: 2 });
  const pending = queries.requestPage(0);
  await settle();
  workspace.requestAnnotationRefresh();
  calls[0].resolve(TOTAL, 2);
  await settle();
  assert.equal(calls.length, 2);
  calls[1].resolve(TOTAL, 3);
  await pending;
  assert.equal(workspace.annotationSnapshot().revision, 3);
  workspace.dispose();
  forgetAnnotationVersion("query-state");
});

test("a panel can detect an external update but only a published table page confirms it for edits", async () => {
  const { workspace, queries, calls } = queryStateSetup();
  const id = "query-state";
  const page = queries.requestPage(0);
  await settle();
  calls[0].resolve(TOTAL, 2);
  await page;
  const earlier = captureAnnotationReview(id);
  assert.equal(earlier()?.revision, 2);

  workspace.beginPanelRead(id)({ revision: 3 });
  const waiting = captureAnnotationReview(id);
  assert.equal(waiting(), null);
  const reload = queries.requestPage(0, true);
  await settle();
  calls[1].resolve(TOTAL, 3);
  await reload;
  assert.equal(earlier()?.revision, 2);
  assert.equal(waiting(), null);
  assert.equal(captureAnnotationReview(id)()?.revision, 3);

  markBulkAnnotationsChanged(id, { revision: 4, updated: 0 });
  assert.equal(captureAnnotationReview(id)(), null);
  const restored = queries.requestPage(0, true);
  await settle();
  calls[2].resolve(TOTAL, 3);
  await restored;
  assert.equal(captureAnnotationReview(id)()?.revision, 3);
  workspace.dispose();
  forgetAnnotationVersion(id);
});

test("a new annotation revision refreshes analyses once without invalidating fresh page reads", async () => {
  const { workspace, queries, calls, filters } = queryStateSetup();
  queries.initialize({ ...filters(), flagFilter: "critical" });
  const version = () => get(annotationVersions)["query-state"]?.all ?? 0;
  const before = version();
  const lastWrite = get(annotationChanges);
  const initial = queries.requestPage(0);
  await settle();
  calls[0].resolve(600, 8);
  await initial;
  assert.equal(version(), before + 1, "an analysis may have loaded before the first page");

  const next = Promise.all([queries.requestPage(1), queries.requestPage(2)]);
  await settle();
  calls[1].resolve(599, 9, 1);
  calls[2].resolve(599, 9, 1);
  await settle();
  assert.equal(calls.length, 3);
  await next;
  assert.equal(get(workspace.totalFilteredRows), 599);
  assert.deepEqual([...get(workspace.loadedPages)], [1, 2]);
  assert.equal(version(), before + 2, "concurrent pages from the same revision publish once");
  assert.equal(get(annotationChanges), lastWrite);
  workspace.dispose();
  forgetAnnotationVersion("query-state");
});

test("paging after an external bookmark change refreshes positions and selected membership", async () => {
  const { workspace, queries, calls, filters } = queryStateSetup();
  queries.initialize({ ...filters(), bookmarkedOnly: true });
  async function page(index: number, count: number, revision: number, shift: number, force = false) {
    const fetching = queries.requestPage(index, force);
    await settle();
    calls.at(-1)!.resolve(count, revision, shift);
    await fetching;
  }
  await page(0, 502, 8, 0);
  await page(1, 502, 8, 0);
  assert.deepEqual([...get(workspace.loadedPages)], [0, 1], "pages from the same snapshot stay cached");
  workspace.toggleRowSelection(0);
  workspace.toggleRowSelection(501);

  const olderRead = queries.requestPage(1, true);
  await settle();
  const oldResponse = calls.at(-1)!;
  // An external client removes the first bookmark. Every remaining row shifts.
  const changedPage = queries.requestPage(2);
  await settle();
  const changed = calls.at(-1)!;
  assert.equal(changed.args.selectedRowIds, undefined);
  assert.equal(get(workspace.resultToken), "rows-8");
  changed.resolve(501, 9, 1);
  await settle();
  const membershipCheck = calls.at(-1)!;
  assert.equal(membershipCheck.args.offset, 2 * PAGE_SIZE);
  assert.deepEqual(membershipCheck.args.selectedRowIds, [0, 501]);
  assert.equal(get(workspace.resultStatus), "pending", "analysis cannot use the old rows for the new revision");
  assert.equal(get(workspace.selectionNeedsValidation), true);
  workspace.toggleRowSelection(250);
  assert.deepEqual([...get(workspace.rowSelection).ids], [0, 501]);
  membershipCheck.resolve(501, 9, 1, [501]);
  await changedPage;
  assert.equal(get(workspace.resultToken), "rows-9");
  assert.equal(get(workspace.resultStatus), "ready");

  assert.deepEqual([...get(workspace.rowSelection).ids], [501]);
  assert.equal(get(workspace.selectionNeedsValidation), false);
  assert.deepEqual([...get(workspace.loadedPages)], [2]);
  assert.deepEqual([...get(workspace.positionToRowIndex)], [[500, 501]]);
  assert.deepEqual([...get(workspace.rowsCache).keys()], [501]);

  oldResponse.resolve(502, 8);
  await settle();
  assert.deepEqual([...get(workspace.loadedPages)], [2], "in-flight older pages cannot reintroduce stale data");
  const retry = calls.at(-1)!;
  assert.notEqual(retry, oldResponse);
  assert.equal(retry.args.offset, PAGE_SIZE);
  assert.equal(retry.args.selectedRowIds, undefined);
  retry.resolve(501, 9, 1);
  await olderRead;
  await page(0, 501, 9, 1);
  assert.deepEqual([...get(workspace.positionToRowIndex)], [[500, 501], [250, 251], [0, 1]]);

  const readsBeforeEmpty = calls.length;
  await page(2, 0, 10, 0, true);
  assert.equal(calls.length, readsBeforeEmpty + 1, "an empty result needs no membership read");
  assert.equal(get(workspace.rowSelection).ids.size, 0);
  assert.equal(get(workspace.selectionNeedsValidation), false);
  workspace.dispose();
});

test("changing date formats in another window invalidates every cached page", async () => {
  const { workspace, queries, calls } = queryStateSetup();
  const first = queries.requestPage(0);
  await settle();
  assert.deepEqual(calls[0].args.tableFormats, {});
  calls[0].resolve();
  await first;
  assert.equal(get(workspace.rowsCache).size, 1);
  const next = queries.requestPage(1);
  await settle();
  calls[1].reject(ERROR_MESSAGES.datetimeFormatsChanged);
  await next;
  assert.equal(get(workspace.queryError)?.reload, true);
  assert.equal(get(workspace.resultStatus), "unavailable");
  assert.equal(get(workspace.rowsCache).size, 0);
  queries.ensureRangeLoaded(0, 10);
  await settle();
  assert.equal(calls.length, 2);
  workspace.dispose();
});

test("an initial query failure has an unknown result count and a persistent reason until explicit Retry", async () => {
  const { workspace, queries, calls, notices } = queryStateSetup();
  const initial = queries.requestPage(4);
  await settle();
  assert.equal(get(workspace.appliedResultStatus), "pending");
  assert.equal(get(workspace.queryError), null);
  calls[0].reject("Could not read project data.");
  await initial;
  assert.equal(get(workspace.appliedResultStatus), "unavailable", "a failed query is not a successful empty result");
  assert.equal(get(workspace.totalRows), TOTAL, "the source count remains available");
  assert.deepEqual(get(workspace.queryError), { message: "Could not read project data.", page: 4 });
  for (let attempt = 0; attempt < 3; attempt++) queries.ensureRangeLoaded(1000, 1040);
  await settle();
  assert.equal(calls.length, 1, "a failed first query must not restart on every viewport update");
  const revision = queries.revision;
  const retry = queries.retryFailedPage();
  await settle();
  assert.equal(get(workspace.queryError), null);
  assert.equal(get(workspace.appliedResultStatus), "pending");
  assert.deepEqual(queryPayload(calls[1].args), queryPayload(calls[0].args));
  calls[1].resolve();
  await retry;
  assert.equal(queries.revision, revision, "retry keeps the query generation and requested page");
  assert.equal(get(workspace.appliedResultStatus), "ready");
  assert.equal(get(workspace.totalFilteredRows), TOTAL);
  assert.deepEqual(notices, ["Could not read project data."]);
  workspace.dispose();
});

function backoffSetup(t: TestContext) {
  const state = queryStateSetup();
  t.after(() => state.workspace.dispose());
  const timers = new Map<number, () => void>();
  let id = 0;
  t.mock.method(globalThis, "setTimeout", (callback: () => void) => {
    timers.set(++id, callback);
    return id;
  });
  t.mock.method(globalThis, "clearTimeout", (id: number) => timers.delete(id));
  return { ...state, timers };
}

async function blockedPage(t: TestContext) {
  const state = backoffSetup(t);
  const page = state.queries.requestPage(0);
  await settle();
  assert.equal(state.calls.length, 1);
  state.calls[0].reject(ERROR_MESSAGES.operationQueueFull);
  await settle();
  assert.equal(state.timers.size, 1);
  return { ...state, page };
}

test("a full operation queue retries the same page with the current engine message", async t => {
  const { workspace, calls, notices, timers, page } = await blockedPage(t);
  const [retry] = timers.values();
  retry();
  await settle();
  assert.equal(calls.length, 2);
  calls[1].resolve(17);
  await page;
  assert.equal(get(workspace.totalFilteredRows), 17);
  assert.equal(get(workspace.queryError), null);
  assert.deepEqual(notices, []);
});

for (const action of ["cancel", "dispose"]) {
  test(`${action} clears the full-queue retry timer and settles the pending page`, async t => {
    const { workspace, queries, calls, notices, timers, page } = await blockedPage(t);
    let settled = false;
    void page.then(() => { settled = true; });
    if (action === "cancel") {
      queries.cancelResult();
      assert.equal(get(workspace.appliedResultStatus), "unavailable");
      assert.equal(get(workspace.pendingPageCount), 0);
    } else {
      workspace.dispose();
    }
    assert.equal(timers.size, 0);
    await settle();
    assert.equal(settled, true);
    assert.equal(calls.length, 1);
    assert.deepEqual(notices, []);
  });
}

test("a viewport page waiting to retry a full queue is cancelled by a new visible range", async t => {
  const { workspace, queries, calls, notices, timers } = backoffSetup(t);
  workspace.appliedResultStatus.set("ready");
  workspace.totalFilteredRows.set(TOTAL);
  queries.ensureRangeLoaded(5 * PAGE_SIZE, 8 * PAGE_SIZE);
  for (let index = 0; index < 3; index++) {
    await settle();
    calls[index].reject(ERROR_MESSAGES.operationQueueFull);
  }
  await settle();
  assert.equal(calls.length, 3, "three visible pages entered backoff");
  assert.equal(timers.size, 3);
  const oldOffsets = new Set(calls.map(call => call.args.offset));
  queries.ensureRangeLoaded(20 * PAGE_SIZE, 23 * PAGE_SIZE);
  await settle();
  assert.equal(timers.size, 0,
    "the new range cancels old backoff timers because retrying pages are no longer running");
  for (let index = 3; index < 6; index++) {
    calls[index].resolve();
    await settle();
  }
  assert.ok(calls.slice(3).every(call => !oldOffsets.has(call.args.offset)),
    "cancelled pages never retry under the new viewport");
  assert.equal(calls.slice(3).length, 3);
  assert.deepEqual(notices, []);
});

test("Cancel retires the current search, keeps its scope and makes an explicit retry safe", async () => {
  const { workspace, queries, calls, notices, cancelled, filters } = queryStateSetup(["c1", "c2"], ["c2"]);
  const offset = 4 * PAGE_SIZE;
  const original = queries.applyFilters(filters("event"), false, false, offset);
  await settle();
  assert.equal(get(workspace.appliedResultStatus), "pending");
  queries.cancelResult();
  assert.deepEqual(cancelled, [calls[0].args.requestId]);
  assert.equal(get(workspace.appliedResultStatus), "unavailable");
  assert.equal(get(workspace.pendingPageCount), 0);
  assert.deepEqual(get(workspace.queryError), { page: 4, message: "Search canceled.", cancelled: true });
  assert.equal(get(workspace.appliedFilters).search, "event");

  workspace.hiddenColumns.set(new Set());
  queries.ensureRangeLoaded(offset, offset + 40);
  await settle();
  assert.equal(calls.length, 1, "projection changes and prefetch leave a canceled query idle");

  const retry = queries.retryFailedPage();
  await settle();
  assert.equal(calls[1].args.search, "event");
  assert.equal(calls[1].args.offset, offset);
  assert.deepEqual(calls[1].args.pageColumns, ["c1", "c2"]);
  calls[1].resolve(TOTAL, 0, 1);
  await retry;
  calls[0].resolve(TOTAL, 0, 10);
  await original;
  assert.equal(get(workspace.queryError), null);
  assert.equal(get(workspace.appliedResultStatus), "ready");
  assert.equal(get(workspace.positionToRowIndex).get(offset), offset + 1);
  assert.deepEqual(notices, []);

  const canceledAgain = queries.applyFilters(filters("new search"), true, false);
  await settle();
  queries.cancelResult();
  const edited = queries.applyFilters(filters("different search"), true, false);
  await settle();
  calls[2].reject("Cancelled.");
  await canceledAgain;
  calls[3].resolve(0);
  await edited;
  assert.equal(get(workspace.queryError), null);
  assert.equal(get(workspace.totalFilteredRows), 0);
  assert.equal(get(workspace.appliedResultStatus), "ready");
  workspace.dispose();
});

test("a failed changed query clears old rows, then a successful empty retry is distinguishable from failure", async () => {
  const { workspace, queries, calls, filters } = queryStateSetup();
  const original = queries.requestPage(0);
  await settle(); calls[0].resolve(21); await original;
  assert.equal(get(workspace.appliedResultStatus), "ready");
  assert.equal(get(workspace.rowsCache).size, 1);
  const changed = queries.applyFilters(filters("missing | term"), true, false);
  await settle();
  assert.equal(get(workspace.appliedResultStatus), "pending");
  assert.equal(get(workspace.totalFilteredRows), 0, "a new scope drops the old count before the next result is known");
  assert.equal(get(workspace.rowsCache).size, 0, "previous-query evidence cannot appear under the new filter");
  calls[1].reject("Invalid search expression.");
  await changed;
  assert.equal(get(workspace.appliedResultStatus), "unavailable");
  assert.equal(get(workspace.totalFilteredRows), 0, "a failed new query cannot leave the old spacer count behind");
  assert.deepEqual(get(workspace.queryError), { message: "Invalid search expression.", page: 0 });
  assert.equal(get(workspace.appliedFilters).search, "missing | term");
  const retry = queries.retryFailedPage();
  await settle();
  assert.equal(calls[2].args.search, "missing | term");
  calls[2].resolve(0); await retry;
  assert.equal(get(workspace.appliedResultStatus), "ready");
  assert.equal(get(workspace.totalFilteredRows), 0);
  assert.equal(get(workspace.rowsCache).size, 0);
  assert.equal(get(workspace.queryError), null, "a valid empty result has no failure reason");
  workspace.dispose();
});

test("a failed page retains known counts and good cached rows; unrelated page successes do not dismiss its error", async () => {
  const { workspace, queries, calls } = queryStateSetup();
  const first = queries.requestPage(0);
  await settle(); calls[0].resolve(); await first;
  const originalRow = get(workspace.rowsCache).get(0);
  const page = queries.requestPage(1);
  await settle(); calls[1].reject("Page unavailable."); await page;
  assert.equal(get(workspace.appliedResultStatus), "ready");
  assert.equal(get(workspace.totalFilteredRows), TOTAL);
  assert.equal(get(workspace.rowsCache).get(0), originalRow);
  assert.deepEqual(get(workspace.queryError), { message: "Page unavailable.", page: 1 });
  const other = queries.requestPage(2);
  await settle(); calls[2].resolve(); await other;
  assert.deepEqual(get(workspace.queryError), { message: "Page unavailable.", page: 1 });
  for (let attempt = 0; attempt < 3; attempt++) queries.ensureRangeLoaded(PAGE_SIZE, PAGE_SIZE + 40);
  await settle();
  assert.equal(calls.filter(call => call.args.offset === PAGE_SIZE).length, 1, "automatic prefetch cannot loop a failing page");
  const revision = queries.revision;
  const retry = queries.retryFailedPage();
  await settle();
  assert.deepEqual(queryPayload(calls[3].args), queryPayload(calls[1].args));
  calls[3].resolve(); await retry;
  assert.equal(get(workspace.queryError), null);
  assert.equal(get(workspace.rowsCache).get(0), originalRow, "Retry does not discard a valid cache");
  assert.equal(queries.revision, revision);
  assert.ok(get(workspace.loadedPages).has(0) && get(workspace.loadedPages).has(1));
  workspace.dispose();
});

test("one Retry restores the requested pages of a failed batch without repeating a separate recovery", async () => {
  const columns = Array.from({ length: 128 }, (_, i) => "c" + i);
  const { workspace, queries, calls } = queryStateSetup(columns);
  const first = queries.requestPage(0);
  await settle(); calls[0].resolve(); await first;
  workspace.hiddenColumns.set(new Set(columns.slice(1)));
  queries.ensureRangeLoaded(40, 65);
  await settle();
  assert.equal(calls[1].args.limit, PAGE_SIZE);
  calls[1].reject("Read failed");
  await settle();
  const recovered = queries.requestPage(1);
  await settle(); calls[2].resolve(); await recovered;
  assert.ok(get(workspace.queryError));
  const retry = queries.retryFailedPage();
  await settle();
  assert.deepEqual(calls.slice(2).map(({ args }) => args.offset), [50, 100]);
  calls[3].resolve(); await retry;
  assert.equal(get(workspace.queryError), null);
  assert.deepEqual([...get(workspace.loadedPages)], [0, 1, 2]);
  workspace.dispose();
});

test("failure while refreshing a known page preserves the previous result and retries the same page", async () => {
  const { workspace, queries, calls } = queryStateSetup();
  const first = queries.requestPage(0);
  await settle(); calls[0].resolve(17); await first;
  const oldRow = get(workspace.rowsCache).get(0);
  const refresh = queries.requestPage(0, true);
  await settle(); calls[1].reject("Refresh failed."); await refresh;
  assert.equal(get(workspace.appliedResultStatus), "ready");
  assert.equal(get(workspace.totalFilteredRows), 17);
  assert.equal(get(workspace.rowsCache).get(0), oldRow);
  const retry = queries.retryFailedPage();
  await settle();
  assert.equal(calls.length, 3, "a failed cached page must not suppress explicit Retry");
  calls[2].resolve(19); await retry;
  assert.equal(get(workspace.totalFilteredRows), 19);
  assert.equal(get(workspace.queryError), null);
  workspace.dispose();
});

for (const lateSuccess of [false, true]) {
  test(`a late old-query ${lateSuccess ? "success" : "failure"} cannot hide the current error or invent a count`, async () => {
    const { workspace, queries, calls, filters, notices } = queryStateSetup();
    const old = queries.requestPage(0);
    await settle();
    const current = queries.applyFilters(filters("new query"), true, false);
    await settle();
    calls[1].reject("Current query failed."); await current;
    if (lateSuccess) calls[0].resolve(7); else calls[0].reject("Old query failed.");
    await old;
    assert.equal(get(workspace.appliedResultStatus), "unavailable");
    assert.equal(get(workspace.rowsCache).size, 0);
    assert.deepEqual(get(workspace.queryError), { message: "Current query failed.", page: 0 });
    assert.deepEqual(notices, ["Current query failed."]);
    workspace.dispose();
  });
}

test("changing a failed query clears its error and establishes a fresh pending result", async () => {
  const { workspace, queries, calls, filters } = queryStateSetup();
  const failed = queries.applyFilters(filters("invalid"), true, false);
  await settle(); calls[0].reject("Invalid filter."); await failed;
  const corrected = queries.applyFilters(filters("valid"), true, false);
  await settle();
  assert.equal(get(workspace.queryError), null);
  assert.equal(get(workspace.appliedResultStatus), "pending");
  calls[1].resolve(3); await corrected;
  assert.equal(get(workspace.appliedResultStatus), "ready");
  assert.equal(get(workspace.totalFilteredRows), 3);
  assert.equal(get(workspace.queryError), null);
  workspace.dispose();
});

test("an unscoped rule preserves and reacts to Search in with empty search text", async () => {
  const { workspace, queries, calls, filters } = queryStateSetup();
  const condition = { kind: "and" as const, children: [
    { column: "", op: "contains" as const, values: ["needle"], negated: false },
    { column: "c1", op: "ne" as const, values: ["excluded"], negated: false },
  ] };
  queries.initialize({ ...filters(), condition, searchColumns: ["c1"] });
  const initial = queries.requestPage(0);
  await settle();
  assert.deepEqual(calls[0].args.searchColumns, ["c1"]);
  calls[0].resolve(3); await initial;
  const rescoped = queries.applyFilters({ ...filters(), condition, searchColumns: ["c2"] }, false, false);
  await settle();
  assert.equal(calls.length, 2);
  assert.deepEqual(calls[1].args.searchColumns, ["c2"]);
  calls[1].resolve(1); await rescoped;
  assert.equal(get(workspace.totalFilteredRows), 1);
  workspace.dispose();
});

test("visibility refreshes every cached page and retires old responses while preserving the applied investigation", async () => {
  const { workspace, queries, calls, notices, cancelled, filters } = queryStateSetup(["c1", "c2"], ["c2"]);
  queries.initialize({ ...filters("needle"), searchColumns: ["c2"] });
  const first = queries.requestPage(0);
  await settle(); calls[0].resolve(); await first;
  const offscreen = queries.requestPage(2);
  await settle(); calls[1].resolve(); await offscreen;
  const old = queries.requestPage(1);
  await settle();
  workspace.viewportHeight.set(160);
  workspace.scrollTop.set(PAGE_SIZE * get(workspace.rowHeight));
  workspace.scrollLeft.set(170);
  workspace.toggleRowSelection(0);
  const signature = queries.signature, revision = queries.revision;
  const applied = get(workspace.appliedFilters), top = get(workspace.scrollTop);
  workspace.hiddenColumns.set(new Set());
  await settle();
  assert.equal(queries.revision, revision, "presentation changes keep the membership revision used by navigation");
  assert.ok(cancelled.length > 0);
  assert.equal(queries.signature, signature);
  assert.equal(get(workspace.appliedFilters), applied);
  assert.equal(get(workspace.appliedResultStatus), "ready");
  assert.equal(get(workspace.totalFilteredRows), TOTAL);
  assert.deepEqual([...get(workspace.rowSelection).ids], [0]);
  assert.equal(get(workspace.scrollTop), top);
  assert.equal(get(workspace.scrollLeft), 170);
  assert.equal(get(workspace.rowsCache).size, 0, "offscreen pages with omitted cells must also be dropped");
  assert.equal(get(workspace.loadedPages).size, 0);
  assert.deepEqual(calls[3].args.pageColumns, ["c1", "c2"]);
  assert.equal(calls[3].args.offset, PAGE_SIZE, "the viewport page reloads instead of returning to the first page");
  assert.equal(calls[3].args.search, "needle");
  assert.deepEqual(calls[3].args.searchColumns, ["c2"], "search scope is independent of page projection");
  calls[3].resolve(); await settle();
  calls[2].resolve(); await old;
  assert.equal(get(workspace.rowsCache).get(PAGE_SIZE)?.displayCache.c2, "c2 source", "the old omitted-column response cannot overwrite new cells");
  assert.deepEqual([...get(workspace.loadedPages)], [1]);
  const revisited = queries.requestPage(2);
  await settle();
  assert.deepEqual(calls[4].args.pageColumns, ["c1", "c2"]);
  calls[4].resolve(); await revisited;
  assert.equal(get(workspace.rowsCache).get(PAGE_SIZE * 2)?.displayCache.c2, "c2 source");
  workspace.columnOrder.set(["c2", "c1"]);
  await settle();
  assert.equal(calls.length, 5, "reordering the same visible set does not reread evidence");
  workspace.hiddenColumns.set(new Set(["c2"])); await settle();
  workspace.hiddenColumns.set(new Set()); await settle();
  assert.equal(calls.length, 5, "hide and reveal reuse cells already held by every cached page");
  const omitted = queries.requestPage(3);
  workspace.hiddenColumns.set(new Set(["c2"]));
  await settle();
  assert.deepEqual(calls[5].args.pageColumns, ["c1"], "queued reads use the narrower projection at dispatch");
  workspace.hiddenColumns.set(new Set()); await settle();
  assert.deepEqual(calls[6].args.pageColumns, ["c2", "c1"]);
  calls[6].resolve(); await settle();
  calls[5].reject("Retired hidden projection failed"); await omitted; await settle();
  assert.equal(get(workspace.rowsCache).get(PAGE_SIZE)?.displayCache.c2, "c2 source");
  assert.equal(get(workspace.queryError), null);
  assert.deepEqual(notices, []);
  workspace.dispose();
});

test("narrowing a column window reuses settled pages but recovers unfinished or failed reads", async () => {
  const ids = Array.from({ length: 256 }, (_, i) => "c" + i);
  const { columns } = tableColumnLayout(ids, ids, [], undefined, 0);
  for (const state of ["ready", "pending", "failed"]) {
    const { workspace, queries, calls } = queryStateSetup(ids);
    const first = queries.requestPage(0);
    await settle(); calls[0].resolve(); await first;
    workspace.viewportHeight.set(160);
    workspace.scrollTop.set(PAGE_SIZE * get(workspace.rowHeight));
    workspace.columnWindow.set({ rendered: [columns[0], columns[59], columns[70]], fixedCount: 1 });
    await settle();
    assert.deepEqual(calls[1].args.pageColumns, [ids[0], ...ids.slice(32, 96)]);
    if (state === "ready") calls[1].resolve();
    if (state === "failed") calls[1].reject("Read failed");
    await settle();
    workspace.columnWindow.set({ rendered: [columns[0], columns[70]], fixedCount: 1 });
    await settle();
    assert.equal(calls.length, state === "ready" ? 2 : 3, state);
    if (state === "pending") calls[1].reject("Retired");
    calls[2]?.resolve();
    await settle();
    assert.equal(get(workspace.rowsCache).get(PAGE_SIZE)?.displayCache.c70, "c70 source");
    assert.equal(get(workspace.queryError), null);
    workspace.dispose();
  }
});

test("an empty visible projection stays explicit and disposed tabs ignore projection responses", async () => {
  const { workspace, queries, calls, notices } = queryStateSetup(["c1", "c2"]);
  const original = queries.requestPage(0);
  await settle(); calls[0].resolve(); await original;
  workspace.hiddenColumns.set(new Set(["c1", "c2"]));
  await settle();
  assert.equal(calls.length, 1, "hiding all columns leaves the query and existing cells untouched");
  const hidden = queries.requestPage(1); await settle();
  assert.deepEqual(calls[1].args.pageColumns, [], "all-hidden is distinct from the default saved visibility");
  workspace.hiddenColumns.set(new Set());
  await settle();
  assert.deepEqual(calls[2].args.pageColumns, ["c1", "c2"]);
  workspace.dispose();
  calls[2].resolve(); calls[1].reject("Old tab projection failed");
  await hidden; await settle();
  assert.equal(get(workspace.rowsCache).size, 0);
  assert.equal(get(workspace.pendingPageCount), 0);
  assert.deepEqual(notices, []);
});

for (const failed of [false, true]) {
  test(`visibility preserves an ${failed ? "errored" : "empty"} result until the next requested page`, async () => {
    const { workspace, queries, calls } = queryStateSetup(["c1", "c2"], ["c2"]);
    const initial = queries.requestPage(0);
    await settle();
    if (failed) calls[0].reject("Invalid search"); else calls[0].resolve(0);
    await initial;
    const error = get(workspace.queryError);
    workspace.hiddenColumns.set(new Set()); await settle();
    assert.equal(calls.length, 1, "a visibility edit cannot retry a failed query or rerun an empty result");
    assert.equal(get(workspace.queryError), error);
    assert.equal(get(workspace.appliedResultStatus), failed ? "unavailable" : "ready");
    const next = failed ? queries.retryFailedPage() : queries.requestPage(0, true);
    await settle();
    assert.deepEqual(calls[1].args.pageColumns, ["c1", "c2"]);
    calls[1].resolve(); await next;
    assert.equal(get(workspace.rowsCache).get(0)?.displayCache.c2, "c2 source");
    workspace.dispose();
  });
}

for (const queued of [false, true]) {
  test(`a visibility change preserves an ${queued ? "awaiting-slot" : "in-flight"} original-row Go`, async () => {
    const { workspace, queries, backend, calls, notices, cancelled } = queryStateSetup(["c1", "c2"], ["c2"]);
    const initial = queries.requestPage(0);
    await settle(); calls[0].resolve(); await initial;
    workspace.viewportHeight.set(160);
    let lookupId = "";
    let resolveLocate!: (result: LocateProjectRowResponse) => void;
    const locating = new Promise<LocateProjectRowResponse>(resolve => { resolveLocate = resolve; });
    backend.locateProjectRow = args => { lookupId = args.requestId!; return locating; };
    const navigation = createWorkspaceNavigation(workspace, queries, {
      backend, isReady: () => true,
      notify: message => notices.push(message),
    });
    const blocked: Promise<void>[] = [];
    if (queued) {
      blocked.push(queries.requestPage(1), queries.requestPage(2));
      await settle();
    }
    const position = PAGE_SIZE * 4;
    const moving = navigation.jumpToEnteredRow(position + 1);
    await settle();
    if (!queued) {
      assert.ok(lookupId);
      blocked.push(queries.requestPage(1));
      await settle();
    } else assert.equal(lookupId, "", "both native slots are occupied by page reads");
    const revision = queries.revision;
    workspace.hiddenColumns.set(new Set());
    await settle();
    assert.equal(queries.revision, revision);
    assert.equal(!!get(workspace.pendingJump), true, "presentation changes do not discard the requested navigation");
    if (queued) {
      calls[1].resolve(); await blocked[0]; await settle();
      assert.ok(lookupId, "the preserved Go waiter takes the next released slot");
    }
    assert.ok(!cancelled.includes(lookupId), "only obsolete page read IDs are cancelled");
    resolveLocate({ position, annotation_revision: 0, total_rows: TOTAL, total_filtered_rows: TOTAL });
    await moving;
    assert.ok(navigation.rowOffset() > 0 && navigation.rowOffset() <= position, "the original Go scrolls to the located evidence");
    assert.equal(!!get(workspace.pendingJump), false);
    assert.ok(!cancelled.includes(lookupId));
    assert.deepEqual(notices, []);
    workspace.dispose();
    for (const call of calls) call.resolve();
    await Promise.all(blocked); await settle();
  });
}
