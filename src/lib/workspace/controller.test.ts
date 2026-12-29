import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import type { Backend, LocateProjectRowResponse, QueryProjectRowsArgs, QueryProjectRowsResponse, UpdateFlagResult } from "../backend.ts";
import type { LoadProjectResponse, ProjectRow, QueryFilters } from "../types.ts";
import { normalizeRow, PAGE_SIZE } from "../table/state.ts";
import { createWorkspaceController } from "./controller.ts";
import { createWorkspaceQuery } from "./query.ts";
import { createWorkspaceNavigation } from "./navigation.ts";
import { createOwnedRequests } from "./requests.ts";
import { createWorkspaceAnnotationObserver } from "./annotations.ts";
import { annotationVersions, markAnnotationsChanged, markBulkAnnotationsChanged, forgetAnnotationVersion } from "../annotations/annotationVersions.ts";
import { maxScrollTop, virtualWindow } from "../table/virtualScroll.ts";
import { estimatePageBytes } from "../table/pageCache.ts";
import { createWorkspaceView } from "./view.ts";

const filters = (search = ""): QueryFilters => ({ search, flagFilter: "all", bookmarkedOnly: false, searchColumns: [], condition: null });
function detail(id: string, total = 5199): LoadProjectResponse {
  return {
    project: { meta: { description: null, source_sha256: null, source_file_name: null, source_format: null, source_size: null, source_path: null, created_with_version: "0.8.0", has_json_types: false, columns: [], id, name: id, created_at: "2026-11-11", total_records: total, flagged_records: 0 } },
    columns: ["c1"], column_max_chars: {}, column_kinds: {},
    iocs: [],
  };
}
function row(id: number, text = String(id)): ProjectRow {
  return { row_index: id, cells: { c1: { kind: "string", text, truncated: false, length: [...text].length } }, flag: "", memo: "", tags: [], bookmarked: false };
}
function response(offset = 0, rows = [row(offset)], total = 5199): QueryProjectRowsResponse {
  return { offset, rows, total_rows: total, total_filtered_rows: total, annotated_total: 0, annotated_filtered: 0, annotation_revision: 0 };
}
async function settle() { for (let step = 0; step < 8; step += 1) await Promise.resolve(); }
function setup(api: Partial<Backend> = {}, id = "a", total = 5199,
  options: Partial<Parameters<typeof createWorkspaceQuery>[1]> = {}) {
  const cancelled: string[] = [];
  const backend = {
    queryProjectRows: async (args: QueryProjectRowsArgs) => response(args.offset ?? 0, [row(args.offset ?? 0)], total),
    cancelRequest: async (id: string) => { cancelled.push(id); return 1; },
    ...api,
  } as Backend;
  const workspace = createWorkspaceController();
  workspace.backend.set(backend);
  workspace.projectDetail.set(detail(id, total));
  workspace.currentProjectId.set(id);
  workspace.setHistoryProject(id);
  workspace.viewportHeight.set(777);
  const errors: string[] = [];
  const queries = createWorkspaceQuery(workspace, {
    backend, isReady: () => true, restoreViewport: async () => {}, summary: () => {},
    notify: (message) => errors.push(message), ...options,
  });
  queries.initialize(filters());
  // Most controller scenarios begin with an already available result count.
  workspace.appliedResultStatus.set("ready");
  const createNavigation = (notify: (message: string) => void = assert.fail) =>
    createWorkspaceNavigation(workspace, queries, { backend, isReady: () => true, notify });
  return { workspace, queries, backend, cancelled, errors, createNavigation };
}

test("hiding columns batches adjacent pages in both directions without rereading rows for a jump", async () => {
  const columns = Array.from({ length: 128 }, (_, i) => "c" + (i + 1));
  const reads: number[][] = [];
  const total = 533;
  const { workspace, queries } = setup({
    queryProjectRows: async ({ offset = 0, limit = 0 }) => {
      reads.push([offset, limit]);
      return response(offset, Array.from({ length: Math.min(limit, total - offset) }, (_, i) => row(offset + i)), total);
    },
  });
  workspace.projectDetail.set({ ...detail("a", total), columns });
  queries.initialize(filters());
  await queries.requestPage(5);
  const original = get(workspace.rowsCache).get(250);
  workspace.hiddenColumns.set(new Set(columns));
  workspace.hiddenColumns.set(new Set(columns.slice(1)));
  await settle();
  assert.deepEqual(reads, [[250, 50]]);
  queries.ensureRangeLoaded(250, 280);
  assert.equal((await queries.readRowAtPosition(514))?.rowIndex, 514);
  queries.ensureRangeLoaded(510, 530);
  await settle();
  assert.deepEqual(reads, [[250, 50], [300, 250], [0, 250]]);
  assert.equal(get(workspace.rowsCache).get(250), original);
  assert.equal(get(workspace.positionToRowIndex).size, total);
  assert.equal(get(workspace.loadedPages).size, 11);
  assert.equal(get(workspace.pendingPageCount), 0);
  workspace.dispose();
});

test("investigation instances isolate conditions, sorting, history, selection and page payloads", () => {
  const a = setup({}, "a"), b = setup({}, "b");
  a.workspace.search.set("evidence A");
  a.workspace.filterByValue("c1", "first");
  a.workspace.recordAppliedCondition(10, get(a.workspace.conditionTree), 20);
  a.workspace.toggleSort("c1");
  a.workspace.toggleRowSelection(4000);
  a.workspace.registerLoadedPage(0, 0, [normalizeRow(row(4000, "secret A"))]);
  assert.equal(get(b.workspace.search), "");
  assert.equal(get(b.workspace.conditionTree).children.length, 0);
  assert.equal(get(b.workspace.canGoBack), false);
  assert.equal(get(b.workspace.sortKey), null);
  assert.equal(get(b.workspace.selectedCount), 0);
  assert.equal(get(b.workspace.rowsCache).size, 0);
  a.workspace.goBack();
  assert.equal(get(a.workspace.historyRestore)?.projectId, "a");
  assert.equal(get(b.workspace.historyRestore), null);
  a.workspace.dispose();
  assert.equal(get(a.workspace.rowsCache).size, 0);
  assert.equal(get(a.workspace.positionToRowIndex).size, 0);
  assert.equal(get(a.workspace.projectDetail), null);
  assert.equal(get(a.workspace.selectedCount), 0);
  assert.equal(get(a.workspace.backend), null);
  assert.equal(get(a.workspace.canGoBack), false);
  b.workspace.dispose();
});

test("a late annotation remains persisted by its backend but cannot repopulate a disposed investigation", async () => {
  const mutation = Promise.withResolvers<UpdateFlagResult>();
  const a = setup({ updateFlag: () => mutation.promise }, "a");
  const b = setup({}, "b");
  a.workspace.registerLoadedPage(0, 0, [normalizeRow(row(2))]);
  b.workspace.registerLoadedPage(0, 0, [normalizeRow(row(2, "B"))]);
  const updating = a.workspace.setFlag(get(a.workspace.rowsCache).get(2)!, "critical");
  assert.equal(get(a.workspace.rowsCache).get(2)?.flag, "critical");
  a.workspace.dispose();
  assert.deepEqual(a.cancelled, []); // Mutations are never owned by a read scope.
  mutation.resolve({ entry: null, revision: 1, changed: true, flaggedRecords: 100 });
  await updating;
  assert.equal(get(a.workspace.rowsCache).size, 0);
  assert.equal(get(b.workspace.rowsCache).get(2)?.cells.c1.text, "B");
  assert.equal(get(b.workspace.flaggedCount), 0);
  b.workspace.dispose();
});

test("read scope replacement and disposal cancel exact requests, even after an older completion", async () => {
  const reads = createOwnedRequests();
  const cancelled: string[] = [], started: string[] = [];
  const api = { cancelRequest: async (id: string) => { cancelled.push(id); return 1; } };
  const first = Promise.withResolvers<void>(), second = Promise.withResolvers<void>(), other = Promise.withResolvers<void>();
  const old = reads.run("histogram", api, (id) => { started.push(id); return first.promise; });
  const current = reads.run("histogram", api, (id) => { started.push(id); return second.promise; });
  const independent = reads.run("stats", api, (id) => { started.push(id); return other.promise; });
  assert.deepEqual(cancelled, [started[0]]);
  first.resolve(); await old;
  reads.dispose(); reads.dispose();
  assert.deepEqual(cancelled, started);
  second.resolve(); other.resolve();
  await Promise.all([current, independent]);
  await assert.rejects(reads.run("new", api, async () => {}), /disposed/);
});

test("query generations drain stale queued pages and ignore out-of-order successes and failures", async () => {
  const calls: Array<{ args: QueryProjectRowsArgs; gate: PromiseWithResolvers<QueryProjectRowsResponse> }> = [];
  const { workspace, queries, cancelled, errors } = setup({ queryProjectRows: (args) => {
    const gate = Promise.withResolvers<QueryProjectRowsResponse>(); calls.push({ args, gate }); return gate.promise;
  } });
  const oldFirst = queries.requestPage(0), oldSecond = queries.requestPage(1), oldQueued = queries.requestPage(2);
  await settle();
  assert.equal(calls.length, 2);
  const fresh = queries.applyFilters(filters("new result"), true, true);
  await Promise.all([oldFirst, oldSecond, oldQueued]);
  await settle();
  assert.equal(cancelled.length, 2);
  assert.equal(calls.length, 3, "cancelled reads release both slots before their IPC replies");
  assert.equal(calls[2].args.search, "new result");
  assert.equal(get(workspace.appliedResultStatus), "pending");
  calls[2].gate.resolve(response(0, [row(77, "fresh")], 1));
  await fresh;
  calls[1].gate.reject(new Error("stale failure"));
  calls[0].gate.resolve(response(0, [row(0, "stale")], 2));
  await settle();
  assert.deepEqual([...get(workspace.rowsCache).keys()], [77]);
  assert.deepEqual([...get(workspace.positionToRowIndex)], [[0, 77]]);
  assert.equal(get(workspace.totalFilteredRows), 1);
  assert.equal(get(workspace.appliedResultStatus), "ready");
  assert.deepEqual(errors, []);
  workspace.dispose();
});

test("disposing a workspace settles queued reads, cancels active jobs, and cannot retain late row payloads", async () => {
  const gates: Array<PromiseWithResolvers<QueryProjectRowsResponse>> = [];
  const { workspace, queries, cancelled } = setup({ queryProjectRows: () => {
    const gate = Promise.withResolvers<QueryProjectRowsResponse>(); gates.push(gate); return gate.promise;
  } });
  const first = queries.requestPage(0), second = queries.requestPage(1), queued = queries.requestPage(2);
  await settle();
  workspace.dispose();
  await Promise.all([first, second, queued]);
  assert.equal(cancelled.length, 2);
  gates.forEach((gate) => gate.resolve(response()));
  await settle();
  assert.equal(get(workspace.rowsCache).size, 0);
  assert.equal(get(workspace.pendingPageCount), 0);
});

test("a current query failure ends loading without losing the evidence row count", async () => {
  const { workspace, queries, errors } = setup({ queryProjectRows: async () => { throw "disk read failed"; } });
  await queries.applyFilters(filters("failure"), true, true);
  assert.equal(get(workspace.totalRows), 5199);
  assert.equal(get(workspace.totalFilteredRows), 0);
  assert.equal(get(workspace.appliedResultStatus), "unavailable");
  assert.equal(get(workspace.pendingPageCount), 0);
  assert.deepEqual(errors, ["disk read failed"]);
  workspace.dispose();
});

test("real navigation controller resolves original IDs after sorting and never removes a filter", async () => {
  for (const total of [5199, 2_000_000]) {
    const lookups: Array<{ rowIndex: number; flagFilter?: unknown }> = [];
    const { workspace, createNavigation } = setup({
      locateProjectRow: async (args) => {
        lookups.push(args);
        return { position: args.rowIndex === 10 ? null : total - 100, annotation_revision: 0, total_rows: total, total_filtered_rows: total };
      },
      queryProjectRows: async ({ offset = 0 }) => response(offset,
        Array.from({ length: Math.min(PAGE_SIZE, total - offset) }, (_, index) => {
          const position = offset + index;
          return row(position === total - 100 ? 76 : position);
        }), total),
    }, "navigate", total);
    workspace.totalFilteredRows.set(total);
    workspace.flagFilter.set("critical");
    workspace.sortKey.set("c1");
    workspace.sortDirection.set("desc");
    const notices: string[] = [];
    const navigation = createNavigation(message => notices.push(message));
    await navigation.jumpToEnteredRow(77);
    assert.equal(lookups[0].rowIndex, 76);
    assert.equal(lookups[0].flagFilter, "critical");
    const geometry = virtualWindow(get(workspace.scrollTop), total, 777, 8);
    assert.ok(geometry.start <= total - 100 && geometry.end > total - 100);
    await navigation.jumpToEnteredRow(11);
    assert.match(notices[0], /not in the current filtered result/);
    assert.equal(get(workspace.flagFilter), "critical");
    navigation.jumpToFirstRow();
    assert.equal(navigation.rowOffset(), 0);
    navigation.jumpToLastRow();
    assert.equal(virtualWindow(get(workspace.scrollTop), total, 777, 8).end, total);
    assert.ok(get(workspace.pendingPageCount) <= 3);
    await settle();
    assert.ok([...get(workspace.loadedPages)].every((page) => Number.isInteger(page) && page * PAGE_SIZE < total));
    workspace.dispose();
  }
});

async function setupPendingJump() {
  const old = Promise.withResolvers<LocateProjectRowResponse>();
  const located = (position: number) => ({ position, annotation_revision: 0, total_rows: 5199, total_filtered_rows: 5199 });
  const { workspace, queries, backend, cancelled, createNavigation } = setup({
    queryProjectRows: async ({ offset = 0 }) => response(offset, [row(offset), row(offset + 1)]),
    locateProjectRow: async ({ rowIndex }) => rowIndex === 120 ? old.promise : located(rowIndex),
  });
  const navigation = createNavigation();
  await queries.requestPage(0);
  return { workspace, navigation, backend, queries, cancelled, old, located };
}

test("retiring group results cancels only their own row lookup and ignores its late response", async () => {
  const { workspace, navigation, cancelled, old, located } = await setupPendingJump();
  const group = new AbortController();
  const pending = navigation.jumpToResultRow({ rowIndex: 120, signal: group.signal });
  await settle();
  group.abort();
  assert.equal(get(workspace.pendingJump), null);
  assert.equal(cancelled.length, 1);
  assert.equal(await navigation.jumpToResultRow({ rowIndex: 1, signal: new AbortController().signal }), true);
  old.resolve(located(120));
  await pending;
  assert.deepEqual(get(navigation.location), { rowIndex: 1, bookmark: false });
  assert.equal(navigation.rowOffset(), 0);
  workspace.dispose();
});

test("unfiltered row links wait for the destination page before scrolling or marking it", async () => {
  const { workspace, navigation, backend, queries } = await setupPendingJump();
  await queries.requestPage(1);
  workspace.resetPageCache(true);
  assert.equal(get(workspace.positionToRowIndex).get(PAGE_SIZE), PAGE_SIZE);
  const page = Promise.withResolvers<QueryProjectRowsResponse>();
  backend.queryProjectRows = () => page.promise;
  const pending = navigation.jumpToResultRow({ rowIndex: PAGE_SIZE, signal: new AbortController().signal });
  await settle();
  assert.equal(navigation.rowOffset(), 0);
  assert.equal(get(navigation.location), null);
  page.reject(new Error("Could not read destination"));
  await pending;
  assert.equal(navigation.rowOffset(), 0);
  assert.equal(get(navigation.location), null);
  backend.queryProjectRows = async () => response(PAGE_SIZE, [row(PAGE_SIZE)]);
  assert.equal(await navigation.jumpToSourceRow(PAGE_SIZE), true);
  assert.equal(get(navigation.location)?.rowIndex, PAGE_SIZE);
  workspace.dispose();
});

test("a source jump supersedes a pending Go even if its cancelled lookup completes", async () => {
  const { workspace, navigation, cancelled, old, located } = await setupPendingJump();
  const pending = navigation.jumpToEnteredRow(121);
  await settle();
  assert.equal(await navigation.jumpToSourceRow(1), true);
  assert.equal(cancelled.length, 1);
  old.resolve(located(120));
  await pending;
  assert.equal(get(navigation.location)?.rowIndex, 1);
  assert.equal(navigation.rowOffset(), 0);
  workspace.dispose();
});

test("Go refreshes external annotations once even when the target is filtered out", async () => {
  let revision = 0, reads = 0;
  const hold = Promise.withResolvers<void>();
  const { workspace, queries, createNavigation } = setup({
    locateProjectRow: async ({ rowIndex }) => ({ position: rowIndex === 0 ? 0 : null, annotation_revision: revision, total_rows: 2, total_filtered_rows: 1 }),
    queryProjectRows: async () => {
      const page = { ...response(0, [{ ...row(0), bookmarked: revision % 2 === 1 }], 2), total_filtered_rows: 1, annotation_revision: revision };
      if (++reads === 3) await hold.promise;
      return page;
    },
  }, "external-bookmark", 2);
  const notices: string[] = [];
  const navigation = createNavigation(message => notices.push(message));
  await queries.requestPage(0);
  revision++;
  assert.equal(await navigation.jumpToEnteredRow(1), true);
  assert.equal(get(workspace.rowsCache).get(0)?.bookmarked, true);
  assert.equal(await navigation.jumpToEnteredRow(1), true);
  assert.equal(reads, 2);
  const pending = queries.requestPage(0, true);
  await settle();
  assert.equal(reads, 3);
  revision++;
  const jump = navigation.jumpToEnteredRow(1);
  await settle();
  hold.resolve();
  await pending;
  assert.equal(await jump, true);
  assert.equal(get(workspace.rowsCache).get(0)?.bookmarked, false);
  assert.equal(reads, 4, "retry the older in-flight page once");
  revision++;
  await navigation.jumpToEnteredRow(2);
  await settle();
  assert.match(notices[0], /not in the current filtered result/);
  assert.equal(reads, 5);
  assert.equal(get(workspace.rowsCache).get(0)?.bookmarked, true);
  workspace.dispose();
});

for (const scenario of ["growing result", "same size", "move after lookup", "oversized page"] as const) {
  test(`Go checks bookmark membership in the delivered page after an external update: ${scenario}`, async () => {
    const total = 900, rowId = 450;
    const ids = Array.from({ length: total }, (_, index) => index);
    const growing = scenario === "growing result" || scenario === "oversized page";
    const racing = scenario === "move after lookup";
    const startPage = scenario === "same size" ? 1 : 0;
    let bookmarked = growing ? [0] : ids.slice(0, 600);
    let revision = 1;
    const changeMembership = () => {
      bookmarked = growing ? ids.slice(0, 600) : racing ? ids.slice(275, 875) : ids.slice(200, 800);
      revision = 2;
    };
    const offsets: number[] = [];
    const notices: string[] = [];
    let lookups = 0;
    const oversizedMemo = scenario === "oversized page" ? "n".repeat(70 * 1024) : "";
    const { workspace, queries, createNavigation } = setup({
      queryProjectRows: async ({ offset = 0 }) => {
        offsets.push(offset);
        const rows = bookmarked.slice(offset, offset + PAGE_SIZE)
          .map(id => ({ ...row(id), memo: revision === 2 ? oversizedMemo : "" }));
        return { ...response(offset, rows, total), total_filtered_rows: bookmarked.length, annotation_revision: revision };
      },
      locateProjectRow: async args => {
        const position = bookmarked.indexOf(args.rowIndex);
        const result = { position: position < 0 ? null : position, annotation_revision: revision, total_rows: total, total_filtered_rows: bookmarked.length };
        if (++lookups === 1 && racing) changeMembership();
        return result;
      },
    }, `external-go-${scenario}`, total);
    workspace.bookmarkedOnly.set(true);
    queries.initialize({ ...filters(), bookmarkedOnly: true });
    await queries.requestPage(startPage);
    if (!racing) changeMembership();
    const navigation = createNavigation(message => notices.push(message));
    assert.equal(await navigation.jumpToEnteredRow(rowId + 1), true);
    const position = bookmarked.indexOf(rowId);
    const geometry = virtualWindow(get(workspace.scrollTop), bookmarked.length, get(workspace.viewportHeight), get(workspace.rowHeight));
    assert.ok(geometry.start <= position && geometry.end > position);
    assert.equal(get(workspace.totalFilteredRows), bookmarked.length);
    if (oversizedMemo) assert.ok(get(workspace.pageSize) < PAGE_SIZE);
    assert.equal(get(workspace.positionToRowIndex).get(position), rowId);
    assert.equal(lookups, racing ? 2 : 1);
    assert.deepEqual(offsets, racing ? [0, PAGE_SIZE, 0] : [startPage * PAGE_SIZE, PAGE_SIZE]);
    if (!oversizedMemo) {
      const nativeReads = offsets.length;
      assert.equal(await navigation.jumpToEnteredRow(rowId + 1), true);
      assert.equal(offsets.length, nativeReads, "the correct position already cached needs no reread");
    }
    assert.deepEqual(notices, []);
    workspace.dispose();
  });
}

test("choosing a bookmark clears only the bookmark filter and opens the row in context", async () => {
  const total = 5199;
  const lookups: Array<Parameters<Backend["locateProjectRow"]>[0]> = [];
  const { workspace, queries, createNavigation } = setup({
    locateProjectRow: async (args) => {
      lookups.push(args);
      return { position: 267, annotation_revision: 0, total_rows: total, total_filtered_rows: total };
    },
    queryProjectRows: async ({ offset = 0 }) => response(offset,
      Array.from({ length: Math.min(PAGE_SIZE, total - offset) }, (_, index) => {
        const position = offset + index;
        return position === 267 ? { ...row(100), bookmarked: true } : row(position);
      }), total),
  }, "bookmark-context", total);
  workspace.observeAnnotations({ revision: 0 });
  workspace.totalFilteredRows.set(5);
  workspace.search.set(" needle ");
  workspace.searchColumns.set(["c1"]);
  workspace.flagFilter.set("critical");
  workspace.filterByValue("c1", "in scope");
  workspace.sortKey.set("c1");
  workspace.sortDirection.set("desc");
  workspace.bookmarkedOnly.set(true);
  const notices: string[] = [];
  const navigation = createNavigation(message => notices.push(message));

  let restoredTop = -1;
  await navigation.jumpToBookmark(100, (top, context) => {
    restoredTop = top;
    workspace.bookmarkedOnly.set(false);
    return queries.applyFilters({
      ...filters("needle"), flagFilter: "critical", searchColumns: ["c1"], condition: get(workspace.conditionPayload),
    }, false, false, top, context);
  });

  const [{ requestId, ...lookup }] = lookups;
  assert.equal(typeof requestId, "string");
  assert.deepEqual(lookup, {
    projectId: "bookmark-context", rowIndex: 100, search: "needle", searchColumns: ["c1"],
    flagFilter: "critical", condition: get(workspace.conditionPayload),
    sortKey: "c1", sortDirection: "desc", bookmarkedOnly: false,
  });
  assert.equal(restoredTop, 267 - Math.floor(get(workspace.viewportHeight) / get(workspace.rowHeight) / 2));
  assert.equal(navigation.rowOffset(), restoredTop);
  assert.deepEqual(get(navigation.location), { rowIndex: 100, bookmark: true }, "highlight follows the original row ID, not the result position");
  assert.equal(get(workspace.search), " needle ");
  assert.equal(get(workspace.bookmarkedOnly), false);
  assert.deepEqual(notices, []);
  workspace.dispose();
});

test("original-row jumps replace cached pages when an external datetime setting changes the order", async () => {
  let order = [0, 1, 2];
  let reads = 0;
  const { workspace, queries, createNavigation } = setup({
    locateProjectRow: async ({ rowIndex }) => ({
      position: order.indexOf(rowIndex), annotation_revision: 0, total_rows: 3, total_filtered_rows: 3, result_token: order.join(),
    }),
    queryProjectRows: async () => {
      reads += 1;
      return { ...response(0, order.map(id => row(id)), 3), result_token: order.join() };
    },
  }, "datetime-jump", 3);
  workspace.sortKey.set("c1");
  queries.initialize(filters());
  await queries.requestPage(0);
  const navigation = createNavigation();
  order = [1, 0, 2];
  assert.equal(await navigation.jumpToEnteredRow(1), true);
  assert.equal(get(workspace.positionToRowIndex).get(1), 0);
  assert.equal(await navigation.jumpToEnteredRow(1), true);
  assert.equal(reads, 2);
  workspace.dispose();
});

test("a jump to a removed bookmark refreshes the filtered result before reporting the missing row", async () => {
  let ids = [0, 1];
  const { workspace, queries, createNavigation } = setup({
    locateProjectRow: async () => ({
      position: null, annotation_revision: 0, total_rows: 2, total_filtered_rows: ids.length, result_token: ids.join(),
    }),
    queryProjectRows: async ({ selectedRowIds }) => ({
      ...response(0, ids.map(id => row(id)), 2), total_filtered_rows: ids.length, result_token: ids.join(),
      matching_selected_row_ids: selectedRowIds?.filter(id => ids.includes(id)),
    }),
  }, "removed-bookmark", 2);
  workspace.bookmarkedOnly.set(true);
  queries.initialize({ ...filters(), bookmarkedOnly: true });
  await queries.requestPage(0);
  workspace.toggleRowSelection(0);
  workspace.toggleRowSelection(1);
  const notices: string[] = [];
  const navigation = createNavigation(message => notices.push(message));
  ids = [1];
  await navigation.jumpToEnteredRow(1);
  assert.match(notices[0], /not in the current filtered result/);
  assert.equal(get(workspace.totalFilteredRows), 1);
  assert.deepEqual([...get(workspace.positionToRowIndex)], [[0, 1]]);
  assert.deepEqual([...get(workspace.rowSelection).ids], [1]);
  workspace.dispose();
});

test("a missing bookmark leaves bookmarked-only filtering and the viewport intact", async () => {
  const { workspace, createNavigation } = setup({
    locateProjectRow: async () => ({ position: null, annotation_revision: 0, total_rows: 5199, total_filtered_rows: 100, result_token: "context" }),
  }, "missing-bookmark");
  workspace.totalFilteredRows.set(30);
  workspace.resultToken.set("bookmarks");
  workspace.bookmarkedOnly.set(true);
  const notices: string[] = [];
  const navigation = createNavigation(message => notices.push(message));

  await navigation.jumpToBookmark(100, async () => assert.fail("no context to open"));
  assert.equal(get(workspace.bookmarkedOnly), true);
  assert.equal(get(workspace.resultToken), "bookmarks");
  assert.equal(get(workspace.scrollTop), 0);
  assert.equal(get(navigation.location), null);
  assert.match(notices[0], /not in the current filtered result/);
  workspace.dispose();
});

test("a supplied context page is reused only when it matches the applied request", async () => {
  let calls = 0;
  const { workspace, queries } = setup({
    queryProjectRows: async ({ offset = 0 }) => {
      calls += 1;
      return { ...response(offset, [row(offset, "fresh")], 5199), result_token: "fresh" };
    },
  });
  const fresh = () => ({ ...response(0, [row(0, "fresh")], 5199), result_token: "fresh" });
  const context = { position: 0, projectId: "a", querySignature: workspace.querySignature(filters()), resultToken: "fresh" };
  for (const initial of [
    { ...context, page: { ...fresh(), offset: PAGE_SIZE } },
    { ...context, page: { ...fresh(), rows: Array.from({ length: PAGE_SIZE + 1 }, (_, index) => row(index)) } },
    { ...context, page: { ...fresh(), rows: [{ ...row(0), cells: { ...row(0).cells, c2: row(0).cells.c1 } }] } },
    { ...context, page: { ...fresh(), result_token: "stale" } },
    { ...context, page: fresh(), querySignature: workspace.querySignature(filters("other")) },
    { ...context, page: fresh(), projectId: "other" },
  ]) {
    calls = 0;
    await queries.applyFilters(filters(), false, true, 0, initial);
    assert.equal(calls, 1);
    assert.equal(get(workspace.rowsCache).get(0)?.cells.c1.text, "fresh");
    assert.equal(get(workspace.resultToken), "fresh");
  }
  calls = 0;
  const reused = { ...response(0, [row(0, "reused")], 5199), result_token: "fresh" };
  await queries.applyFilters(filters(), false, true, 0, { ...context, page: reused });
  assert.equal(calls, 0, "a matching context page needs no second read");
  assert.equal(get(workspace.rowsCache).get(0)?.cells.c1.text, "reused");
  workspace.dispose();
});

test("the destination page confirms a bookmark before leaving bookmarked rows, even after a matching lookup", async () => {
  for (const [bookmarked, revision] of [[true, 2], [false, 2], [false, 1]] as const) {
    const id = "bookmark-updated";
    const lookup = Promise.withResolvers<LocateProjectRowResponse>();
    const reads: number[] = [];
    const { workspace, queries, errors, createNavigation } = setup({
      locateProjectRow: () => lookup.promise,
      queryProjectRows: async ({ offset = 0, bookmarkedOnly }) => {
        if (!bookmarkedOnly) reads.push(offset);
        return { ...response(offset, [{ ...row(offset), bookmarked }]), annotation_revision: 2 };
      },
    }, id);
    workspace.observeAnnotations({ revision: 1 });
    workspace.bookmarkedOnly.set(true);
    queries.initialize({ ...filters(), bookmarkedOnly: true });
    workspace.appliedResultStatus.set("ready");
    workspace.totalFilteredRows.set(2);
    const navigation = createNavigation(message => errors.push(message));
    const moving = navigation.jumpToBookmark(500, (top, context) => {
      workspace.bookmarkedOnly.set(false);
      return queries.applyFilters(filters(), false, false, top, context);
    });
    await settle();
    if (bookmarked) markAnnotationsChanged(id, { previousFlag: "", flag: "critical", bookmarked: false, bookmarkChanged: false, tagsChanged: false }, { revision: 2 });
    lookup.resolve({ position: 500, total_rows: 5199, total_filtered_rows: 5199, annotation_revision: revision });
    assert.equal(await moving, bookmarked ? true : undefined);
    assert.deepEqual(reads, [500], "the verified context page is reused");
    assert.equal(get(workspace.bookmarkedOnly), !bookmarked);
    if (bookmarked) assert.deepEqual(errors, []);
    else {
      assert.match(errors[0], /no longer bookmarked/);
      assert.equal(get(workspace.scrollTop), 0);
    }
    workspace.dispose();
    forgetAnnotationVersion(id);
  }
});

test("new row actions supersede both stages of a bookmark jump without leaving the filtered view", async () => {
  for (const action of ["select", "select all", "open detail"] as const) {
    const lookup = Promise.withResolvers<LocateProjectRowResponse>();
    const context = Promise.withResolvers<QueryProjectRowsResponse>();
    let activeId: string | undefined;
    const { workspace, queries, cancelled, errors, createNavigation } = setup({
      locateProjectRow: args => { activeId = args.requestId; return lookup.promise; },
      queryProjectRows: args => { activeId = args.requestId; return context.promise; },
    });
    workspace.bookmarkedOnly.set(true);
    queries.initialize({ ...filters(), bookmarkedOnly: true });
    workspace.appliedResultStatus.set("ready");
    workspace.totalFilteredRows.set(2);
    const navigation = createNavigation(message => errors.push(message));
    const jump = navigation.jumpToBookmark(500, async () => assert.fail("must keep the bookmark filter"));
    const result = { position: 500, total_rows: 5199, total_filtered_rows: 5199, annotation_revision: 0 };
    await settle();
    const lookupId = activeId;
    assert.ok(lookupId);
    if (action !== "select") {
      lookup.resolve(result);
      await settle();
      assert.notEqual(activeId, lookupId);
    }
    if (action === "select") workspace.toggleRowSelection(3);
    else if (action === "select all") workspace.selectAllRows(true);
    else workspace.openCell("a", "c1", normalizeRow(row(3)));
    assert.deepEqual(cancelled, [activeId]);
    await jump;
    lookup.resolve(result);
    context.resolve(response(500, [{ ...row(500), bookmarked: true }]));
    await settle();
    assert.equal(get(workspace.bookmarkedOnly), true);
    assert.equal(get(workspace.totalFilteredRows), 2);
    assert.equal(get(workspace.scrollTop), 0, "the newer action owns the viewport");
    if (action === "open detail") assert.equal(get(workspace.expandedCell)?.rowIndex, 3);
    else assert.equal(get(workspace.selectedCount), action === "select" ? 1 : 2);
    assert.deepEqual(errors, []);
    workspace.dispose();
  }
});

test("a bookmark lookup cannot move the view after the query scope changes", async () => {
  const lookup = Promise.withResolvers<LocateProjectRowResponse>();
  const { workspace, queries, cancelled, createNavigation } = setup({
    locateProjectRow: () => lookup.promise,
  }, "stale-bookmark-navigation");
  workspace.totalFilteredRows.set(5199);
  workspace.bookmarkedOnly.set(true);
  const notices: string[] = [];
  const navigation = createNavigation(message => notices.push(message));

  const moving = navigation.jumpToBookmark(100, async () => assert.fail("stale context must not open"));
  await settle();
  assert.equal(!!get(workspace.pendingJump), true);
  workspace.search.set("replacement");
  const updating = queries.applyFilters(filters("replacement"), false, false);
  lookup.resolve({ position: 5000, annotation_revision: 0, total_rows: 5199, total_filtered_rows: 5199 });
  await Promise.all([moving, updating]);
  assert.equal(get(workspace.scrollTop), 0);
  assert.equal(!!get(workspace.pendingJump), false);
  assert.equal(cancelled.length, 1);
  assert.deepEqual(notices, []);
  workspace.dispose();
});

test("First/Last cancel their replaced Go request without cancelling independent page reads", async () => {
  for (const last of [false, true]) {
    const locating = Promise.withResolvers<LocateProjectRowResponse>();
    const page = Promise.withResolvers<QueryProjectRowsResponse>();
    let lookupId = "", pageId = "";
    const { workspace, queries, cancelled, createNavigation } = setup({
      locateProjectRow: (args) => { lookupId = args.requestId!; return locating.promise; },
      queryProjectRows: (args) => { pageId = args.requestId!; return page.promise; },
    });
    workspace.totalFilteredRows.set(5199);
    const navigation = createNavigation(() => {});
    const go = navigation.jumpToEnteredRow(4000);
    const loading = queries.requestPage(1);
    await settle();
    assert.ok(lookupId && pageId);
    if (last) navigation.jumpToLastRow();
    else navigation.jumpToFirstRow();
    assert.deepEqual(cancelled, [lookupId]);
    assert.equal(!!get(workspace.pendingJump), false);
    const boundary = get(workspace.scrollTop);
    locating.resolve({ position: 3999, annotation_revision: 0, total_rows: 5199, total_filtered_rows: 5199 });
    page.resolve(response(PAGE_SIZE));
    await Promise.all([go, loading]);
    assert.equal(get(workspace.scrollTop), boundary, "a cancelled Go must not move away from the boundary");
    assert.deepEqual(cancelled, [lookupId]);
    await settle();
    workspace.dispose();
  }
});

test("tab snapshots use native viewport offsets before a queued render frame publishes its stores", () => {
  const { workspace, queries, backend, createNavigation } = setup();
  workspace.totalFilteredRows.set(5199);
  const viewport = { isConnected: true, scrollTop: 3207, scrollLeft: 700 } as HTMLDivElement;
  workspace.bodyScrollEl.set(viewport);
  assert.equal(get(workspace.scrollTop), 0);
  const navigation = createNavigation(() => {});
  const view = createWorkspaceView(workspace, {
    backend, isReady: () => true, logicalRow: navigation.rowOffset,
    scrollLeft: () => get(workspace.bodyScrollEl)?.scrollLeft ?? get(workspace.scrollLeft),
    signature: () => queries.signature, notify: () => {},
  });
  const snapshot = view.snapshotSession()!;
  assert.equal(snapshot.view.logicalRow, 100);
  assert.equal(snapshot.history.entries.at(-1)?.offset, 100);
  assert.equal(snapshot.scrollLeft, 700);
  navigation.jumpToFirstRow();
  assert.equal(viewport.scrollTop, 0);
  workspace.dispose();
});

test("restored annotation baselines cannot supersede a slow first query and discard its saved position", async () => {
  const projectId = "slow-restored-query";
  markBulkAnnotationsChanged(projectId);
  const gate = Promise.withResolvers<QueryProjectRowsResponse>();
  let calls = 0;
  const { workspace, queries, cancelled } = setup({ queryProjectRows: () => { calls += 1; return gate.promise; } }, projectId);
  workspace.currentProjectId.set(null);
  const observer = createWorkspaceAnnotationObserver(workspace, () => { void queries.applyFilters(filters(), false, true); });
  workspace.currentProjectId.set(projectId);
  workspace.scrollTop.set(6624);
  observer.initialize();
  workspace.appliedResultStatus.set("pending");
  const initial = queries.requestPage(0);
  await settle();
  assert.equal(calls, 1);
  assert.deepEqual(cancelled, [], "an existing bulk revision must not cancel the slow initial query");
  gate.resolve({ ...response(0), total_filtered_rows: 330 });
  await initial;
  assert.equal(get(workspace.scrollTop), 6624);
  assert.equal(get(workspace.totalFilteredRows), 330);
  assert.equal(get(workspace.appliedResultStatus), "ready");
  markBulkAnnotationsChanged(projectId);
  await settle();
  assert.equal(calls, 2, "a later real bulk mutation must still refresh the active case");
  workspace.dispose();
  forgetAnnotationVersion(projectId);
});


test("empty or whitespace search scope changes preserve cached pages, selection, position and saved picker scope", async () => {
  const requests: QueryProjectRowsArgs[] = [];
  const { workspace, queries, backend, cancelled } = setup({ queryProjectRows: async (args) => {
    requests.push(args); return response(args.offset ?? 0);
  } });
  await queries.requestPage(0);
  workspace.scrollTop.set(640); workspace.scrollLeft.set(80); workspace.toggleRowSelection(23);
  const cached = get(workspace.rowsCache), applied = get(workspace.appliedFilters);
  const revision = queries.revision, signature = queries.signature;
  for (const search of ["", "  ", "\t\n", "\u0085", "\u2003\u2028"]) {
    workspace.search.set(search);
    workspace.searchColumns.set(["c1"]);
    await queries.applyFilters({ ...filters(search), searchColumns: get(workspace.searchColumns) }, true, false);
    workspace.searchColumns.set([]);
    await queries.applyFilters(filters(search), true, false);
  }
  workspace.searchColumns.set(["c1"]);
  const view = createWorkspaceView(workspace, { backend, isReady: () => true,
    logicalRow: () => 20, scrollLeft: () => 80, signature: () => queries.signature, notify: () => {} });
  assert.equal(requests.length, 1);
  assert.deepEqual(cancelled, []);
  assert.equal(queries.revision, revision); assert.equal(queries.signature, signature);
  assert.strictEqual(get(workspace.rowsCache), cached); assert.strictEqual(get(workspace.appliedFilters), applied);
  assert.equal(get(workspace.scrollTop), 640); assert.equal(get(workspace.scrollLeft), 80);
  assert.deepEqual([...get(workspace.rowSelection).ids], [23]);
  assert.deepEqual(view.buildViewState().searchColumns, ["c1"], "unused picker changes still persist");
  assert.deepEqual(view.snapshotSession()?.rowSelection.ids, new Set([23]));
  assert.equal(view.snapshotSession()?.selectionSignature, queries.signature);
  workspace.dispose();
});

test("the first real query uses the chosen scope and a scope change during text search reloads normally", async () => {
  const requests: QueryProjectRowsArgs[] = [];
  const { workspace, queries } = setup({ queryProjectRows: async (args) => {
    requests.push(args); return response(args.offset ?? 0);
  } });
  await queries.requestPage(0);
  workspace.searchColumns.set(["c1"]);
  await queries.applyFilters({ ...filters("  "), searchColumns: ["c1"] }, false, false);
  assert.equal(requests.length, 1);
  workspace.search.set("  \u0085needle\u0085  ");
  await queries.applyFilters({ ...filters(get(workspace.search)), searchColumns: get(workspace.searchColumns) }, false, false);
  assert.equal(requests.length, 2);
  assert.equal(requests[1].search, "needle"); assert.deepEqual(requests[1].searchColumns, ["c1"]);
  workspace.searchColumns.set([]);
  await queries.applyFilters(filters("needle"), false, false);
  assert.equal(requests.length, 3); assert.deepEqual(requests[2].searchColumns, []);
  assert.equal(get(workspace.appliedFilters).search, "needle");
  workspace.dispose();
});

test("an unused search-column change cannot supersede an in-flight original-row Go", async () => {
  const located = Promise.withResolvers<LocateProjectRowResponse>();
  const lookups: QueryProjectRowsArgs[] = [];
  let queryCalls = 0;
  const { workspace, queries, cancelled, errors, createNavigation } = setup({
    queryProjectRows: async (args) => { queryCalls += 1; return response(args.offset ?? 0); },
    locateProjectRow: (args) => { lookups.push(args); return located.promise; },
  });
  await queries.requestPage(0);
  const navigation = createNavigation(message => errors.push(message));
  const moving = navigation.jumpToEnteredRow(43);
  await settle();
  assert.equal(lookups.length, 1); assert.deepEqual(lookups[0].searchColumns, []);
  workspace.search.set(" "); workspace.searchColumns.set(["c1"]);
  await queries.applyFilters({ ...filters(" "), searchColumns: ["c1"] }, false, false);
  assert.equal(queryCalls, 1); assert.deepEqual(cancelled, []); assert.equal(!!get(workspace.pendingJump), true);
  located.resolve({ position: 42, annotation_revision: 0, total_rows: 5199, total_filtered_rows: 5199 });
  await moving;
  assert.ok(get(workspace.scrollTop) > 0, "the original Go still scrolls to its requested row");
  assert.equal(!!get(workspace.pendingJump), false); assert.deepEqual(errors, []);
  assert.equal(queryCalls, 1, "the target's already cached page stays available");
  workspace.dispose();
});

test("history restores logical rows against the arriving result count, including compressed ranges", async () => {
  for (const total of [5199, 2_000_000]) {
    let nextTotal = total;
    let restore: (row: number, total: number) => void = () => {};
    const { workspace, queries, createNavigation } = setup({ queryProjectRows: async (args) => ({
      ...response(args.offset ?? 0, [], nextTotal), total_rows: total,
    }) }, `history-${total}`, total, {
      restoreViewport: async (filteredRowCount, isCurrent, position) => {
        await Promise.resolve();
        if (isCurrent()) restore(position.logicalRow, filteredRowCount);
      },
    });
    const navigation = createNavigation(() => {});
    restore = navigation.applyScrollOffset;
    const deepRow = total === 5199 ? 4000 : 1_000_000;
    workspace.resetHistory(get(workspace.conditionTree), deepRow);
    workspace.filterByValue("c1", "keep");
    workspace.recordAppliedCondition(deepRow, get(workspace.conditionTree), 40);
    workspace.totalFilteredRows.set(100);
    navigation.applyScrollOffset(40);

    workspace.goBack();
    let entry = get(workspace.historyRestore)!;
    workspace.conditionTree.set(entry.tree);
    await queries.applyFilters({ ...filters(), condition: get(workspace.conditionPayload) }, false, true, entry.offset);
    assert.ok(Math.abs(navigation.rowOffset() - deepRow) <= 1);

    workspace.rememberOffset(deepRow);
    workspace.goForward();
    entry = get(workspace.historyRestore)!;
    workspace.conditionTree.set(entry.tree);
    nextTotal = 100;
    await queries.applyFilters({ ...filters(), condition: get(workspace.conditionPayload) }, false, true, entry.offset);
    assert.equal(navigation.rowOffset(), 40);
    workspace.dispose();
  }
});

test("a late page cannot erase a successful annotation after its old cache page was evicted", async () => {
  const projectId = "annotation-page-race";
  const mutation = Promise.withResolvers<UpdateFlagResult>();
  const pages: Array<PromiseWithResolvers<QueryProjectRowsResponse>> = [];
  const { workspace, queries } = setup({
    updateFlag: async () => {
      const result = await mutation.promise;
      markAnnotationsChanged(projectId);
      return result;
    },
    queryProjectRows: () => { const gate = Promise.withResolvers<QueryProjectRowsResponse>(); pages.push(gate); return gate.promise; },
  }, projectId);
  workspace.totalFilteredRows.set(5199);
  workspace.registerLoadedPage(0, 0, [normalizeRow(row(2))]);
  workspace.toggleRowSelection(2);
  const revision = queries.revision;
  const saving = workspace.setFlag(get(workspace.rowsCache).get(2)!, "critical");
  for (let page = 1; page <= 6; page += 1) {
    workspace.scrollTop.set(page * PAGE_SIZE * 32);
    workspace.registerLoadedPage(page, page * PAGE_SIZE, [normalizeRow(row(page * PAGE_SIZE))]);
  }
  assert.equal(get(workspace.loadedPages).has(0), false);
  workspace.scrollTop.set(0);
  const loading = queries.requestPage(0);
  await settle();
  mutation.resolve({ entry: { flag: "critical", memo: null, tags: [], bookmarked: false }, revision: 1, changed: true, flaggedRecords: 1 });
  await saving;
  pages[0].resolve(response(0, [row(2)]));
  await settle();
  assert.equal(pages.length, 2);
  assert.equal(get(workspace.rowsCache).has(2), false);
  assert.equal(get(workspace.flaggedCount), 1, "a discarded page cannot publish its stale counts");
  pages[1].resolve({ ...response(0, [{ ...row(2), flag: "critical" }]), annotated_total: 1, annotated_filtered: 1, annotation_revision: 1 });
  await loading;
  assert.equal(get(workspace.rowsCache).get(2)?.flag, "critical");
  assert.equal(get(workspace.filteredFlaggedCount), 1);
  assert.equal(queries.revision, revision);
  assert.deepEqual([...get(workspace.rowSelection).ids], [2]);
  workspace.dispose();
  forgetAnnotationVersion(projectId);
});

for (const scenario of ["failed", "queued-small", "later-small"] as const) {
  test(`oversized optimistic notes recover the visible page after ${scenario}`, async () => {
    const mutations: Array<PromiseWithResolvers<UpdateFlagResult>> = [];
    const reads: Array<PromiseWithResolvers<QueryProjectRowsResponse>> = [];
    const { workspace, queries } = setup({
      updateFlag: () => { const gate = Promise.withResolvers<UpdateFlagResult>(); mutations.push(gate); return gate.promise; },
      queryProjectRows: () => { const gate = Promise.withResolvers<QueryProjectRowsResponse>(); reads.push(gate); return gate.promise; },
    }, `oversized-note-${scenario}`, 1);
    workspace.totalFilteredRows.set(1);
    const baseline = normalizeRow(row(0));
    workspace.registerLoadedPage(0, 0, [baseline]);
    const largeNote = "n".repeat(16 * 1024 * 1024 + 1);
    const largeEntry = { flag: "", memo: largeNote, tags: [], bookmarked: false };
    const smallEntry = { ...largeEntry, memo: "small saved note" };
    const first = workspace.saveAnnotation(get(workspace.currentProjectId)!, baseline, { memo: largeNote })
      .then(() => true, () => false);
    assert.deepEqual([...get(workspace.largePages)], [0]);
    queries.ensureRangeLoaded(0, 1);
    await settle();
    assert.equal(reads.length, 0, "pending oversized edits must not cause reload loops");
    let smaller: Promise<boolean> | undefined;
    const saveSmaller = () => workspace.saveAnnotation(get(workspace.currentProjectId)!, baseline, { memo: smallEntry.memo });
    if (scenario === "queued-small") smaller = saveSmaller();
    if (scenario === "failed") mutations[0].reject(new Error("disk full"));
    else mutations[0].resolve({ entry: largeEntry, revision: 1, changed: true, flaggedRecords: 0 });
    await first;
    await settle();
    if (scenario === "queued-small") {
      assert.equal(reads.length, 0, "the recovery read waits for every pending save");
      mutations[1].resolve({ entry: smallEntry, revision: 2, changed: true, flaggedRecords: 0 });
      await smaller;
      await settle();
    }
    assert.equal(reads.length, 1);
    const stillLarge = scenario === "later-small";
    reads[0].resolve({ ...response(0, [{ ...row(0), ...(stillLarge ? largeEntry : scenario === "failed" ? {} : smallEntry) }], 1),
      annotation_revision: scenario === "failed" ? 0 : stillLarge ? 1 : 2 });
    await settle();
    if (stillLarge) {
      assert.deepEqual([...get(workspace.largePages)], [0]);
      queries.ensureRangeLoaded(0, 1);
      await settle();
      assert.equal(reads.length, 1, "a stored oversized note stays blocked without repeated reads");
      smaller = saveSmaller();
      await settle();
      assert.equal(reads.length, 1, "the smaller retry must finish saving before recovery");
      mutations[1].resolve({ entry: smallEntry, revision: 2, changed: true, flaggedRecords: 0 });
      await smaller;
      await settle();
      assert.equal(reads.length, 2);
      reads[1].resolve({ ...response(0, [{ ...row(0), ...smallEntry }], 1), annotation_revision: 2 });
      await settle();
    }
    assert.equal(get(workspace.rowsCache).get(0)?.memo, scenario === "failed" ? "" : smallEntry.memo);
    assert.deepEqual([...get(workspace.loadedPages)], [0]);
    assert.equal(get(workspace.largePages).size, 0);
    const completedReads = reads.length;
    queries.ensureRangeLoaded(0, 1);
    await settle();
    assert.equal(reads.length, completedReads);
    workspace.dispose();
  });
}

for (const succeeds of [false, true]) {
  test(`a modest note on a wide page recovers after a native resize and save ${succeeds ? "success" : "failure"}`, async () => {
    // A real 26-row tail page with 1,259 complete 256-character source
    // columns fits just below the bound. A normal 10 KiB note pushes it over.
    const cells = Object.fromEntries(Array.from({ length: 1259 }, (_, index) =>
      [`c${index}`, { length: Array.from('x'.repeat(256)).length,  kind: 'string' as const, text: 'x'.repeat(256), truncated: false }]));
    const source = Array.from({ length: 26 }, (_, index) => ({ ...row(PAGE_SIZE + index), cells }));
    const cached = source.map(normalizeRow);
    assert.equal(16 * 1024 * 1024 - estimatePageBytes(cached), 4096);
    const mutation = Promise.withResolvers<UpdateFlagResult>();
    const offsets: number[] = [];
    const largeEntry = { flag: "", memo: "n".repeat(10 * 1024), tags: [], bookmarked: false };
    const { workspace, queries } = setup({ updateFlag: () => mutation.promise,
      queryProjectRows: async (args) => {
        const offset = args.offset ?? 0;
        offsets.push(offset);
        const rows = offset >= PAGE_SIZE
          ? source.slice(offset - PAGE_SIZE, offset - PAGE_SIZE + args.limit!)
            .map(entry => entry.row_index === PAGE_SIZE && succeeds ? { ...entry, ...largeEntry } : entry)
          : [row(offset)];
        return { ...response(offset, rows, 276),
          annotation_revision: succeeds ? 1 : 0 };
      },
    }, `offscreen-oversized-${succeeds}`, 276);
    workspace.totalFilteredRows.set(276);
    const height = get(workspace.rowHeight);
    workspace.viewportHeight.set(25 * height);
    workspace.scrollTop.set(maxScrollTop(276, 25 * height, height));
    assert.equal(workspace.currentVisiblePage(), 1);
    workspace.registerLoadedPage(0, 0, [normalizeRow(row(0))]);
    workspace.registerLoadedPage(1, PAGE_SIZE, cached);
    const original = cached[0];
    const saving = workspace.saveAnnotation(get(workspace.currentProjectId)!, original, { memo: largeEntry.memo })
      .then(() => true, () => false);
    assert.deepEqual([...get(workspace.largePages)], [1]);
    // Native window resizing remains available while the note dialog saves.
    // DataTable clamps its offset to this smaller physical maximum, moving the
    // visible start to the preceding page without a table gesture behind it.
    workspace.viewportHeight.set(28 * height);
    workspace.scrollTop.set(maxScrollTop(276, 28 * height, height));
    assert.equal(workspace.currentVisiblePage(), 0);
    await settle();
    assert.deepEqual(offsets, [], "an oversized pending value remains blocked during resize");
    if (succeeds) mutation.resolve({ entry: largeEntry, revision: 1, changed: true, flaggedRecords: 0 });
    else mutation.reject(new Error("disk full"));
    assert.equal(await saving, succeeds);
    await settle();
    assert.deepEqual(offsets, [0], "settlement refreshes only the currently visible page");
    assert.equal(get(workspace.largePages).has(1), false, "the offscreen transient marker must not block a later visit");
    workspace.viewportHeight.set(25 * height);
    workspace.scrollTop.set(maxScrollTop(276, 25 * height, height));
    queries.ensureRangeLoaded(PAGE_SIZE, 276);
    await settle();
    assert.deepEqual(offsets, [0, PAGE_SIZE]);
    assert.ok(get(workspace.pageSize) < PAGE_SIZE, "the unsampled dense page was split");
    assert.equal(get(workspace.largePages).size, 0);
    assert.equal(get(workspace.rowsCache).get(PAGE_SIZE)?.memo, succeeds ? largeEntry.memo : "");
    assert.ok(estimatePageBytes([...get(workspace.rowsCache).values()]) <= 16 * 1024 * 1024);
    assert.equal(new Set(get(workspace.positionToRowIndex).values()).size, get(workspace.rowsCache).size);
    workspace.dispose();
  });
}

test("annotation changes during viewport restoration retry before row and flag publication", async () => {
  const projectId = "annotation-restore-race", restoring = Promise.withResolvers<void>();
  let calls = 0, restores = 0;
  const { workspace, queries } = setup({ queryProjectRows: async () => {
    calls += 1;
    return { ...response(0, [{ ...row(2), flag: calls === 1 ? "" : "critical" }]), annotated_total: calls - 1, annotation_revision: calls - 1 };
  } }, projectId, 5199, { restoreViewport: async () => { if (++restores === 1) await restoring.promise; } });
  const loading = queries.applyFilters(filters(), false, true);
  await settle();
  markAnnotationsChanged(projectId);
  restoring.resolve();
  await loading;
  assert.equal(calls, 2);
  assert.equal(get(workspace.rowsCache).get(2)?.flag, "critical");
  assert.equal(get(workspace.flaggedCount), 1);
  workspace.dispose(); forgetAnnotationVersion(projectId);
});

test("annotation retries are bounded and unrelated projects do not invalidate a page", async () => {
  for (const sameProject of [false, true]) {
    const projectId = `annotation-retry-${sameProject}`;
    let calls = 0;
    const { workspace, queries, errors } = setup({ queryProjectRows: async () => {
      calls += 1;
      markAnnotationsChanged(sameProject ? projectId : "unrelated-annotations");
      return response();
    } }, projectId);
    await queries.requestPage(0);
    assert.equal(calls, sameProject ? 3 : 1);
    assert.equal(errors.length, sameProject ? 1 : 0);
    assert.equal(get(workspace.loadedPages).has(0), !sameProject);
    workspace.dispose(); forgetAnnotationVersion(projectId);
  }
  forgetAnnotationVersion("unrelated-annotations");
});

test("superseded and disposed queries never retry a late annotation-invalidated response", async () => {
  for (const dispose of [false, true]) {
    const projectId = `annotation-superseded-${dispose}`;
    const old = Promise.withResolvers<QueryProjectRowsResponse>();
    let calls = 0;
    const { workspace, queries } = setup({ queryProjectRows: async () => {
      calls += 1; return calls === 1 ? old.promise : response(0, [row(77, "new query")]);
    } }, projectId);
    const loading = queries.requestPage(0);
    await settle();
    markAnnotationsChanged(projectId);
    if (dispose) workspace.dispose();
    else await queries.applyFilters(filters("new"), true, true);
    old.resolve(response(0, [row(2, "old query")]));
    await loading;
    assert.equal(calls, dispose ? 1 : 2);
    assert.equal(get(workspace.rowsCache).has(2), false);
    assert.equal(get(workspace.rowsCache).has(77), !dispose);
    workspace.dispose(); forgetAnnotationVersion(projectId);
  }
});

for (const included of [true, false]) {
  test(`settling a pending flag after a new query recounts ${included ? "included offscreen" : "excluded"} rows`, async () => {
    const projectId = `annotation-unknown-membership-${included}`;
    const summaries: number[] = [];
    const mutation = Promise.withResolvers<UpdateFlagResult>();
    let saved = false, requests = 0;
    const { workspace, queries } = setup({
      updateFlag: async () => {
        const result = await mutation.promise;
        saved = true;
        markAnnotationsChanged(projectId);
        return result;
      },
      queryProjectRows: async (args) => {
        requests++;
        return { ...response(args.offset ?? 0, [row(1000)], 1000),
          annotated_total: saved ? 1 : 0, annotated_filtered: saved && included ? 1 : 0, annotation_revision: saved ? 1 : 0 };
      },
    }, projectId, undefined, { summary: count => summaries.push(count) });
    workspace.observeAnnotations({ revision: 0 });
    workspace.registerLoadedPage(0, 0, [normalizeRow(row(2))]);
    const saving = workspace.setFlag(get(workspace.rowsCache).get(2)!, "critical");
    await queries.applyFilters(filters("a different query"), true, true);
    assert.equal(requests, 1);
    assert.equal(get(workspace.rowsCache).has(2), false);
    assert.equal(get(workspace.flaggedCount), 1);
    assert.equal(get(workspace.filteredFlaggedCount), 0, "membership is unknown until committed recount");
    mutation.resolve({ entry: { flag: "critical", memo: null, tags: [], bookmarked: false }, revision: 1, changed: true, flaggedRecords: 1 });
    await saving; await settle();
    assert.equal(requests, 2);
    assert.equal(get(workspace.flaggedCount), 1);
    assert.equal(get(workspace.filteredFlaggedCount), included ? 1 : 0);
    assert.deepEqual(summaries, [0, 1], "only committed counts reach Recent");
    assert.equal(get(workspace.rowsCache).has(2), false, "recount cannot repopulate an offscreen row");
    workspace.dispose(); forgetAnnotationVersion(projectId);
  });
}

test("a restored snapshot replaces cached pages and cannot be displaced by an older in-flight read", async () => {
  for (const revision of [3, 1, 0]) {
    const projectId = `restored-${revision}`;
    const page = (offset: number, restored: boolean) => ({
      ...response(offset, [{ ...row(offset), memo: restored ? "restored" : "before" }]),
      annotation_revision: restored ? revision : 3,
      annotation_generation: restored ? revision ? "backup" : undefined : "original",
    });
    const delayed = Promise.withResolvers<QueryProjectRowsResponse>();
    let reads = 0;
    const { workspace, queries, errors } = setup({
      queryProjectRows: async ({ offset = 0 }) => ++reads === 2 ? delayed.promise : page(offset, reads > 2),
    }, projectId);
    await queries.requestPage(0);
    const late = queries.requestPage(1);
    await settle();
    await queries.requestPage(2);
    assert.deepEqual([...get(workspace.loadedPages)], [2]);
    delayed.resolve(page(PAGE_SIZE, false));
    await late;
    assert.equal(reads, 4);
    assert.deepEqual([...get(workspace.rowsCache).values()].map(row => row.memo), ["restored", "restored"]);
    assert.equal(get(annotationVersions)[projectId].all, 2);
    assert.deepEqual(errors, []);
    workspace.dispose();
    forgetAnnotationVersion(projectId);
  }
});

test("an older durable annotation page retries even when no frontend annotation event was observed", async () => {
  const pages: Array<PromiseWithResolvers<QueryProjectRowsResponse>> = [];
  const { workspace, queries } = setup({
    updateFlag: async () => ({ entry: { flag: "critical", memo: null, tags: [], bookmarked: false }, revision: 2, changed: true, flaggedRecords: 1 }),
    queryProjectRows: () => { const reply = Promise.withResolvers<QueryProjectRowsResponse>(); pages.push(reply); return reply.promise; },
  }, "annotation-durable-revision");
  workspace.registerLoadedPage(0, 0, [normalizeRow(row(2))]);
  const loading = queries.requestPage(0, true);
  await settle();
  await workspace.setFlag(get(workspace.rowsCache).get(2)!, "critical");
  pages[0].resolve({ ...response(0, [{ ...row(2), flag: "safe" }]),
    annotated_total: 1, annotated_filtered: 1, annotation_revision: 1 });
  await settle();
  assert.equal(pages.length, 2);
  assert.equal(get(workspace.rowsCache).get(2)?.flag, "critical");
  pages[1].resolve({ ...response(0, [{ ...row(2), flag: "critical" }]),
    annotated_total: 1, annotated_filtered: 1, annotation_revision: 2 });
  await loading;
  assert.equal(get(workspace.rowsCache).get(2)?.flag, "critical");
  assert.equal(get(workspace.flaggedCount), 1);
  assert.equal(get(workspace.filteredFlaggedCount), 1);
  workspace.dispose();
});

test("an unsampled dense page resizes a concurrent row lookup without publishing the old page", async () => {
  const dense = Promise.withResolvers<QueryProjectRowsResponse>();
  const stale = Promise.withResolvers<QueryProjectRowsResponse>();
  const position = PAGE_SIZE + 53;
  const offsets: number[] = [];
  const { workspace, queries } = setup({
    queryProjectRows: async ({ offset = 0, limit = PAGE_SIZE }) => {
      offsets.push(offset);
      if (offset === 0) return dense.promise;
      if (offset === PAGE_SIZE) return stale.promise;
      return response(offset, Array.from({ length: limit }, (_, i) => row(999 - offset - i)));
    },
  });
  const first = queries.requestPage(0);
  const moving = queries.readRowAtPosition(position);
  await settle();
  const memo = "n".repeat(70 * 1024);
  dense.resolve(response(0, Array.from({ length: PAGE_SIZE }, (_, i) => ({ ...row(999 - i), memo }))));
  await first;
  const size = get(workspace.pageSize);
  assert.ok(size < PAGE_SIZE);
  stale.resolve(response(PAGE_SIZE, [row(1000)]));
  assert.equal((await moving)?.rowIndex, 999 - position);
  assert.deepEqual(offsets, [0, PAGE_SIZE, Math.floor(position / size) * size]);
  assert.equal(get(workspace.rowsCache).has(1000), false);
  assert.equal(get(workspace.positionToRowIndex).get(position), 999 - position);
  assert.ok(estimatePageBytes([...get(workspace.rowsCache).values()]) <= 16 * 1024 * 1024);
  workspace.dispose();
});

test("a source jump reads a hidden row without changing filters or applying a stale response", async () => {
  const read = Promise.withResolvers<QueryProjectRowsResponse>();
  const { workspace, createNavigation } = setup({
    locateProjectRow: async () => ({ position: null, annotation_revision: 0, total_rows: 5199, total_filtered_rows: 0 }),
    queryProjectRows: async args => {
      assert.equal(args.offset, 42);
      assert.equal(args.limit, 1);
      assert.deepEqual(args.pageColumns, ["c1", "c2"]);
      assert.equal(args.search, "");
      assert.equal(args.sortKey, null);
      return read.promise;
    },
  });
  workspace.projectDetail.set({ ...detail("a"), columns: ["hidden", "c2", "c1"] });
  workspace.columnOrder.set(["hidden", "c1", "c2"]);
  workspace.hiddenColumns.set(new Set(["hidden"]));
  workspace.search.set("restricted");
  workspace.sortKey.set("c1");
  const navigation = createNavigation();
  const stale = navigation.jumpToSourceRow(42);
  await settle();
  workspace.search.set("new");
  read.resolve(response(42));
  await stale;
  assert.equal(get(workspace.expandedCell), null);
  assert.equal(await navigation.jumpToSourceRow(42), true);
  assert.equal(get(workspace.expandedCell)?.rowIndex, 42);
  assert.equal(get(workspace.expandedCell)?.columnId, "c1");
  assert.equal(get(workspace.scrollTop), 0);
  assert.equal(get(workspace.search), "new");
  assert.equal(get(workspace.sortKey), "c1");
  workspace.dispose();
});
