import assert from 'node:assert/strict';
import test from 'node:test';
import { createObservationLinks } from '../analysis/observationLinks.ts';
import { createRowDetailsNavigation } from './rowDetailsNavigation.ts';
import type { DetailNavigationState, DetailResultScope } from './rowDetailsNavigation';
import type { LocateProjectRowResponse, QueryProjectRowsResponse } from '../backend';
import type { ProjectRow } from '../types';

const row = (id: number): ProjectRow => ({ memo: null, row_index: id, cells: {}, flag: '', tags: [], bookmarked: false });
const result = (position: number, ids: number[], total = 3): QueryProjectRowsResponse => ({
  offset: position, rows: ids.map(row), total_rows: 100, total_filtered_rows: total,
  annotated_total: 0, annotated_filtered: 0, annotation_revision: 0,
});
const scope: DetailResultScope = { key: 'case-a:filtered-desc', projectId: 'case-a', query: {
  search: 'keep', searchColumns: ['message'], flagFilter: 'all', bookmarkedOnly: false,
  condition: null, sortKey: 'score', sortDirection: 'desc',
} };
const currentRow = (rowIndex = 41, result = scope) => ({
  scope: result.key, projectId: result.projectId, rowIndex, revision: 0,
});
const location = (position: number | null, total = 3): LocateProjectRowResponse => ({
  position, total_filtered_rows: total, total_rows: 100, annotation_revision: 0,
});

function prepare(open: (row: ProjectRow) => void, refresh: (revision: number, row?: ProjectRow) => void = () => {}) {
  return (_projectId: string, columnId: string) => ({
    pageColumns: [columnId], refresh: ({ revision }: { revision: number }, row?: ProjectRow) => refresh(revision, row),
    open(row: ProjectRow) { open(row); return true; },
  });
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((yes) => { resolve = yes; });
  return { promise, resolve };
}

test('previous and next follow fresh filtered descending result positions and stop at boundaries', async () => {
  const order = [98, 41, 6];
  let current = currentRow();
  let state: DetailNavigationState | undefined;
  const opened: number[] = [];
  const reads: number[] = [];
  let locates = 0;
  const navigation = createRowDetailsNavigation({
    current: () => current,
    async locate(_request, id) {
      locates += 1;
      return location(order.indexOf(id), order.length);
    },
    async read(request, position, limit, columns) {
      assert.deepEqual(columns, ["message"]);
      assert.deepEqual(request.query, scope.query);
      assert.equal(limit, 1);
      reads.push(position); return result(position, [order[position]]);
    },
    cancel() {}, changed(next) { state = next; },
    prepareDetailRead: prepare((next) => { opened.push(next.row_index); current = { ...current, rowIndex: next.row_index }; }),
  });
  await navigation.load({ projectId: 'case-a', rowIndex: 41, columnId: 'message' }, scope);
  await navigation.move(-1);
  await navigation.move(-1);
  assert.deepEqual(opened, [98]);
  assert.deepEqual(reads, [0]);
  assert.equal(state?.position, 0);
  await navigation.move(1);
  await navigation.move(1);
  await navigation.move(1);
  assert.deepEqual(opened, [98, 41, 6]);
  assert.deepEqual(reads, [0, 1, 2]);
  assert.equal(state?.position, 2);
  assert.equal(locates, 1);
  navigation.dispose();
});

for (const outcome of ['success', 'failure', 'cancellation']) {
  test('First/Last Seen replaces a pending lookup and keeps a usable position on ' + outcome, async () => {
    const old = deferred<LocateProjectRowResponse>();
    let anchorReads = 0;
    let current = currentRow();
    let state: DetailNavigationState | undefined;
    const navigation = createRowDetailsNavigation({
      current: () => current,
      async locate(_, id) {
        if (id !== 41) return location(0);
        return ++anchorReads === 1 ? old.promise : location(1);
      },
      read: async (_, position) => {
        if (outcome === 'failure') throw new Error('read failed');
        return result(position, [98]);
      },
      cancel() {}, changed(next) { state = next; },
      prepareDetailRead: prepare(next => { current = currentRow(next.row_index); }),
    });
    const pending = navigation.load({ projectId: scope.projectId, rowIndex: 41, columnId: 'message' }, scope);
    const links = createObservationLinks();
    const jump = navigation.move({ ...links.to(98), columnId: 'message' });
    if (outcome === 'cancellation') links.invalidate();
    await jump;
    old.resolve(location(2));
    await pending;
    assert.equal(anchorReads, outcome === 'success' ? 1 : 2);
    assert.equal(current.rowIndex, outcome === 'success' ? 98 : 41);
    assert.equal(state?.position, outcome === 'success' ? 0 : 1);
    assert.equal(state?.error, outcome === 'failure' ? 'read failed' : '');
    assert.equal(state?.busy, false);
    navigation.dispose();
  });
}

test('cancelling an observation restores an interrupted annotation refresh on the original row', async () => {
  const current = currentRow();
  const links = createObservationLinks();
  const page = deferred<QueryProjectRowsResponse>();
  const started = deferred<void>();
  const refreshed: number[] = [];
  const navigation = createRowDetailsNavigation({
    current: () => current,
    locate: async () => ({ ...location(1), annotation_revision: 1 }),
    read: () => { started.resolve(); return page.promise; },
    cancel() {}, changed() {},
    prepareDetailRead: prepare(() => assert.fail('cancelled navigation'), version => refreshed.push(version)),
  });
  const opening = navigation.load({ projectId: scope.projectId, rowIndex: 41, columnId: 'message' }, scope);
  await started.promise;
  const moving = navigation.move({ ...links.to(98), columnId: 'message' });
  links.invalidate();
  page.resolve({ ...result(41, [41]), annotation_revision: 1 });
  await Promise.all([opening, moving]);
  assert.deepEqual(refreshed, [1]);
  navigation.dispose();
});

test('a stale annotation snapshot retries just the adjacent position without losing the anchor', async () => {
  let current = currentRow();
  let state: DetailNavigationState | undefined;
  let locates = 0, reads = 0;
  const navigation = createRowDetailsNavigation({
    current: () => current,
    async locate(request, id) {
      assert.equal(id, 41); assert.equal(request.query.sortDirection, 'desc'); locates += 1;
      return location(1);
    },
    async read(_request, position) {
      assert.equal(position, 2);
      return { ...result(2, [6]), annotation_revision: reads++ };
    },
    cancel() {}, changed(next) { state = next; },
    prepareDetailRead: () => ({
      pageColumns: ['message'], refresh() {},
      open(next, { revision }) {
        if (revision < 1) return false;
        current = { ...current, rowIndex: next.row_index };
        return true;
      },
    }),
  });
  await navigation.load({ projectId: 'case-a', rowIndex: 41, columnId: 'message' }, scope);
  await navigation.move(1);
  // The dialog reacting to its new row must not issue another locate.
  await navigation.load({ projectId: 'case-a', rowIndex: 6, columnId: 'message' }, scope);
  assert.equal(locates, 1);
  assert.equal(reads, 2);
  assert.equal(current.rowIndex, 6);
  assert.equal(state?.position, 2);
  navigation.dispose();
});

test('late locate and page responses cannot change a closed dialog, new tab or new filter result', async () => {
  let current: ReturnType<typeof currentRow> | null = currentRow();
  const located = deferred<LocateProjectRowResponse>();
  const page = deferred<QueryProjectRowsResponse>();
  let state: DetailNavigationState | undefined;
  let cancelled = 0;
  const opened: number[] = [];
  const navigation = createRowDetailsNavigation({
    current: () => current,
    locate: () => located.promise, read: () => page.promise,
    cancel() { cancelled += 1; }, changed(next) { state = next; },
    prepareDetailRead: prepare((next) => { opened.push(next.row_index); }),
  });
  const oldLocate = navigation.load({ projectId: 'case-a', rowIndex: 41, columnId: 'message' }, scope);
  current = { scope: 'case-b:new', projectId: 'case-b', rowIndex: 2, revision: 0 };
  navigation.clear();
  located.resolve(location(1));
  await oldLocate;
  assert.equal(state?.position, null);
  current = currentRow();
  await navigation.load({ projectId: 'case-a', rowIndex: 41, columnId: 'message' }, scope);
  const oldPage = navigation.move(1);
  current = { ...current, scope: 'different-filter' };
  navigation.clear();
  page.resolve(result(2, [6])); await oldPage;
  assert.deepEqual(opened, []);
  assert.equal(state?.position, null);
  current = null;
  assert.ok(cancelled >= 3);
  navigation.dispose();
});

test('missing rows and failed adjacent reads keep the original row and filters', async () => {
  const current = currentRow();
  let state: DetailNavigationState | undefined;
  let matching = false;
  const navigation = createRowDetailsNavigation({
    current: () => current,
    async locate() { return location(matching ? 1 : null); },
    async read() { throw new Error('read failed'); },
    cancel() {}, changed(next) { state = next; },
    prepareDetailRead: prepare(() => { throw new Error('Failed navigation must not open another row.'); }),
  });
  await navigation.load({ projectId: 'case-a', rowIndex: 41, columnId: 'message' }, scope);
  assert.match(state?.error ?? '', /not in the current results/);
  navigation.clear(); matching = true;
  await navigation.load({ projectId: 'case-a', rowIndex: 41, columnId: 'message' }, scope);
  await navigation.move(1);
  assert.equal(state?.position, 1);
  assert.equal(state?.busy, false);
  assert.equal(state?.error, 'read failed');
  assert.equal(current.rowIndex, 41);
  assert.equal(scope.query.search, 'keep');
  navigation.dispose();
});

test('an external bookmark edit refreshes the original row even when result order is unchanged', async () => {
  const current = { ...currentRow(), revision: 1 };
  let reads = 0;
  const navigation = createRowDetailsNavigation({
    current: () => current,
    locate: async () => ({ ...location(1), annotation_revision: 2 }),
    async read(request, offset, limit, columns) {
      reads++;
      assert.deepEqual([request.query.search, request.query.sortKey, offset, limit, columns], ['', null, 41, 1, []]);
      return { ...result(offset, [41]), annotation_revision: 2, rows: [{ ...row(41), bookmarked: true }] };
    },
    cancel() {}, changed() {},
    prepareDetailRead: prepare(() => assert.fail('stay on the same row'), (revision, row) => {
      assert.equal(row?.bookmarked, true);
      current.revision = revision;
    }),
  });
  for (let i = 0; i < 2; i++) {
    await navigation.load({ projectId: scope.projectId, rowIndex: 41, columnId: 'message' }, scope);
    navigation.clear();
  }
  assert.equal(current.revision, 2);
  assert.equal(reads, 1);
  navigation.dispose();
});

test('a failed refresh cannot publish a location snapshot from before a local edit', async () => {
  const current = currentRow();
  const lookup = deferred<LocateProjectRowResponse>();
  let state: DetailNavigationState | undefined;
  const navigation = createRowDetailsNavigation({
    current: () => current,
    locate: () => lookup.promise,
    async read() { throw new Error('read failed'); },
    cancel() {}, changed(next) { state = next; },
    prepareDetailRead: prepare(() => assert.fail(), revision => { current.revision = revision; }),
  });
  const loading = navigation.load({ projectId: scope.projectId, rowIndex: 41, columnId: 'message' }, scope);
  current.revision++;
  lookup.resolve(location(1));
  await loading;
  assert.equal(state?.error, 'read failed');
  assert.equal(current.revision, 1);
  navigation.dispose();
});

test('changed flag filters and annotation versions use fresh positions and row counts', async () => {
  let current = currentRow();
  let state: DetailNavigationState | undefined;
  let locates = 0;
  let reads = 0;
  const opened: number[] = [];
  const navigation = createRowDetailsNavigation({
    current: () => current,
    async locate(request, id) {
      assert.equal(id, 41); locates += 1;
      return request.query.flagFilter === 'critical' ? location(0, 2) : location(1);
    },
    async read(_request, offset, limit) {
      assert.equal(offset, 1);
      assert.equal(limit, 1);
      reads += 1;
      return result(1, [87], 2);
    },
    cancel() {}, changed(next) { state = next; },
    prepareDetailRead: prepare((next) => { opened.push(next.row_index); current = { ...current, rowIndex: next.row_index }; }),
  });
  await navigation.load({ projectId: 'case-a', rowIndex: 41, columnId: 'message' }, scope);
  const changed: DetailResultScope = { ...scope, key: 'critical:new-annotation-version',
    query: { ...scope.query, flagFilter: 'critical' } };
  current = { ...current, scope: changed.key };
  await navigation.load({ projectId: 'case-a', rowIndex: 41, columnId: 'message' }, changed);
  assert.equal(state?.position, 0);
  assert.equal(state?.total, 2, 'the old table total does not override the located result count');
  await navigation.move(1);
  assert.deepEqual(opened, [87]);
  assert.equal(locates, 2);
  assert.equal(reads, 1);
  navigation.dispose();
});

test('first open after an annotation change ignores stale table positions and later metadata updates', async () => {
  // The table still shows Critical [0,1,2] while its refresh is debounced.
  // Row 0 was just changed to Safe, so the current result is already [1,2].
  const staleScope: DetailResultScope = { ...scope, key: 'critical:after-save',
    query: { ...scope.query, flagFilter: 'critical' } };
  let current = currentRow(1, staleScope);
  let state: DetailNavigationState | undefined;
  let locates = 0;
  const reads: number[] = [];
  const opened: number[] = [];
  const navigation = createRowDetailsNavigation({
    current: () => current,
    async locate(_request, id) {
      assert.equal(id, 1); locates += 1;
      return { annotation_revision: 0, position: 0, total_rows: 3, total_filtered_rows: 2 };
    },
    async read(_request, offset, limit) {
      assert.equal(limit, 1);
      reads.push(offset);
      return result(offset, [2], 2);
    },
    cancel() {}, changed(next) { state = next; },
    prepareDetailRead: prepare((next) => { opened.push(next.row_index); current = { ...current, rowIndex: next.row_index }; }),
  });
  await navigation.load({ projectId: 'case-a', rowIndex: 1, columnId: 'message' }, staleScope);
  assert.equal(state?.position, 0);
  assert.equal(state?.total, 2);
  // A refreshed table count has the same semantic key and must not disturb the
  // already fresh location or fetch it again.
  await navigation.load({ projectId: 'case-a', rowIndex: 1, columnId: 'message' }, { ...staleScope });
  await navigation.move(-1);
  assert.deepEqual(opened, [], 'Previous is a boundary, rather than reopening original row 1');
  assert.deepEqual(reads, []);
  await navigation.move(1);
  await navigation.load({ projectId: 'case-a', rowIndex: 2, columnId: 'message' }, { ...staleScope });
  assert.deepEqual(opened, [2]);
  assert.deepEqual(reads, [1]);
  assert.equal(locates, 1, 'own Next response and table count updates do not relaunch locate');
  navigation.dispose();
});

for (const scenario of [
  { name: 'added earlier bookmark', after: [0, 4, 7, 8, 11], direction: 1, opened: [8], offsets: [2, 3], position: 3 },
  { name: 'removed earlier bookmark', after: [7, 8, 11], direction: 1, opened: [8], offsets: [2, 1], position: 1 },
  { name: 'moved to the first row', after: [7, 8, 11], direction: -1, opened: [], offsets: [0], position: 0 },
  { name: 'removed anchor bookmark', after: [4, 8, 11], direction: 1, opened: [], offsets: [2], position: null },
  { name: 'removed all later bookmarks', after: [4, 7], direction: 1, opened: [], offsets: [2], position: 1 },
  { name: 'changed date order', after: [4, 8, 7, 11], direction: 1, opened: [11], offsets: [2, 3], position: 3, sort: 'date' },
] as const) {
  test(`adjacent row remains relative to its original row after an external update: ${scenario.name}`, async () => {
    const sortKey = 'sort' in scenario ? scenario.sort : null;
    const activeScope = { ...scope, query: { ...scope.query, sortKey, bookmarkedOnly: !sortKey } };
    let order: readonly number[] = [4, 7, 8, 11];
    let current = currentRow(7, activeScope);
    const opened: number[] = [], offsets: number[] = [], refreshed: number[] = [];
    let state: DetailNavigationState | undefined;
    let locates = 0;
    const navigation = createRowDetailsNavigation({
      current: () => current,
      async locate(_request, id) {
        locates += 1;
        assert.equal(id, 7);
        const position = order.indexOf(id);
        return { ...location(position < 0 ? null : position, order.length),
          result_token: order.join(), annotation_revision: order === scenario.after ? 2 : 0 };
      },
      async read(request, offset, limit, columns) {
        assert.equal(limit, 1);
        if (!columns.length) {
          assert.equal(offset, 7);
          assert.equal(request.query.bookmarkedOnly, false);
          return { ...result(7, [7]), annotation_revision: 2 };
        }
        offsets.push(offset);
        return { ...result(offset, order.slice(offset, offset + limit), order.length), annotation_revision: 2, result_token: order.join() };
      },
      cancel() {}, changed(next) { state = next; },
      prepareDetailRead: prepare(
        next => { opened.push(next.row_index); current = { ...current, rowIndex: next.row_index, revision: 2, scope: 'new' }; },
        (revision, row) => {
          assert.equal(revision, 2);
          refreshed.push(row!.row_index);
          current = { ...current, revision, scope: 'new' };
        },
      ),
    });
    await navigation.load({ projectId: scope.projectId, rowIndex: 7, columnId: 'message' }, activeScope);
    order = scenario.after;
    await navigation.move(scenario.direction);
    await navigation.load({ projectId: scope.projectId, rowIndex: current.rowIndex, columnId: 'message' },
      { ...activeScope, key: current.scope });
    assert.deepEqual(opened, scenario.opened);
    assert.deepEqual(offsets, scenario.offsets);
    assert.deepEqual(refreshed, scenario.opened.length ? [] : [7]);
    assert.equal(locates, 2);
    assert.equal(state?.position, scenario.position);
    assert.equal(state?.total, order.length);
    assert.equal(state?.busy, false);
    assert.equal(state?.error, scenario.position === null ? 'This row is not in the current results.' : '');
    navigation.dispose();
  });
}

test('a first or last sighting can open a fresh match from outside the filtered result', async () => {
  let current = currentRow();
  const reads: number[] = [];
  let state: DetailNavigationState | undefined;
  const links = createObservationLinks();
  const navigation = createRowDetailsNavigation({
    current: () => current,
    locate: async (_, id) => id === 41 ? location(null, 0) : location(2),
    async read(_, offset, _limit, columns) {
      assert.deepEqual(columns, ['actor']);
      reads.push(offset);
      return result(offset, [offset === 2 ? 83 : 42]);
    },
    cancel() {}, changed(next) { state = next; },
    prepareDetailRead: prepare((next) => { current = { ...current, rowIndex: next.row_index }; }),
  });
  await navigation.load({ projectId: 'case-a', rowIndex: 41, columnId: 'message' }, scope);
  await navigation.move(1);
  assert.deepEqual(reads, []);
  const jump = () => navigation.move({ ...links.to(83), columnId: 'actor' });
  const cancelled = jump();
  links.invalidate();
  await cancelled;
  assert.equal(state?.error, 'This row is not in the current results.');
  await jump();
  assert.equal(state?.error, '');
  assert.deepEqual(reads, [2]);
  assert.equal(current.rowIndex, 83);
  await navigation.move(-1);
  assert.deepEqual(reads, [2, 1]);
  assert.equal(current.rowIndex, 42);
  navigation.dispose();
});
