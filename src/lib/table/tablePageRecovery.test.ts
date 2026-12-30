import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const tableSetup = String.raw`
import { setImmediate as settle } from 'node:timers/promises';
import { get } from 'svelte/store';
import { workspaceDetail } from './tests/ui/projectFixture.ts';
import { emptyFilters } from './src/lib/filters/searchScope.ts';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
import { createWorkspaceQuery } from './src/lib/workspace/query.ts';
import { maxScrollTop } from './src/lib/table/virtualScroll.ts';
import { estimatePageBytes, PAGE_CACHE_MAX_BYTES } from './src/lib/table/pageCache.ts';
import { normalizeRow, PAGE_SIZE } from './src/lib/table/state.ts';

const Table = await compileHeadless('table/DataTable');
function setup(id, total, read, { columns = ['c1'], maxChars = 4, filters, updateFlag, notify = assert.fail } = {}) {
  const backend = {
    updateFlag, cancelRequest: async () => 0,
    queryProjectRows: async args => ({
      offset: args.offset, total_rows: total, total_filtered_rows: total,
      annotated_total: 0, annotated_filtered: 0, annotation_revision: 1, ...await read(args),
    }),
  };
  const workspace = createWorkspaceController();
  globalThis.__workspace = workspace;
  workspace.projectDetail.set({
    ...workspaceDetail(id, total), columns,
    column_max_chars: Object.fromEntries(columns.map(column => [column, maxChars])),
  });
  workspace.currentProjectId.set(id);
  workspace.backend.set(backend);
  const queries = createWorkspaceQuery(workspace, {
    backend, isReady: () => true, restoreViewport: async () => {}, notify,
  });
  queries.initialize({ ...emptyFilters(), ...filters });
  const mount = () => mountHeadless(Table, { ensureRangeLoaded: queries.ensureRangeLoaded });
  return { workspace, queries, mount };
}

const row = (id, memo = '', cells = { c1: { kind: 'string', text: String(id) } }) => ({
  row_index: id, cells,
  flag: '', memo, tags: [], bookmarked: false,
});
`;

test('the table clears stale rows on pending and failed searches and refreshes pages after edits', () => runSvelteTest(tableSetup + String.raw`
{
  const offsets = [];
  const first = Promise.withResolvers(), failed = Promise.withResolvers();
  let revision = 0;
  const total = PAGE_SIZE + 26;
  const records = (offset, count = total) => Array.from({ length: Math.min(PAGE_SIZE, count - offset) },
    (_, i) => row(offset + i, revision ? 'reviewed externally' : ''));
  const { workspace, queries, mount } = setup('bootstrap', total, async ({ offset, search }) => {
    offsets.push(offset);
    if (search === 'bad') return failed.promise;
    if (offset === 0) await first.promise;
    const count = search === 'narrow' ? 21 : total;
    return { rows: records(offset, count), total_filtered_rows: count, annotation_revision: revision };
  }, { notify() {} });
  workspace.totalFilteredRows.set(total);
  workspace.appliedResultStatus.set('ready');
  for (const offset of [0, PAGE_SIZE]) {
    workspace.registerLoadedPage(offset / PAGE_SIZE, offset, records(offset).map(normalizeRow));
  }
  workspace.viewportHeight.set(800);
  const table = await mount();
  const search = text => queries.applyFilters({ ...emptyFilters(), search: text }, true, true);
  const assertEmpty = status => {
    const state = table.$capture_state();
    assert.equal(get(workspace.appliedResultStatus), status);
    assert.equal(get(workspace.totalFilteredRows), 0);
    assert.equal(state.totalHeight, 0);
    assert.equal(state.$selectedCount, 0);
    assert.equal(state.virtualRows.length, 0);
    assert.equal(state.rowSlots.length, 0);
  };
  const applying = search('keep');
  await settle();
  assert.deepEqual(offsets, [0], 'prefetch waits for the first result');
  assertEmpty('pending');
  first.resolve();
  await applying; await settle();
  assert.equal(get(workspace.appliedResultStatus), 'ready');
  assert.deepEqual(offsets, [0, PAGE_SIZE]);

  // A prefetched page observes a change on disk while page zero stays on screen.
  revision = 1;
  await queries.requestPage(1, true); await settle();
  assert.deepEqual(offsets, [0, PAGE_SIZE, PAGE_SIZE, 0]);
  assert.equal(table.$capture_state().virtualRows[0].row.memo, 'reviewed externally');
  assert.equal(get(workspace.scrollTop), 0);

  await search('narrow');
  workspace.selectAllRows(true);
  await tick();
  assert.equal(table.$capture_state().totalHeight, 21 * get(workspace.rowHeight));
  assert.equal(table.$capture_state().$selectedCount, 21);
  const changed = search('bad');
  await settle();
  assertEmpty('pending');
  failed.reject(new Error('Invalid search expression.'));
  await changed; await tick();
  assert.equal(get(workspace.queryError)?.message, 'Invalid search expression.');
  assertEmpty('unavailable');
  table.$destroy(); workspace.dispose();
}
for (const succeeds of [false, true]) {
  const offsets = [], pending = Promise.withResolvers();
  const memo = 'n'.repeat(PAGE_CACHE_MAX_BYTES);
  const total = PAGE_SIZE + 1;
  const { workspace, mount } = setup('case', total, ({ offset }) => {
    offsets.push(offset);
    return { rows: [row(offset, offset === PAGE_SIZE && succeeds ? memo : '')], annotation_revision: succeeds ? 1 : 0 };
  }, { updateFlag: () => pending.promise });
  workspace.appliedResultStatus.set('ready');
  workspace.totalFilteredRows.set(total);
  const height = get(workspace.rowHeight);
  workspace.viewportHeight.set(height);
  workspace.scrollTop.set(maxScrollTop(total, height, height));
  const cached = normalizeRow(row(PAGE_SIZE));
  workspace.registerLoadedPage(0, 0, [normalizeRow(row(0))]);
  workspace.registerLoadedPage(1, PAGE_SIZE, [cached]);
  const table = await mount();
  const saving = workspace.saveAnnotation('case', cached, { memo }).catch(() => false);
  workspace.viewportHeight.set(28 * height); await settle();
  assert.equal(workspace.currentVisiblePage(), 0);
  assert.deepEqual(offsets, []);
  if (succeeds) pending.resolve({ entry: { flag: '', memo, tags: [], bookmarked: false }, revision: 1, flaggedRecords: 0 });
  else pending.reject(Error('disk full'));
  assert.equal(await saving, succeeds);
  await settle();
  assert.deepEqual(offsets.toSorted((a, b) => a - b), [0, PAGE_SIZE], 'a settled edit reloads both visible pages');
  assert.equal(get(workspace.largePages).has(1), succeeds);
  assert.equal(get(workspace.rowsCache).has(PAGE_SIZE), !succeeds);
  const slots = table.$capture_state().virtualRows.filter(item => item.position >= PAGE_SIZE);
  assert.ok(slots.length > 0, 'the adjacent page remains inside the rendered range');
  if (!succeeds) assert.ok(slots.every(item => item.row), 'a recovered page must not remain blank');
  await settle();
  assert.equal(offsets.length, 2, 'an oversized stored page stays blocked without repeated reads');
  table.$destroy(); workspace.dispose();
}
`));

test('wide tables preserve visible rows during column changes and recover from viewport overflow', () => runSvelteTest(tableSetup + String.raw`
for (const hideWhileReading of [false, true]) {
  const columns = Array.from({ length: 140 }, (_, i) => 'c' + i);
  const cell = { kind: 'string', text: 'x'.repeat(256), length: 318, truncated: true };
  const gate = Promise.withResolvers();
  const calls = [];
  const { workspace, queries, mount } = setup('wide', 500, async args => {
    calls.push(args);
    if (calls.length === 1) await gate.promise;
    const cells = Object.fromEntries(args.pageColumns.map(column => [column, cell]));
    const rows = Array.from({length: Math.min(args.limit, 250 - args.offset)}, (_, i) => ({
      ...row(args.offset + i + 100, '', cells), flag: 'critical',
    }));
    return { rows, total_filtered_rows: 250, annotated_total: 250, annotated_filtered: 250 };
  }, {
    columns, maxChars: 318, filters: { search: 'needle', flagFilter: 'critical' },
  });
  workspace.viewportHeight.set(800);
  workspace.rowSelection.set({ ids: new Set([101]) });
  const table = await mount();
  const firstPage = queries.requestPage(0);
  await settle();
  const size = get(workspace.pageSize);
  assert.ok(size > 1 && size < 250);
  if (hideWhileReading) workspace.hiddenColumns.set(new Set(columns.slice(1)));
  gate.resolve(); await firstPage; await settle();
  const first = table.$capture_state().virtualRows[0].row;
  assert.equal(first.row_index, 100);
  assert.equal(Object.keys(first.cells).length, hideWhileReading ? 1 : columns.length);
  const height = get(workspace.rowHeight);
  for (const target of [size - 1, size, 125, 249, 0]) {
    workspace.scrollTop.set(Math.min(target * height, maxScrollTop(250, 800, height)));
    await settle();
    const visible = table.$capture_state().virtualRows;
    assert.ok(visible.some(item => item.position === target));
    assert.ok(visible.every(item => item.row?.row_index === 100 + item.position));
    assert.ok(estimatePageBytes([...get(workspace.rowsCache).values()]) <= PAGE_CACHE_MAX_BYTES);
  }
  assert.equal(get(workspace.largePages).size, 0);
  assert.deepEqual([...get(workspace.rowSelection).ids], [101]);
  assert.ok(calls.every(args => args.search === 'needle' && args.flagFilter === 'critical' && args.offset % size === 0));
  if (hideWhileReading) {
    assert.deepEqual(calls.map(({offset, limit}) => [offset, limit]), [[0, size], [size, 250 - size]]);
    assert.deepEqual(calls[1].pageColumns, [columns[0]]);
  } else assert.ok(calls.every(args => args.limit === size));
  const reads = calls.length; await settle(); assert.equal(calls.length, reads);
  table.$destroy(); workspace.dispose();
}
{
  const columns = Array.from({ length: 2048 }, (_, i) => 'c' + i);
  const value = (id, column) => (id + ' ' + column).padEnd(256, '!');
  const calls = [];
  const held = Promise.withResolvers();
  const { workspace, queries, mount } = setup('dense', 30, async args => {
    calls.push(args);
    if (calls.length === 2) await held.promise;
    const rows = Array.from({ length: Math.min(args.limit, 30 - args.offset) }, (_, i) => {
      const id = 29 - args.offset - i;
      const cells = Object.fromEntries(args.pageColumns.map(column => [column,
        { kind: 'string', text: value(id, column), length: 256, truncated: false }]));
      return row(id, '', cells);
    });
    return { rows };
  }, {
    columns, maxChars: 256, filters: { search: '!', searchColumns: ['c999'] },
  });
  workspace.viewportHeight.set(640);
  workspace.tableWidth.set(1200);
  const table = await mount();
  const state = () => table.$capture_state();
  const check = async () => {
    await settle();
    const { virtualRows, renderedColumns } = state();
    assert.equal(get(workspace.pendingPageCount), 0);
    assert.ok(estimatePageBytes([...get(workspace.rowsCache).values()]) <= PAGE_CACHE_MAX_BYTES);
    assert.ok(virtualRows.length >= 20);
    for (const {row, position} of virtualRows) {
      assert.equal(row?.row_index, 29 - position);
      for (const {id} of renderedColumns) assert.equal(row.displayCache[id], value(29 - position, id));
    }
  };
  await queries.requestPage(0); await check();
  workspace.toggleRowSelection(0);
  workspace.scrollTop.set(maxScrollTop(30, 640, get(workspace.rowHeight)));
  const initialColumns = state().renderedColumns;
  const initialPage = get(workspace.pageColumns);
  workspace.scrollLeft.set(800); await check();
  assert.notEqual(state().renderedColumns, initialColumns);
  assert.equal(get(workspace.pageColumns), initialPage, 'panning within a block preserves the page projection');
  assert.equal(calls.length, 1, 'small scrolls reuse the page');
  table.$inject_state({ focusedColumnId: 'c10' });
  workspace.scrollLeft.set(80 * 250); await settle();
  assert.equal(calls.length, 2);
  assert.equal(state().virtualRows.at(-1).row.displayCache.c10, value(0, 'c10'));
  workspace.scrollLeft.set(state().horizontalMaximum); await settle();
  held.resolve(); await check();
  const last = state().virtualRows.at(-1).row;
  for (const column of ['c0', 'c10', 'c2047']) assert.equal(last.displayCache[column], value(0, column));
  assert.equal(last.cells.c250, undefined, 'the abandoned projection cannot replace the last window');
  assert.equal(get(workspace.visibleColumns).length, columns.length, 'the export projection is independent');
  assert.deepEqual([...get(workspace.rowSelection).ids], [0]);
  assert.ok(calls.every(args => args.pageColumns.length < columns.length && args.searchColumns[0] === 'c999'));
  workspace.hiddenColumns.set(new Set(columns.filter(id => id !== 'c999'))); await check();
  assert.equal(state().virtualRows.at(-1).row.displayCache.c999, value(0, 'c999'));
  workspace.hiddenColumns.set(new Set()); await check();
  const count = calls.length;
  await settle(); assert.equal(calls.length, count);
  table.$destroy(); workspace.dispose();
}
{
  const memo = 'n'.repeat(PAGE_CACHE_MAX_BYTES / 4);
  let reads = 0;
  const { workspace, queries, mount } = setup('notes', 5, ({ offset, limit }) => {
    reads++;
    const rows = Array.from({ length: Math.min(limit, 5 - offset) }, (_, i) => row(offset + i, memo, {}));
    return { rows };
  }, { columns: [] });
  const height = get(workspace.rowHeight);
  workspace.viewportHeight.set(5 * height);
  const table = await mount();
  await queries.requestPage(0); await settle();
  assert.deepEqual([...get(workspace.overflowPages)], [3, 4], 'only visibly evicted pages show a cache notice');
  assert.equal(get(workspace.largePages).size, 0, 'each page alone fits');
  const idle = reads; await settle(); assert.equal(reads, idle);
  workspace.viewportHeight.set(2 * height);
  workspace.scrollTop.set(3 * height); await settle();
  assert.deepEqual(table.$capture_state().virtualRows.slice(3).map(item => item.row?.row_index), [3, 4]);
  assert.equal(get(workspace.overflowPages).size, 0);
  table.$destroy(); workspace.dispose();
}
`));
