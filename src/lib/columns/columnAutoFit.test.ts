import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const fixture = String.raw`
import { get } from 'svelte/store';
import { MAX_DATA_WIDTH, normalizeRow } from './src/lib/table/state.ts';
const Table = await compileHeadless('table/DataTable');
const settle = async () => { for (let i = 0; i < 24; i++) await tick(); };
globalThis.getComputedStyle = element => element.style;
document.createRange = () => ({
  selectNodeContents(element) { this.width = element.width; },
  getBoundingClientRect() { return { width: this.width }; },
});
const measurements = [];
document.createElement = () => ({ getContext: () => ({
  measureText(value) { measurements.push(value); return { width: value.length * 8 }; },
}) });
const element = (children = {}, style = {}) => ({
  ownerDocument: document, style, querySelector: selector => children[selector] ?? null,
});
const heading = (columnId, width, sorted) => {
  const label = { ...element(), width };
  const sort = element({
    '.column-heading-title': element({ '.header-label': label }), '.header-label': label,
    '.sort-indicator': sorted ? { width: 8 } : null,
  }, { paddingLeft: '8px', columnGap: '5px' });
  const actions = { ...element({}, { marginRight: '7px' }), getBoundingClientRect: () => ({ width: 16 }) };
  return { ...element({ '.column-sort': sort, '.column-actions-trigger': actions }), dataset: { columnId } };
};
const headers = [heading('a', 10, false), heading('b', 122, true)];
const header = { querySelectorAll: () => headers, scrollLeft: 0,
  querySelector: () => element({ '.note-label': { width: 32 } }) };
const cell = (columnId, width) => ({
  ...element({ '.cell-text': { ...element(), width } }, { paddingLeft: '12px', paddingRight: '12px' }),
  dataset: { columnId }, getAttribute: () => null,
});
const rows = [3, 4, 1, 0, 2].map(position => {
  const cells = [cell('a', [900, 148.2, 12, 50, 850][position]), cell('b', [900, 12, 24, 10, 850][position])];
  const top = position * 32;
  return {
    ...element({ '[data-column-id]': cells[0] }), querySelectorAll: () => cells,
    dataset: { position, rowIndex: [7, 9, 2, 8, 1][position] },
    getBoundingClientRect: () => ({ top, bottom: top + 32 }),
  };
});
// The first and last loaded rows are overscan. Rows 1 and 3 are partially visible.
const body = {
  isConnected: true, scrollTop: 0, scrollLeft: 0, clientHeight: 58, clientTop: 4, clientWidth: 620, clientLeft: 0,
  getBoundingClientRect: () => ({ top: 36, left: 0 }), querySelectorAll: () => rows,
};
const open = async (workspace, heading = headers[0]) => {
  globalThis.__workspace = workspace;
  workspace.bodyScrollEl.set(body);
  workspace.headerScrollEl.set(header);
  const table = await mountHeadless(Table);
  const errors = [];
  table.$on('notify', event => errors.push(event.detail.message));
  const trigger = { isConnected: true, closest: () => heading, focus: () => { document.activeElement = trigger; },
    getBoundingClientRect() {
      const { left, width } = table.$capture_state().columnLayout.byId.get(heading.dataset.columnId);
      return { left: left - header.scrollLeft, right: left + width - header.scrollLeft };
    },
  };
  const fit = async () => {
    table.$inject_state({ columnMenu: { projectId: 'case', columnId: heading.dataset.columnId, trigger } });
    await tick();
    await table.$capture_state().fitColumns();
  };
  return { table, errors, fit, trigger };
};
const text = value => ({ kind: 'string', text: value });
const data = index => ({ row_index: index, cells: {
  a: text('a'), b: text('b'), time: { ...text('raw'), datetime_nanos: '0' },
  wide: text(index === 8 ? 'w'.repeat(240) : 'short'), tiny: text('x'), label: text(''),
}, tags: [], memo: '', flag: '', bookmarked: false });
`;

test('auto-fit persists one layout using visible rows, headers and formatted virtual cells without extra reads', () =>
  runSvelteTest(fixture + String.raw`
const columns = ['a', 'hidden', 'b', 'time', 'wide', 'tiny', 'label'];
const saved = { search: '', searchColumns: [], flagFilter: 'all', bookmarkedOnly: false,
  sortKey: 'b', sortDirection: 'asc', hiddenColumns: ['hidden'], columnWidths: { hidden: 470, tiny: 300 }, logicalRow: 0,
  noteColumnWidth: 199, columnFormats: { time: 'iso' },
  condition: { type: 'group', id: 'root', kind: 'and', collapsed: false, children: [] } };
const metadata = columns.map((id, order) => ({ id, order, source: id, label: id === 'label' ? 'long header' : id }));
const detail = { project: { meta: { id: 'case', total_records: 10, columns: metadata } },
  columns, column_kinds: { time: 'datetime' }, column_max_chars: {}, iocs: [] };
const writes = [], reads = [];
const backend = {
  loadViewState: async () => ({ status: 'ok', state: saved }), cancelRequest: async () => 0,
  saveViewState: async ({ state }) => writes.push(state),
  queryProjectRows: async args => {
    reads.push(args);
    return { rows: [7, 9, 2, 8, 1].map(data), offset: 0, total_rows: 10, total_filtered_rows: 5,
      annotated_total: 0, annotated_filtered: 0, annotation_revision: 0 };
  },
};
const project = await mountHeadless(await compileHeadless('ProjectView'), { projectDetail: detail, backend });
await settle();
const { workspace } = project.$capture_state();
const { table, errors, fit, trigger } = await open(workspace);
const before = get(workspace.columnWidths);
delete rows[0].dataset.rowIndex;
table.$capture_state().fitColumn(null);
table.$capture_state().fitColumn('a');
assert.equal(get(workspace.columnWidths.note), 199, 'an unloaded visible row keeps the Note width');
assert.equal(get(workspace.columnWidths), before);
rows[0].dataset.rowIndex = 8;
delete rows[1].dataset.rowIndex; // Unloaded overscan does not affect visible rows.
table.$capture_state().fitColumn('a');
assert.equal(get(workspace.columnWidths).get('a'), 175);
await fit();
assert.deepEqual(errors, []);
assert.equal(document.activeElement, trigger);
assert.equal(table.$capture_state().columnMenu, null);
const measured = { a: 175, b: 168, time: 186, wide: MAX_DATA_WIDTH, label: 121 };
assert.equal(get(workspace.columnWidths).get('tiny'), 80, 'fitting back to the default removes the saved override');
assert.equal(reads.length, 1, 'the original page already included every preview');
await project.saveBeforeTabClose();
assert.deepEqual(writes.at(-1).columnWidths, { ...measured, hidden: 470 });
assert.equal(writes.at(-1).noteColumnWidth, 199);
assert.equal(writes.at(-1).sortKey, 'b');
table.$destroy();
project.$destroy();
`));

test('a deferred projection reads only the visible result positions and rejects changed rows and late writes', () =>
  runSvelteTest(fixture + String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
const workspace = createWorkspaceController();
const columns = ['a', 'b', 'tiny', ...Array.from({ length: 200 }, (_, i) => 'field' + i)];
const labels = columns.map(id => ({ id, label: id === 'field0' ? 'w'.repeat(130) : id }));
workspace.projectDetail.set({ project: { meta: { id: 'case', total_records: 10, columns: labels } }, columns, column_kinds: {} });
workspace.currentProjectId.set('case');
workspace.columnWidths.initialize(get(workspace.projectDetail));
workspace.frozenThrough.set('');
workspace.columnWidths.resize([['a', 410]]);
workspace.sortKey.set('b');
workspace.appliedFilters.update(filters => ({ ...filters, search: 'needle' }));
workspace.totalFilteredRows.set(5);
workspace.appliedResultStatus.set('ready');
workspace.resultToken.set('snapshot');
// A horizontal scroll can expose a heading before its preview arrives.
rows[0].querySelectorAll()[0].getAttribute = () => 'true';
workspace.registerLoadedPage(0, 0, [7, 9, 2, 8, 1].map(id => {
  const row = data(id);
  if (id === 8) delete row.cells.a;
  return normalizeRow(row);
}));
const calls = [];
let delay, changed = false;
const sample = (row, id) => {
  const index = Number(id.slice(5));
  if (index % 20 === 0) return text('host');
  return { ...text(row === 8 && index > 180 ? 'twelve chars' : id + row), truncated: id === 'field198' };
};
workspace.backend.set({ cancelRequest: async () => 0, queryProjectRows: async args => {
  calls.push(args);
  if (delay) await delay.promise;
  return { offset: args.offset, result_token: 'snapshot', rows: [9, 2, changed ? 1 : 8].map(row_index => ({
    row_index, cells: Object.fromEntries(args.pageColumns.map(id => [id, sample(row_index, id)]))
  })) };
} });
const { table, errors, fit, trigger } = await open(workspace, headers[1]);
body.scrollLeft = header.scrollLeft = 410;
table.$capture_state().fitColumn('a');
assert.equal(get(workspace.columnWidths).get('a'), 410, 'single-column fit waits for the new horizontal window');
await fit();
assert.equal(calls.length, 1);
const { offset, limit, sortKey, search, pageColumns } = calls[0];
assert.deepEqual([offset, limit, sortKey, search], [1, 3, 'b', 'needle']);
assert.deepEqual(pageColumns, ['a', ...columns.slice(4)], 'a header at maximum width needs no previews');
const measured = get(workspace.columnWidths);
assert.equal(document.activeElement, trigger);
assert.equal(body.scrollLeft, measured.get('a'), 'keep the focused header in view when the preceding column shrinks');
assert.equal(measured.get('field0'), MAX_DATA_WIDTH);
assert.equal(measurements.filter(value => value === 'host').length, 1);
assert.equal(measurements.filter(value => value === 'twelve chars').length, 1);
assert.equal(measured.get('field198'), 130, 'the preview includes its truncation marker');
assert.equal(measured.get('field199'), 122);
changed = true;
await fit();
assert.match(errors[0], /visible rows changed/);
delay = Promise.withResolvers();
const pending = fit();
await tick();
assert.equal(calls.length, 3);
workspace.hiddenColumns.set(new Set(['field199']));
await tick();
delay.resolve();
await pending;
assert.equal(get(workspace.columnWidths), measured, 'a changed layout cannot receive stale widths');
assert.equal(errors.length, 1);
workspace.totalFilteredRows.set(0);
await fit();
assert.equal(table.$capture_state().canFitColumns, false);
assert.equal(calls.length, 3, 'an empty result leaves the widths untouched');
table.$destroy();
workspace.dispose();
`));

test('auto-fit stops requesting columns once their width reaches the limit', () => runSvelteTest(fixture + String.raw`
const { visibleColumnWidths } = await import('./src/lib/columns/columnAutoFit.ts');
const requests = [];
rows.forEach(row => { row.dataset.position *= 2; });
const widths = await visibleColumnWidths({
  viewport: body, header, columns: ['a', 'b', 'c', 'd'], labels: new Map(), formats: {}, cache: new Map(),
  read: async (offset, limit, ids) => {
    requests.push(ids);
    const row_index = rows.find(row => row.dataset.position === offset).dataset.rowIndex;
    return [{ row_index, cells: { c: text('w'.repeat(200)), d: text(offset === 2 ? 'short' : 'w'.repeat(200)) } }];
  },
});
assert.deepEqual(requests, [['c','d'], ['d']]);
assert.equal(widths.get('c'), MAX_DATA_WIDTH);
assert.equal(widths.get('d'), MAX_DATA_WIDTH);
`));
