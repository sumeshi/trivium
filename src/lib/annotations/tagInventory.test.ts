import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('the tag list stays on a clamped page when the available tags grow again', () => runSvelteTest(String.raw`
const pending = [];
const backend = {
  listProjectTags: ({ offset }) => new Promise(resolve => pending.push({ offset, resolve })),
};
globalThis.__annotations = writable({});
globalThis.__workspace = {
  backend: writable(backend),
  currentProjectId: writable('case'),
  beginPanelRead: () => () => false,
  createReadScope: () => ({ run: (_key, _api, callback) => callback('read'), cancel() {}, dispose() {} }),
};
const Panel = await compileHeadless('annotations/TagsPanel');
const panel = await mountHeadless(Panel);
const state = () => panel.$capture_state();
const flush = async () => { await tick(); await Promise.resolve(); await tick(); };
const revision = async value => { globalThis.__annotations.set({ case: { tags: value } }); await flush(); };
const complete = async (index, offset, total) => {
  pending[index].resolve({
    offset, total, pageSize: 100,
    tags: Array.from({ length: Math.min(100, total - offset) }, (_, index) => ({ tag: 'tag ' + (offset + index), count: 1 })),
  });
  await flush();
};

await complete(0, 0, 201);
panel.$set({ offset: 100 });
await flush();
await complete(1, 100, 201);
panel.$set({ offset: 200 });
await flush();
await complete(2, 200, 201);
assert.equal(state().inventory.offset, 200);

globalThis.__annotations.set({case:{all:1,flags:1,tags:0}});
await flush();
assert.equal(pending.length,3,'unrelated edits keep the inventory and page');
await revision(1);
assert.equal(pending[3].offset, 200);
await complete(3, 100, 199);
assert.equal(state().offset, 100, 'Accept the page the engine actually returned.');
assert.equal(state().loading, false, 'The clamped response completes loading.');
assert.equal(pending.length, 4, 'Clamping already delivered the new page.');

await revision(2);
assert.equal(pending[4].offset, 100);
await revision(3);
assert.equal(pending[5].offset, 100);
await complete(4, 0, 0);
assert.equal(state().offset, 100, 'An older revision cannot move the current page.');
assert.equal(state().loading, true);
await complete(5, 100, 201);

panel.$set({ offset: 200 });
await flush();
await complete(6, 200, 201);
await revision(4);
await complete(7, 0, 0);
assert.equal(state().offset, 0);
await revision(5);
assert.equal(pending[8].offset, 0);
await complete(8, 0, 201);
assert.equal(state().inventory.offset, 0);
assert.equal(state().loading, false);
panel.$destroy();
`));

test('tag loading errors retain the last page and retry focus belongs to one request', () => runSvelteTest(String.raw`
const pending = [];
const backend = {
  listProjectTags: ({ offset }) => new Promise((resolve, reject) => pending.push({ offset, resolve, reject })),
};
globalThis.__annotations = writable({});
globalThis.__workspace = {
  backend: writable(backend),
  currentProjectId: writable('case'),
  beginPanelRead: () => () => false,
  createReadScope: () => ({ run: (_key, _api, callback) => callback('read'), cancel() {}, dispose() {} }),
};
const Panel = await compileHeadless('annotations/TagsPanel');
const panel = await mountHeadless(Panel);
const state = () => panel.$capture_state();
const flush = async () => { await tick(); await Promise.resolve(); await tick(); };
const page = (offset, total) => ({
  offset, total, pageSize: 100,
  tags: Array.from({ length: Math.min(100, total - offset) }, (_, index) => ({ tag: 'tag ' + (offset + index), count: 1 })),
});
pending[0].resolve(page(0, 201));
await flush();
assert.equal(state().inventory.offset, 0);
panel.$set({ offset: 100 });
await flush();
assert.equal(pending.length, 2);
pending[1].reject(new Error('Network dropped'));
await flush();
assert.equal(state().error, 'Network dropped');
assert.equal(state().inventory.offset, 0, 'a pagination error keeps the existing inventory');
assert.equal(state().lastKey, 'case:100:0');
state().movePage(1);
await flush();
assert.equal(pending.length, 2, 'page navigation is disabled while the failed page is shown');
let focused = '';
const retryTrigger = { isConnected: false };
document.activeElement = retryTrigger;
panel.$inject_state({
  previousPage: { focus() { focused = 'previous'; } },
  nextPage: { focus() { focused = 'next'; } },
  panelEl: { focus() { focused = 'panel'; } },
});
state().retry();
await flush();
assert.equal(state().error, '');
assert.equal(pending.length, 3);
assert.equal(pending[2].offset, 100, 'Retry requests the failed page again');
pending[2].resolve(page(100, 201));
await flush();
assert.equal(state().inventory.offset, 100);
assert.equal(state().error, '');
assert.equal(focused, 'previous', 'Retry returns to the enabled Previous button');
panel.$destroy();

const fresh = await mountHeadless(Panel);
const freshState = () => fresh.$capture_state();
await flush();
assert.equal(pending.length, 4);
pending[3].reject(new Error('Catalog unavailable'));
await flush();
assert.equal(freshState().inventory, null);
assert.equal(freshState().error, 'Catalog unavailable');
assert.equal(freshState().lastKey, 'case:0:0');
focused = '';
document.activeElement = document.body;
fresh.$inject_state({
  panelEl: { focus() { focused = 'panel'; } },
  previousPage: { focus() { focused = 'previous'; } },
  nextPage: { focus() { focused = 'next'; } },
  retryButton: { focus() { focused = 'retry'; } },
});
freshState().retry();
await flush();
assert.equal(freshState().error, '');
assert.equal(pending.length, 5);
assert.equal(pending[4].offset, 0);
pending[4].resolve(page(0, 3));
await flush();
assert.equal(freshState().inventory.tags.length, 3);
assert.equal(focused, 'panel', 'Retry returns to the panel if no page controls are shown');
focused = '';
globalThis.__annotations.set({ case: { tags: 1 } });
await flush();
pending[5].reject(new Error('Unavailable'));
await flush();
freshState().retry();
pending[6].reject(new Error('Still unavailable'));
await flush();
assert.equal(focused, 'retry', 'A repeated retry failure returns focus to Retry');
focused = '';
freshState().retry();
pending[7].resolve(page(0, 201));
await flush();
assert.equal(focused, 'next', 'Previous is unavailable on the first page');
focused = '';
globalThis.__annotations.set({ case: { tags: 2 } });
await flush();
pending[8].resolve(page(0, 4));
await flush();
assert.equal(freshState().inventory.tags.length, 4);
assert.equal(focused, '', 'A background refresh cannot inherit focus from a retry');
fresh.$destroy();
`));
