import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const setup = String.raw`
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
const flush = () => new Promise(done => setImmediate(done));
`;

test('only the active tag list can report an earlier save failure before reading the inventory', () => runSvelteTest(setup + String.raw`
const { queueAnnotationWrite } = await import('./src/lib/annotations/annotationWrites.ts');
const write = Promise.withResolvers();
const failed = assert.rejects(queueAnnotationWrite('case', () => write.promise), /Disk full/);
const closed = await mountHeadless(Panel);
await flush();
assert.equal(pending.length, 0);
closed.$destroy();
write.reject(new Error('Disk full'));
await failed;
await flush();
const panel = await mountHeadless(Panel);
await flush();
assert.equal(pending.length, 0);
assert.match(panel.$capture_state().error, /Tags stopped because an annotation could not be saved/);
document.activeElement = { isConnected: true };
panel.$capture_state().retry();
await flush();
assert.equal(pending.length, 1);
pending[0].resolve({ offset: 0, total: 0, pageSize: 100, tags: [] });
await flush();
assert.equal(panel.$capture_state().error, '');
assert.equal(panel.$capture_state().inventory.total, 0);
panel.$destroy();
`));

test('the tag list follows revisions and stays on the page returned by the engine', () => runSvelteTest(setup + String.raw`
globalThis.__workspace.beginPanelRead = () => snapshot => {
  if (snapshot) globalThis.__annotations.set({ case: { tags: snapshot.revision } });
};
const panel = await mountHeadless(Panel);
const state = () => panel.$capture_state();
const revision = async value => { globalThis.__annotations.set({ case: { tags: value } }); await flush(); };
const complete = async (index, offset, total) => {
  pending[index].resolve({
    offset, total, pageSize: 100,
    tags: Array.from({ length: Math.min(100, total - offset) }, (_, index) => ({ tag: 'tag ' + (offset + index), count: 1 })),
  });
  await flush();
};

await flush();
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
assert.equal(state().inventory, null, 'old tag counts and actions retire as soon as the revision changes');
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
assert.equal(state().inventory, null, 'an older response cannot revive the tag list');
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
pending[8].resolve({ offset: 0, total: 1, pageSize: 100, tags: [{ tag: 'new', count: 2 }], annotation_snapshot: { revision: 6 } });
await flush();
assert.equal(state().inventory.offset, 0);
assert.equal(state().inventory.tags[0].tag, 'new');
assert.equal(pending.length, 9, 'observing the response revision must not trigger another read');
assert.equal(state().loading, false);
panel.$destroy();
`));

test('tag loading errors retain the last page and retry focus belongs to one request', () => runSvelteTest(setup + String.raw`
const panel = await mountHeadless(Panel);
const state = () => panel.$capture_state();
const page = (offset, total) => ({
  offset, total, pageSize: 100,
  tags: Array.from({ length: Math.min(100, total - offset) }, (_, index) => ({ tag: 'tag ' + (offset + index), count: 1 })),
});
await flush();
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
state().movePage(1);
await flush();
assert.equal(pending.length, 2, 'page navigation is disabled while the failed page is shown');
let focused = '';
const retryTrigger = { isConnected: false };
document.activeElement = retryTrigger;
const pager = { focus() { focused = 'pager'; }, showPage() {} };
const panelEl = { focus() { focused = 'panel'; }, scrollIntoView() {} };
panel.$inject_state({ pager, panelEl });
state().retry();
await flush();
assert.equal(state().error, '');
assert.equal(pending.length, 3);
assert.equal(pending[2].offset, 100, 'Retry requests the failed page again');
pending[2].resolve(page(100, 201));
await flush();
assert.equal(state().inventory.offset, 100);
assert.equal(state().error, '');
assert.equal(focused, 'pager', 'Retry returns to the page controls');
panel.$destroy();

const fresh = await mountHeadless(Panel);
const freshState = () => fresh.$capture_state();
await flush();
assert.equal(pending.length, 4);
pending[3].reject(new Error('Catalog unavailable'));
await flush();
assert.equal(freshState().inventory, null);
assert.equal(freshState().error, 'Catalog unavailable');
focused = '';
document.activeElement = document.body;
fresh.$inject_state({
  panelEl,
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
assert.equal(freshState().inventory, null, 'a failed refresh must not expose outdated tag actions');
freshState().retry();
await flush();
pending[6].reject(new Error('Still unavailable'));
await flush();
assert.equal(focused, 'retry', 'A repeated retry failure returns focus to Retry');
focused = '';
freshState().retry();
fresh.$inject_state({ pager });
await flush();
pending[7].resolve(page(0, 201));
await flush();
assert.equal(focused, 'pager', 'Retry finds newly available page controls');
focused = '';
globalThis.__annotations.set({ case: { tags: 2 } });
await flush();
pending[8].resolve(page(0, 4));
await flush();
assert.equal(freshState().inventory.tags.length, 4);
assert.equal(focused, '', 'A background refresh cannot inherit focus from a retry');
fresh.$destroy();
`));
