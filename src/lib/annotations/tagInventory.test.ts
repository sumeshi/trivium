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
