import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('bookmark pagination returns to the last available page after external removals', () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
globalThis.__annotations = writable({});
workspace.currentProjectId.set('case');
let total = 101;
const offsets = [];
workspace.backend.set({
  async queryProjectRows({ offset, limit, bookmarkedOnly }) {
    assert.equal(bookmarkedOnly, true);
    offsets.push(offset);
    const rows = Array.from({ length: Math.min(total - offset, limit) }, (_, i) => ({ row_index: i + offset }));
    return { rows, total_filtered_rows: total };
  },
});
const menu = await mountHeadless(await compileHeadless('annotations/BookmarksMenu'));
const view = () => menu.$capture_state();
const settle = async () => {
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(view().pending, false);
  assert.equal(view().error, '');
};
await settle();
view().movePage(1);
await settle();
total = 99;
view().movePage(1);
await settle();
assert.equal(view().pageStart, 50);
assert.equal(view().bookmarks.length, 49);
view().movePage(-1);
await settle();
total = 50;
view().movePage(1);
await settle();
assert.equal(view().pageStart, 0);
assert.equal(view().total, 50);
assert.equal(view().bookmarks.length, 50);
assert.deepEqual(offsets, [0, 50, 100, 50, 0, 50, 0]);
menu.$destroy();
workspace.dispose();
`));
