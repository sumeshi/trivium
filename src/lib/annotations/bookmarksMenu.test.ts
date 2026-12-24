import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('bookmark pagination returns to the last available page after external removals', () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
globalThis.__annotations = (await import('./src/lib/annotations/annotationVersions.ts')).annotationVersions;
workspace.currentProjectId.set('case');
workspace.observeAnnotationRevision(0);
let revision = 0;
let total = 101;
const offsets = [];
workspace.backend.set({
  async queryProjectRows({ offset, limit, bookmarkedOnly }) {
    assert.equal(bookmarkedOnly, true);
    offsets.push(offset);
    const rows = Array.from({ length: Math.min(total - offset, limit) }, (_, i) => ({ row_index: i + offset }));
    return { rows, total_filtered_rows: total, annotation_revision: revision };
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
revision++;
view().movePage(1);
await settle();
assert.equal(workspace.annotationRevision(), 1);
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

test('bookmark menu reports an unacknowledged annotation save failure before reading rows', () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
import { queueAnnotationWrite } from './src/lib/annotations/annotationWrites.ts';
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
globalThis.__annotations = (await import('./src/lib/annotations/annotationVersions.ts')).annotationVersions;
workspace.currentProjectId.set('case');
workspace.observeAnnotationRevision(0);
let queries = 0;
workspace.backend.set({
  async queryProjectRows() {
    queries += 1;
    return { rows: [], total_filtered_rows: 0, annotation_revision: 0 };
  },
});
await queueAnnotationWrite('case', async () => { throw new Error('Disk full.'); }).catch(() => {});
const menu = await mountHeadless(await compileHeadless('annotations/BookmarksMenu'));
const view = () => menu.$capture_state();
for (let index = 0; index < 5; index += 1) await new Promise(resolve => setImmediate(resolve));
assert.equal(queries, 0, 'stale annotations must not be read after a failed write');
assert.equal(view().pending, false);
assert.match(view().error, /Bookmarks stopped because an annotation could not be saved/);
assert.deepEqual(view().bookmarks, []);
menu.$destroy();
workspace.dispose();
`));
