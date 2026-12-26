import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('bookmarks show a restored backup and return to the last available page after removals', () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
globalThis.__annotations = (await import('./src/lib/annotations/annotationVersions.ts')).annotationVersions;
workspace.currentProjectId.set('case');
workspace.observeAnnotations({ revision: 3, generation: "original" });
let revision = 1;
let total = 101;
const offsets = [];
workspace.backend.set({
  async queryProjectRows({ offset, limit, bookmarkedOnly }) {
    assert.equal(bookmarkedOnly, true);
    offsets.push(offset);
    const rows = Array.from({ length: Math.min(total - offset, limit) }, (_, i) => ({ row_index: i + offset }));
    return { rows, total_filtered_rows: total, annotation_revision: revision, annotation_generation: "restored-" + revision };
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
assert.equal(view().bookmarks.length, 50);
assert.equal(workspace.annotationSnapshot().revision, 1);
view().movePage(1);
await settle();
total = 99;
revision++;
view().movePage(1);
await settle();
assert.equal(workspace.annotationSnapshot().revision, 2);
assert.equal(view().pageStart, 50);
assert.equal(view().bookmarks.length, 49);
view().movePage(-1);
await settle();
const filter = Object.assign(new HTMLElement(), {
  isConnected: true, focus() { document.activeElement = this; }, scrollIntoView() {},
});
const next = new HTMLElement();
const pageControls = { ownerDocument: document, contains: node => node === next,
  get isConnected() { return view().total > 50; } };
menu.$inject_state({ filter, pageControls });
document.activeElement = next;
total = 50;
view().movePage(1);
await settle();
assert.equal(document.activeElement, filter, 'the filter takes focus when paging controls disappear');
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
workspace.observeAnnotations({ revision: 0 });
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
