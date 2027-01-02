import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const setup = String.raw`
import { setImmediate as flush } from 'node:timers/promises';
import { markAnnotationsChanged } from './src/lib/annotations/annotationVersions.ts';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
const workspace = globalThis.__workspace = createWorkspaceController();
workspace.currentProjectId.set('case');
const pending = [];
workspace.backend.set({
  listProjectTags: ({ offset }) => new Promise((resolve, reject) => pending.push({ offset, resolve, reject })),
  cancelRequest: async () => 0,
});
const Panel = await compileHeadless('annotations/TagsPanel');
const tagsChanged = async () => {
  markAnnotationsChanged('case', { previousFlag: '', flag: '', tagsChanged: true });
  await flush();
};
const complete = async (index, offset, total) => {
  pending[index].resolve({
    offset, total, pageSize: 100,
    tags: Array.from({ length: Math.min(100, total - offset) }, (_, i) => ({ tag: 'tag ' + (offset + i), count: 1 })),
  });
  await flush();
};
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
await complete(0, 0, 0);
assert.equal(panel.$capture_state().error, '');
assert.equal(panel.$capture_state().inventory.total, 0);
panel.$destroy();
workspace.dispose();
`));

test('the tag list follows revisions and stays on the page returned by the engine', () => runSvelteTest(setup + String.raw`
const panel = await mountHeadless(Panel);
const state = () => panel.$capture_state();

await flush();
await complete(0, 0, 201);
state().movePage(1);
await flush();
await complete(1, 100, 201);
state().movePage(1);
await flush();
await complete(2, 200, 201);
assert.equal(state().inventory.offset, 200);

markAnnotationsChanged('case', { previousFlag: '', flag: 'safe', tagsChanged: false });
await flush();
assert.equal(pending.length, 3, 'unrelated edits keep the inventory and page');
await tagsChanged();
assert.equal(pending[3].offset, 200);
assert.equal(state().inventory, null, 'old tag counts and actions retire as soon as the revision changes');
await complete(3, 100, 199);
assert.equal(state().offset, 100, 'Accept the page the engine actually returned.');
assert.equal(state().loading, false, 'The clamped response completes loading.');
assert.equal(pending.length, 4, 'Clamping already delivered the new page.');

await tagsChanged();
assert.equal(pending[4].offset, 100);
await tagsChanged();
assert.equal(pending[5].offset, 100);
await complete(4, 0, 0);
assert.equal(state().offset, 100, 'An older revision cannot move the current page.');
assert.equal(state().inventory, null, 'an older response cannot revive the tag list');
assert.equal(state().loading, true);
await complete(5, 100, 201);

state().movePage(1);
await flush();
await complete(6, 200, 201);
await tagsChanged();
await complete(7, 0, 0);
assert.equal(state().offset, 0);
await tagsChanged();
assert.equal(pending[8].offset, 0);
pending[8].resolve({ offset: 0, total: 1, pageSize: 100, tags: [{ tag: 'new', count: 2 }], annotation_snapshot: { revision: 6 } });
await flush();
assert.equal(state().inventory.offset, 0);
assert.equal(state().inventory.tags[0].tag, 'new');
assert.equal(workspace.annotationSnapshot().revision, 6);
assert.equal(pending.length, 9, 'observing the response revision must not trigger another read');
assert.equal(state().loading, false);
panel.$destroy();
workspace.dispose();
`));

test('tag loading errors retain the last page and retry focus belongs to one request', () => runSvelteTest(setup + String.raw`
const panel = await mountHeadless(Panel);
const state = () => panel.$capture_state();
await flush();
await complete(0, 0, 201);
assert.equal(state().inventory.offset, 0);
state().movePage(1);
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
await complete(2, 100, 201);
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
await complete(4, 0, 3);
assert.equal(freshState().inventory.tags.length, 3);
assert.equal(focused, 'panel', 'Retry returns to the panel if no page controls are shown');
focused = '';
await tagsChanged();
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
await complete(7, 0, 201);
assert.equal(focused, 'pager', 'Retry finds newly available page controls');
focused = '';
await tagsChanged();
await complete(8, 0, 4);
assert.equal(freshState().inventory.tags.length, 4);
assert.equal(focused, '', 'A background refresh cannot inherit focus from a retry');
fresh.$destroy();
workspace.dispose();
`));
