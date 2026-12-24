import assert from 'node:assert/strict';
import { test } from 'node:test';
import { runSvelteTest } from '../../tests/ui/headlessSvelte.ts';

test('headless state injection rejects unknown and immutable fields by name', () => runSvelteTest(String.raw`
const Icon = await compileHeadless('Icon');
const icon = await mountHeadless(Icon, { name: 'close' });
assert.throws(() => icon.$inject_state({ missing: 1 }), /Cannot inject unknown state field "missing" into Icon\./);
assert.throws(() => icon.$inject_state({ widths: {} }), /Cannot inject immutable state field "widths" into Icon\./);
assert.throws(() => icon.$set({ missing: 1 }), /Cannot inject unknown state field "missing" into Icon\./);
assert.equal(icon.$capture_state().size, 15, 'a rejected injection must not partially apply');
icon.$inject_state({ size: 20 });
icon.$set({ name: 'edit' });
assert.equal(icon.$capture_state().size, 20);
assert.equal(icon.$capture_state().name, 'edit');
icon.$destroy();
`));

test('mounted menus stay inside the viewport and focus their first item', () => runSvelteTest(String.raw`
window.innerWidth = 300;
window.innerHeight = 200;
const first = { focus() { document.activeElement = first; } };
const menu = {
  isConnected: true,
  getBoundingClientRect: () => ({ width: 180, height: 100 }),
  querySelector: selector => ['button:not(:disabled)', '[role="menuitem"]'].includes(selector) ? first : null,
};
const ContextMenu = await compileHeadless('app/ProjectTabContextMenu');
const context = await mountHeadless(ContextMenu, { label: 'case.csv', x: 295, y: 195 }, { inject: { menu } });
await tick();
assert.deepEqual(
  { left: context.$capture_state().left, top: context.$capture_state().top },
  { left: 112, top: 92 },
);
assert.equal(document.activeElement, first);
context.$destroy();

const trigger = {
  isConnected: true,
  getBoundingClientRect: () => ({ left: 270, right: 290, top: 70, bottom: 106 }),
};
document.activeElement = trigger;
const Tags = await compileHeadless('annotations/RowTagsMenu');
const tags = await mountHeadless(Tags, {
  projectId: 'case', rowIndex: 0, tags: ['tag'], trigger, menuId: 'tag-menu',
}, { inject: { menu } });
await tick();
assert.deepEqual(
  { left: tags.$capture_state().left, top: tags.$capture_state().top },
  { left: 110, top: 8 },
);
assert.equal(document.activeElement, first, 'the injected menu owns focus after placement');
tags.$destroy();
`));

test('async onMount failures surface from the headless test worker', async () => {
  await assert.rejects(runSvelteTest(String.raw`
    const Menu = await compileHeadless('table/ColumnContextMenu');
    const menu = {
      isConnected: true,
      getBoundingClientRect() { throw new Error('mount placement failed'); },
    };
    await mountHeadless(Menu, { columnId: 'c1', label: 'Evidence', x: 0, y: 0 }, { inject: { menu } });
    await tick();
  `), /mount placement failed/);
});
