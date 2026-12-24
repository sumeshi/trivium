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

test('headless DOM aliases and minimal elements support mounted popover placement', () => runSvelteTest(String.raw`
assert.equal(window.document, document);
window.innerWidth = 300;
window.innerHeight = 200;
assert.equal(innerWidth, 300);
assert.equal(innerHeight, 200);
const parent = document.createElement('div');
const child = document.createElement('button');
child.setAttribute('role', 'menuitem');
child.dataset.column = 'value';
child.classList.add('action');
parent.appendChild(child);
document.body.appendChild(parent);
assert.equal(parent.isConnected, true);
assert.equal(child.isConnected, true);
assert.equal(parent.contains(child), true);
assert.equal(parent.querySelector('button:not(:disabled)'), child);
assert.equal(parent.querySelector('[data-column="value"]'), child);
assert.equal(parent.querySelector('.action'), child);
assert.equal(child.getAttribute('data-column'), 'value');
child.focus();
assert.equal(document.activeElement, child);
parent.remove();
assert.equal(parent.isConnected, false);
assert.equal(child.isConnected, false);

const menu = document.createElement('div');
const first = document.createElement('button');
first.setAttribute('role', 'menuitem');
menu.appendChild(first);
document.body.appendChild(menu);
menu.getBoundingClientRect = () => ({ width: 180, height: 100 });

const ContextMenu = await compileHeadless('app/ProjectTabContextMenu');
const context = await mountHeadless(ContextMenu, { label: 'case.csv', x: 295, y: 195 });
context.$inject_state({ menu });
await tick();
assert.deepEqual(
  { left: context.$capture_state().left, top: context.$capture_state().top },
  { left: 112, top: 92 },
);
assert.equal(document.activeElement, first);
context.$destroy();

const trigger = document.createElement('button');
document.body.appendChild(trigger);
trigger.getBoundingClientRect = () => ({ left: 270, right: 290, top: 70, bottom: 106 });
first.focus();
const Tags = await compileHeadless('annotations/RowTagsMenu');
const tags = await mountHeadless(Tags, {
  projectId: 'case', rowIndex: 0, tags: ['tag'], trigger, menuId: 'tag-menu',
});
tags.$inject_state({ menu });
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
  `), /onMount\(table\/ColumnContextMenu\) failed: mount placement failed/);
});
