import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('close dialog keeps focus trapped, follows phase buttons and restores the previous control', () => runSvelteTest(String.raw`
const makeButton = name => ({
  name,
  focus() { document.activeElement = this; },
});
const previous = makeButton('previous');
previous.isConnected = true;
const dialog = {
  focus() { document.activeElement = this; },
  buttons: [],
  contains(node) { return node === this || this.buttons.includes(node); },
  querySelectorAll(selector) {
    assert.equal(selector, 'button:not(:disabled)');
    return this.buttons;
  },
};
const body = {};
globalThis.document = { activeElement: previous, body };
const Dialog = await compileHeadless('app/CloseDialog');
const dialogComponent = await mountHeadless(Dialog, { phase: 'waiting', message: 'Saving changes before closing…' });
const details = { ...makeButton('message'), scrollHeight: 72, clientHeight: 72 };
dialogComponent.$inject_state({ dialog, details });
await tick(); await tick();
assert.equal(document.activeElement, dialog, 'waiting dialog focuses its container when no buttons exist');
const press = (key, { code = key, shiftKey = false } = {}) => {
  let prevented = false;
  dialogComponent.$capture_state().keyboard({
    key, code, shiftKey, altKey: false, ctrlKey: false, metaKey: false,
    preventDefault() { prevented = true; },
    stopPropagation() {},
  });
  return prevented;
};
assert.equal(press('Tab'), true);
assert.equal(document.activeElement, dialog);
assert.equal(press('Unidentified', { code: 'Tab', shiftKey: true }), true);
assert.equal(document.activeElement, dialog, 'WebKitGTK Shift+Tab on the container stays trapped');

const keepOpen = makeButton('Keep open'), retry = makeButton('Try closing again');
dialog.buttons = [keepOpen, retry];
dialogComponent.$set({ phase: 'failed' });
for (let step = 0; step < 3; step++) { await tick(); await Promise.resolve(); }
assert.equal(document.activeElement, keepOpen, 'newly rendered failure buttons receive focus');

assert.equal(press('Unidentified', { code: 'Tab', shiftKey: true }), true);
assert.equal(document.activeElement, retry, 'WebKitGTK Shift+Tab wraps to the last button');
assert.equal(press('Tab'), true);
assert.equal(document.activeElement, keepOpen, 'Tab wraps from the last button to the first');
document.activeElement = dialog;
assert.equal(press('Unidentified', { code: 'Tab', shiftKey: true }), true);
assert.equal(document.activeElement, retry, 'Shift+Tab from the dialog container enters the last button');
assert.equal(press('Tab'), true);
assert.equal(document.activeElement, keepOpen, 'Tab from the dialog container enters the first button');

details.scrollHeight = 136;
press('Tab', { shiftKey: true });
assert.equal(document.activeElement, details, 'overflowing messages join the focus loop');
press('Tab');
assert.equal(document.activeElement, keepOpen);
dialog.buttons = [];
dialogComponent.$set({ phase: 'recovering' });
for (let step = 0; step < 3; step++) { await tick(); await Promise.resolve(); }
assert.equal(document.activeElement, dialog, 'a phase without buttons returns focus to the dialog container');

dialogComponent.$destroy();
await tick();
assert.equal(document.activeElement, previous, 'closing restores the previously focused control');
`));
