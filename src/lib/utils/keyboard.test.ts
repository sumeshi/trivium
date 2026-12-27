import assert from "node:assert/strict";
import { test } from "node:test";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { createCompositionGuard, isTabKey } from "./keyboard.ts";

test("logical Tab navigation handles WebKit Shift+Tab without changing other keys", () => {
  assert.equal(isTabKey({ key: "Tab", code: "Tab" }), true);
  assert.equal(isTabKey({ key: "Unidentified", code: "Tab" }), true);
  assert.equal(isTabKey({ key: "Unidentified", code: "KeyA" }), false);
  assert.equal(isTabKey({ key: "Escape", code: "Escape" }), false);
  assert.equal(isTabKey({ key: "Escape", code: "Tab" }), false);
});

test("native dialogs wrap Tab in both directions and restore focus after Keep open", () => runSvelteTest(String.raw`
import { modal } from './src/lib/utils/dialogBackdrop.ts';
const control = () => ({tabIndex: 0, matches: () => false, checkVisibility: () => true, focus(){document.activeElement = this;}});
const first = control(), last = control();
const dialog = Object.assign(new EventTarget(), {
  open: false, querySelectorAll: () => [first, last],
  showModal(){this.open = true;}, close(){this.open = false; document.activeElement = null;},
});
const options = {closing: false, initialFocus: first, dismiss(){}};
const action = modal(dialog, options);
assert.equal(dialog.open, true);
assert.equal(document.activeElement, first);
for (const [shiftKey, target] of [[true, last], [false, first]]) {
  const event = Object.assign(new Event('keydown', {cancelable: true}), {key: 'Tab', shiftKey});
  dialog.dispatchEvent(event);
  assert.equal(event.defaultPrevented, true);
  assert.equal(document.activeElement, target);
}
action.update({...options, closing: true});
assert.equal(dialog.open, false);
action.update(options);
assert.equal(dialog.open, true);
assert.equal(document.activeElement, first);
action.destroy();
assert.equal(dialog.open, false);
`));

test("IME confirmation cannot become an editor shortcut on Chromium or WebKit", () => {
  const guard = createCompositionGuard();
  const key = { isComposing: false, keyCode: 13, timeStamp: 100 };
  assert.equal(guard.blocksShortcut(key), false, "ordinary Enter remains available");
  assert.equal(guard.blocksShortcut({ ...key, isComposing: true }), true);
  assert.equal(guard.blocksShortcut({ ...key, keyCode: 229 }), true);
  guard.start();
  assert.equal(guard.blocksShortcut(key), true, "composition session also covers missing browser flags");
  guard.end({ timeStamp: 100 });
  assert.equal(guard.blocksShortcut({ ...key, timeStamp: 101 }), true,
    "WebKit may end composition before it reports the confirmation Enter");
  assert.equal(guard.blocksShortcut({ ...key, timeStamp: 151 }), false,
    "a subsequent intentional shortcut works without an extra Enter");
});

test("memo and tag composition state is independent and resets with the editor", () => {
  const memo = createCompositionGuard(), tags = createCompositionGuard();
  const key = { isComposing: false, keyCode: 13, timeStamp: 100 };
  memo.start();
  assert.equal(memo.blocksShortcut(key), true);
  assert.equal(tags.blocksShortcut(key), false);
  memo.end({ timeStamp: 100 });
  memo.reset();
  assert.equal(memo.blocksShortcut(key), false);
  tags.start();
  tags.reset();
  assert.equal(tags.blocksShortcut(key), false);
});
