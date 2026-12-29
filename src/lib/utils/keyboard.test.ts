import assert from "node:assert/strict";
import { test } from "node:test";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { createCompositionGuard, isTabKey, releaseOffscreenFocus } from "./keyboard.ts";

test("logical Tab navigation handles WebKit Shift+Tab without changing other keys", () => {
  assert.equal(isTabKey({ key: "Tab", code: "Tab" }), true);
  assert.equal(isTabKey({ key: "Unidentified", code: "Tab" }), true);
  assert.equal(isTabKey({ key: "Unidentified", code: "KeyA" }), false);
  assert.equal(isTabKey({ key: "Escape", code: "Escape" }), false);
  assert.equal(isTabKey({ key: "Escape", code: "Tab" }), false);
});

test("scrolling releases only fully hidden controls inside the viewport", () => {
  let left = 99, top = 99, released = 0;
  const control = { getBoundingClientRect: () => ({ left, top, right: left + 10, bottom: top + 10 }) };
  const viewport = Object.assign(new EventTarget(), {
    ownerDocument: { activeElement: control },
    contains: (node: unknown) => node === control,
    getBoundingClientRect: () => ({ left: 0, top: 0, right: 100, bottom: 100 }),
    focus: ({ preventScroll }: FocusOptions) => { if (preventScroll) released++; },
  });
  viewport.addEventListener("scroll", releaseOffscreenFocus);
  for (const [x, y, expected] of [[99, 99, 0], [100, 0, 1], [0, -10, 2]]) {
    left = x;
    top = y;
    viewport.dispatchEvent(new Event("scroll"));
    assert.equal(released, expected);
  }
  viewport.ownerDocument.activeElement = { ...control };
  viewport.dispatchEvent(new Event("scroll"));
  assert.equal(released, 2);
});

test("native dialogs restore focus after Keep open", () => runSvelteTest(String.raw`
import { modal } from './src/lib/utils/dialogBackdrop.ts';
const first = {focus(){document.activeElement = this;}};
const dialog = Object.assign(new EventTarget(), {
  open: false,
  showModal(){this.open = true;}, close(){this.open = false; document.activeElement = null;},
});
const options = {closing: false, initialFocus: first, dismiss(){}};
const action = modal(dialog, options);
assert.equal(dialog.open, true);
assert.equal(document.activeElement, first);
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
