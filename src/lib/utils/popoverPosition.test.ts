import assert from 'node:assert/strict';
import { test } from 'node:test';
import { placePopover } from './popoverPosition.ts';

const anchor = (left: number, top: number, width: number, height: number) => ({
  left, top, right: left + width, bottom: top + height, width, height,
});

test('popover placement prefers below the anchor with the preferred gap', () => {
  assert.deepEqual(placePopover(anchor(100, 100, 100, 30), { width: 100, height: 150 }, { width: 800, height: 600 }),
    { top: 136, left: 100, width: 100, maxHeight: 584, placement: 'bottom' });
});

test('popover placement flips above when the bottom edge would clip', () => {
  assert.deepEqual(placePopover(anchor(100, 400, 80, 30), { width: 80, height: 150 }, { width: 640, height: 480 }),
    { top: 244, left: 100, width: 80, maxHeight: 464, placement: 'top' });
  assert.deepEqual(placePopover(anchor(100, 500, 100, 30), { width: 100, height: 150 }, { width: 800, height: 600 }),
    { top: 344, left: 100, width: 100, maxHeight: 584, placement: 'top' });
});

test('popover placement clamps the right edge and caps menu width to the viewport', () => {
  assert.deepEqual(placePopover(anchor(260, 100, 40, 30), { width: 180, height: 150 }, { width: 300, height: 600 }),
    { top: 136, left: 112, width: 180, maxHeight: 584, placement: 'bottom' });
  assert.deepEqual(placePopover(anchor(10, 10, 20, 20), { width: 150, height: 60 }, { width: 100, height: 200 }),
    { top: 36, left: 8, width: 84, maxHeight: 184, placement: 'bottom' });
});

test('popover placement clamps both edges when the menu is taller than the viewport', () => {
  assert.deepEqual(placePopover(anchor(100, 50, 100, 20), { width: 100, height: 160 }, { width: 800, height: 100 }),
    { top: 8, left: 100, width: 100, maxHeight: 84, placement: 'top' });
  assert.deepEqual(placePopover(anchor(100, 40, 100, 30), { width: 100, height: 200 }, { width: 320, height: 120 }),
    { top: 8, left: 100, width: 100, maxHeight: 104, placement: 'bottom' });
});
