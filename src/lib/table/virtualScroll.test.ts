import assert from "node:assert/strict";
import { test } from "node:test";
import {
  MAX_PHYSICAL_HEIGHT, ROW_HEIGHT, clampRow, logicalOffsetAt, logicalRowAt,
  maxScrollTop, physicalHeight, scrollTopForLogicalOffset, scrollTopForRow, scrollTopToRevealRow, virtualWindow,
} from "./virtualScroll.ts";

const BUFFER = 8;
const close = (actual: number, expected: number) =>
  assert.ok(Math.abs(actual - expected) < 0.00001, `${actual} != ${expected}`);

function assertCoverage(top: number, total: number, viewport: number, rowHeight = ROW_HEIGHT) {
  const window = virtualWindow(top, total, viewport, BUFFER, rowHeight);
  const physicalTop = Math.max(0, Math.min(top, maxScrollTop(total, viewport, rowHeight)));
  const positions: number[] = [];
  const bounds: Array<{ top: number; bottom: number }> = [];
  for (let row = window.start; row < window.end; row += 1) {
    const y = window.innerTop + (row - window.start) * rowHeight - physicalTop;
    if (y < viewport && y + rowHeight > 0) {
      positions.push(row);
      bounds.push({ top: y, bottom: y + rowHeight });
    }
  }
  assert.ok(bounds.length > 0, `empty viewport: ${JSON.stringify(window)}`);
  assert.ok(bounds[0].top <= 0.00001, "blank area above the first visible row");
  assert.ok(bounds.at(-1)!.bottom >= viewport - 0.00001, "blank area below the last visible row");
  const full = positions.filter((_, i) => bounds[i].top >= -0.00001 && bounds[i].bottom <= viewport + 0.00001);
  const stops = full.length ? full : positions;
  assert.equal(window.focusStart, stops[0]);
  assert.equal(window.focusEnd, stops.at(-1)! + 1);
  assert.equal(new Set(positions).size, positions.length);
  for (let index = 1; index < positions.length; index += 1) {
    assert.equal(positions[index], positions[index - 1] + 1);
    close(bounds[index].top, bounds[index - 1].bottom);
  }
  assert.ok(window.end - window.start <= Math.ceil(viewport / rowHeight) + BUFFER * 2 + 1);
  assert.ok(window.height <= MAX_PHYSICAL_HEIGHT);
  return window;
}

test("table density keeps endpoint and middle rows visible with one shared geometry", () => {
  const viewport = 517;
  for (const total of [5_199, 2_000_000]) {
    for (const height of [18, 22, 27, 32, 46]) {
      const first = assertCoverage(0, total, viewport, height);
      assert.equal(first.end, Math.ceil(viewport / height) + BUFFER);
      for (const target of [Math.floor(total / 2), total - 1]) {
        const top = scrollTopForRow(target, total, viewport, height);
        const window = assertCoverage(top, total, viewport, height);
        const y = window.innerTop + (target - window.start) * height - top;
        assert.ok(y >= -0.00001 && y + height <= viewport + 0.00001);
      }
    }
  }
});

test("overscan batches DOM changes while visible rows track each scroll", () => {
  const viewport = 517;
  const initial = virtualWindow(32 * ROW_HEIGHT, 1000, viewport, BUFFER);
  for (let offset = 0; offset < 4 * ROW_HEIGHT; offset++) {
    const top = 32 * ROW_HEIGHT + offset;
    const window = assertCoverage(top, 1000, viewport);
    const exact = virtualWindow(top, 1000, viewport);
    assert.equal(window.start, initial.start);
    assert.equal(window.end, initial.end);
    assert.equal(window.innerTop, initial.innerTop);
    assert.equal(window.visibleStart, exact.start);
    assert.equal(window.visibleEnd, exact.end);
    assert.ok(window.end - window.visibleEnd >= BUFFER / 2);
  }
});

test("compressed viewports include only intersecting rows at exact pixel boundaries", () => {
  for (const [total, height, top, first] of [
    [499_980, 640, 16, 1],
    [1_000_000, 512, 4_166_400, 520_825],
  ]) {
    const window = virtualWindow(top, total, height, BUFFER);
    assert.equal(logicalRowAt(top, total, height), first);
    assert.equal(window.visibleStart, first);
    assert.equal(window.visibleEnd, first + height / ROW_HEIGHT);
    assert.equal(scrollTopForRow(first, total, height), top);
    assert.equal(virtualWindow(top - 0.125, total, height).visibleStart, first - 1);
    assert.equal(virtualWindow(top + 0.125, total, height).visibleEnd, window.visibleEnd + 1);
  }
});

test("compressed rows use the same rendered bounds for focus, selection and page loading", () => {
  const total = 500_000, viewport = 640;
  for (const top of [174_936.5, 174_937, 174_937.5]) {
    const window = assertCoverage(top, total, viewport);
    assert.equal(logicalRowAt(top, total, viewport), window.visibleStart);
    assert.equal(window.visibleStart, top < 174_937 ? 10_933 : 10_934);
    assert.equal(window.visibleEnd, top > 174_937 ? 10_955 : 10_954);
  }
  assert.equal(scrollTopToRevealRow(10_953, 174_937, total, viewport), 174_937);
});

test("uncompressed offsets remain exact pixel identities", () => {
  for (const total of [1_000, 5_199]) {
    assert.equal(physicalHeight(total), total * ROW_HEIGHT);
    for (const row of [0, 1, 499, 500, 900]) {
      const top = scrollTopForRow(row, total, 517);
      assert.equal(top, row * ROW_HEIGHT);
      assert.equal(logicalOffsetAt(top, total, 517), top);
      assert.equal(logicalRowAt(top, total, 517), row);
    }
  }
});

test("viewport resizing preserves partial rows and clamps at the new bottom", () => {
  for (const total of [5_199, 2_000_000]) {
    const logicalTop = 4_999 * ROW_HEIGHT + 11.5;
    const physicalTop = scrollTopForLogicalOffset(logicalTop, total, 517);
    close(logicalOffsetAt(physicalTop, total, 517), logicalTop);
    const newHeight = 623;
    const resizedTop = scrollTopForLogicalOffset(logicalOffsetAt(physicalTop, total, 517), total, newHeight);
    close(logicalOffsetAt(resizedTop, total, newHeight), logicalTop);
    const oldBottom = total * ROW_HEIGHT - 517;
    assert.equal(scrollTopForLogicalOffset(oldBottom, total, newHeight), maxScrollTop(total, newHeight));
  }
});

test("keyboard focus reveals neighboring rows at both viewport edges", () => {
  const viewport = 517;
  for (const total of [5_199, 2_000_000]) {
    const top = Math.round(scrollTopForRow(2_000, total, viewport));
    const window = virtualWindow(top, total, viewport, BUFFER);
    assert.equal(scrollTopToRevealRow(window.visibleStart + 1, top, total, viewport), top);
    for (const [row, movesUp] of [[window.visibleStart - 1, true], [window.visibleEnd, false]] as const) {
      const revealedTop = scrollTopToRevealRow(row, top, total, viewport);
      const logicalTop = logicalOffsetAt(revealedTop, total, viewport);
      assert.ok(movesUp ? revealedTop < top : revealedTop > top);
      assert.ok(logicalTop <= row * ROW_HEIGHT + 0.00001);
      assert.ok(logicalTop + viewport >= (row + 1) * ROW_HEIGHT - 0.00001);
    }
  }
});

test("5,199 and 2M rows cover arbitrary viewports without gaps or duplicate rows", () => {
  for (const total of [5_199, 2_000_000]) {
    for (const viewport of [512, 517, 517.25, 803]) {
      const maximum = maxScrollTop(total, viewport);
      for (const top of [0, 0.5, 1, 31, 32, maximum * 0.1, maximum / 2,
        maximum * 0.9, maximum - 1, maximum - 0.5, maximum]) {
        assertCoverage(top, total, viewport);
      }
    }
  }
});

test("First and Last expose full endpoint rows at non-row-aligned viewport heights", () => {
  for (const total of [5_199, 2_000_000]) {
    for (const viewport of [512, 517, 517.25]) {
      const firstTop = scrollTopForRow(0, total, viewport);
      const first = assertCoverage(firstTop, total, viewport);
      assert.equal(first.start, 0);
      close(first.innerTop - firstTop, 0);
      const lastTop = scrollTopForRow(total - 1, total, viewport);
      const last = assertCoverage(lastTop, total, viewport);
      assert.equal(last.end, total);
      close(last.innerTop + (total - last.start) * ROW_HEIGHT - lastTop, viewport);
      assert.equal(Math.floor((last.end - 1) / 250), Math.floor((total - 1) / 250));
      // At the bottom, the anchor is the first visible row, not the last row.
      assert.equal(logicalRowAt(lastTop, total, viewport), Math.floor((total * ROW_HEIGHT - viewport) / ROW_HEIGHT));
    }
  }
});

test("centered Go targets stay fully visible after physical pixel rounding", () => {
  for (const total of [5_199, 2_000_000]) {
    for (const viewport of [517, 803]) {
      for (const target of [0, 1, 249, 250, Math.floor(total / 2), total - 2, total - 1]) {
        const topRow = Math.max(0, target - Math.floor(viewport / ROW_HEIGHT / 2));
        const top = Math.min(maxScrollTop(total, viewport), Math.round(scrollTopForRow(topRow, total, viewport)));
        const window = assertCoverage(top, total, viewport);
        const y = window.innerTop + (target - window.start) * ROW_HEIGHT - top;
        assert.ok(target >= window.start && target < window.end);
        assert.ok(y >= -0.00001, `target ${target} clipped above: ${y}`);
        assert.ok(y + ROW_HEIGHT <= viewport + 0.00001, `target ${target} clipped below: ${y}`);
      }
    }
  }
});

test("a filter shrink clamps an old scroll position to the new final viewport", () => {
  const window = assertCoverage(7_999_000, 1_000, 517);
  assert.equal(window.end, 1_000);
  assert.equal(clampRow(1_500_000, 1_000), 999);
  assert.equal(clampRow(-1, 1_000), 0);
  assert.equal(clampRow(5, 0), 0);
});

test("empty and short results do not invent a scroll range", () => {
  for (const total of [0, 1, 3]) {
    assert.equal(maxScrollTop(total, 800), 0);
    assert.equal(scrollTopForRow(5, total, 800), 0);
    assert.equal(logicalRowAt(5, total, 800), 0);
    assert.deepEqual(virtualWindow(5, total, 800, BUFFER), {
      start: 0, end: total, visibleStart: 0, visibleEnd: total,
      focusStart: 0, focusEnd: total, innerTop: 0, height: total * ROW_HEIGHT,
    });
  }
  assert.equal(physicalHeight(2_000_000), MAX_PHYSICAL_HEIGHT);
  assert.equal(physicalHeight(Number.NaN), 0);
  assert.equal(logicalRowAt(Number.NaN, 2_000_000, 800), 0);
});
