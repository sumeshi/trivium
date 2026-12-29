import { tick } from 'svelte';
import { get, writable } from 'svelte/store';
import type { WorkspaceController } from '../workspace/controller';
import type { WorkspaceViewport } from '../workspace/session';
import { unmodifiedKey } from '../utils/keyboard.ts';
import {
  logicalOffsetAt, maxScrollTop, MAX_PHYSICAL_HEIGHT, ROW_HEIGHT, rowForKey, scrollTopForLogicalOffset, scrollTopForRow,
} from './virtualScroll.ts';
import type { FrozenViewport } from '../columns/frozenColumns';

type HorizontalWorkspace = Pick<WorkspaceController, 'bodyScrollEl' | 'headerScrollEl' | 'scrollLeft'>;

// A rounded DOM pixel may span several rows. Keep its exact position until the user moves the scrollbar.
const roundedTops = new WeakMap<HTMLElement, { pixel: number; top: number }>();

export function readScrollTop(body: HTMLElement, pixel = body.scrollTop) {
  const saved = roundedTops.get(body);
  if (saved && saved.pixel === pixel) return saved.top;
  if (saved) roundedTops.delete(body);
  return pixel;
}

export function writeScrollTop(body: HTMLElement, top: number) {
  const previous = body.scrollTop;
  const from = readScrollTop(body, previous);
  if (from === top) return top;
  body.scrollTop = top;
  const pixel = body.scrollTop;
  const rounded = pixel !== top && Math.abs(pixel - top) < 1;
  if (rounded) roundedTops.set(body, { pixel, top });
  else roundedTops.delete(body);
  const current = rounded ? top : pixel;
  // Anchored menus also need the scroll event when the browser stays on the same pixel.
  if (pixel === previous && current !== from) body.dispatchEvent(new Event('scroll'));
  return current;
}

function mirror(element: HTMLDivElement | null, left: number) {
  if (element && element.scrollLeft !== left) element.scrollLeft = left;
}

export function setHorizontalPosition(workspace: HorizontalWorkspace, left: number) {
  const body = get(workspace.bodyScrollEl);
  if (body) {
    body.scrollLeft = left;
    left = body.scrollLeft;
  }
  mirror(get(workspace.headerScrollEl), left);
  workspace.scrollLeft.set(left);
  return left;
}

export function restoreViewportPosition(
  workspace: WorkspaceController, body: HTMLDivElement, previous: WorkspaceViewport,
) {
  const { top, height, rowHeight, totalRows } = previous;
  const nextHeight = body.clientHeight, nextRowHeight = get(workspace.rowHeight);
  workspace.viewportHeight.set(nextHeight);
  const next = height === nextHeight && rowHeight === nextRowHeight ? top
    : scrollTopForLogicalOffset(logicalOffsetAt(top, totalRows, height, rowHeight) / rowHeight * nextRowHeight,
      totalRows, nextHeight, nextRowHeight);
  workspace.scrollTop.set(writeScrollTop(body, next));
}

export function createTableViewport(workspace: WorkspaceController) {
  const {
    bodyScrollEl, headerScrollEl, scrollTop, scrollLeft, viewportHeight, tableWidth,
    rowHeight, totalFilteredRows, appliedResultStatus, appliedFilters, viewGeneration, sortKey, sortDirection,
  } = workspace;
  const resizingRows = writable(false);
  let previousRowHeight = get(rowHeight);
  let resizeRevision = 0;
  let body: HTMLDivElement | null = null;
  let footer: HTMLDivElement | null = null;
  let scrollFrame: number | null = null;

  function roundingOffset(top: number) {
    const saved = body && roundedTops.get(body);
    return saved?.top === top ? saved.pixel - top : 0;
  }

  function syncFooter(element: HTMLDivElement | null, left: number) {
    footer = element;
    // Until the next frame, the store can lag behind the user's scroll gesture.
    if (scrollFrame === null) mirror(footer, left);
  }

  function syncHorizontal(left: number) {
    mirror(footer, setHorizontalPosition(workspace, left));
  }

  function mirrorBody(target: HTMLDivElement) {
    const left = target.scrollLeft;
    mirror(get(headerScrollEl), left);
    mirror(footer, left);
    return left;
  }

  function cancelScroll() {
    if (scrollFrame !== null) cancelAnimationFrame(scrollFrame);
    scrollFrame = null;
  }

  function flushScroll() {
    scrollFrame = null;
    if (!body?.isConnected) return;
    scrollLeft.set(mirrorBody(body));
    if (!get(resizingRows)) scrollTop.set(readScrollTop(body));
  }

  function queueScroll(target: HTMLDivElement) {
    if (target !== body || !target.isConnected) return;
    const left = mirrorBody(target);
    if (scrollFrame === null) scrollFrame = requestAnimationFrame(flushScroll);
    return left;
  }

  function handleScroll(event: Event) {
    const target = event.currentTarget as HTMLDivElement;
    const left = queueScroll(target);
    if (left === undefined || get(resizingRows)) return;
    const previous = get(scrollTop), top = readScrollTop(target);
    if (previous === top) return;
    if (get(workspace.pendingJump) && get(appliedResultStatus) === 'ready'
      && Math.abs(previous - top) > 1) workspace.interruptJump();
    // A diagonal scroll needs the new column projection before requesting rows.
    scrollLeft.set(left);
    scrollTop.set(top);
  }

  function handleHorizontalScroll(event: Event) {
    if (!body || !footer?.isConnected || event.currentTarget !== footer) return;
    body.scrollLeft = footer.scrollLeft;
    queueScroll(body);
  }

  function compressedRows() {
    const count = get(totalFilteredRows), size = get(rowHeight);
    if (count * size <= MAX_PHYSICAL_HEIGHT || !body || get(resizingRows) || get(appliedResultStatus) !== 'ready') return;
    const height = body.clientHeight;
    if (height) return { count, size, height };
  }

  function handleVerticalKey(event: KeyboardEvent) {
    if (!body) return;
    const space = event.target === body && event.key === ' ';
    const key = unmodifiedKey(event, space);
    if (!key) return;
    const grid = compressedRows();
    if (!grid) return;
    const { count, size, height } = grid;
    const first = Math.round(logicalOffsetAt(readScrollTop(body), count, height, size) / size);
    const action = space ? (event.shiftKey ? 'PageUp' : 'PageDown') : key;
    const target = rowForKey(action, first, count, height - size, size);
    if (target === null) return;
    event.preventDefault();
    workspace.interruptJump();
    scrollTop.set(writeScrollTop(body, scrollTopForRow(target, count, height, size)));
  }

  function handleHorizontalKey(event: KeyboardEvent, maximum: number, frozen: FrozenViewport) {
    const key = unmodifiedKey(event);
    if (!body || !key) return;
    const previous = body.scrollLeft;
    const width = body.clientWidth;
    function page(step: number) {
      // An oversized frozen prefix scrolls first, then only the area beyond its edge moves.
      const atBoundary = Math.abs(previous - frozen.maxPan) < 1;
      const prefix = atBoundary ? step < 0 : previous < frozen.maxPan;
      const available = width - (prefix ? frozen.pinnedWidth : frozen.edge);
      const next = previous + step * Math.max(1, Math.floor(available));
      return prefix ? Math.min(frozen.maxPan, next) : Math.max(frozen.maxPan, next);
    }
    const next = key === 'ArrowLeft' ? previous - ROW_HEIGHT
      : key === 'ArrowRight' ? previous + ROW_HEIGHT
      : key === 'PageUp' ? page(-1)
      : key === 'PageDown' ? page(1)
      : key === 'Home' ? 0 : key === 'End' ? maximum : null;
    if (next === null) return;
    event.preventDefault();
    syncHorizontal(next);
  }

  function forwardWheel(event: WheelEvent) {
    if (!body || event.ctrlKey || event.defaultPrevented) return;
    const deltaX = event.deltaX || (event.shiftKey ? event.deltaY : 0);
    const deltaY = event.shiftKey && !event.deltaX ? 0 : event.deltaY;
    if (deltaY) workspace.interruptJump();
    const grid = deltaY && compressedRows();
    if (event.currentTarget === body && !deltaX && !grid) return;
    const top = readScrollTop(body), left = body.scrollLeft;
    if (deltaX) body.scrollLeft += deltaX;
    if (grid) {
      const { count, size, height } = grid;
      const unit = event.deltaMode === 1 ? size : event.deltaMode === 2 ? height : 1;
      const offset = logicalOffsetAt(top, count, height, size) + deltaY * unit;
      writeScrollTop(body, scrollTopForLogicalOffset(offset, count, height, size));
    } else if (deltaY) body.scrollTop += deltaY;
    if (readScrollTop(body) !== top || body.scrollLeft !== left) {
      event.preventDefault();
      queueScroll(body);
    }
  }

  function applyTop(target: HTMLDivElement | null, top: number, maximum?: number) {
    if (!target?.isConnected || readScrollTop(target) === top || get(resizingRows)) return;
    if (top <= (maximum ?? maxScrollTop(get(totalFilteredRows), get(viewportHeight), get(rowHeight)))) {
      writeScrollTop(target, top);
    }
  }

  function reconcile(target: HTMLDivElement | null, top: number, maximum: number, settled: boolean) {
    // Loading briefly has no rows. Clamp only once the new result has settled.
    if (settled && top > maximum) {
      if (target && target.clientHeight !== get(viewportHeight)) return;
      scrollTop.set(maximum);
      if (target && readScrollTop(target) !== maximum) writeScrollTop(target, maximum);
    } else if (scrollFrame === null) applyTop(target, top, maximum);
  }

  // Both the viewport and text size change the mapping of a compressed scroll range.
  function captureResize(target: HTMLDivElement | null, fromRowHeight: number) {
    const totalRows = get(totalFilteredRows), height = get(viewportHeight);
    if (!target?.isConnected || !height || !totalRows || get(appliedResultStatus) !== 'ready') return;
    const previous = { top: readScrollTop(target), height, rowHeight: fromRowHeight, totalRows };
    const top = get(scrollTop), filters = get(appliedFilters), generation = get(viewGeneration);
    const key = get(sortKey), direction = get(sortDirection), nextRowHeight = get(rowHeight);
    return () => {
      if (target !== body || !target.isConnected || !target.clientHeight || height !== get(viewportHeight)
        || totalRows !== get(totalFilteredRows) || get(appliedResultStatus) !== 'ready'
        || filters !== get(appliedFilters) || generation !== get(viewGeneration)
        || key !== get(sortKey) || direction !== get(sortDirection) || top !== get(scrollTop)
        || nextRowHeight !== get(rowHeight)) return false;
      // Growing the viewport can clamp the browser to its new bottom before observation.
      if (fromRowHeight === nextRowHeight && (readScrollTop(target) !== previous.top
        || target.scrollTop >= maxScrollTop(totalRows, target.clientHeight, nextRowHeight) - 1)) return false;
      restoreViewportPosition(workspace, target, previous);
      return true;
    };
  }

  async function resizeRows(height: number) {
    if (height === previousRowHeight) return;
    const restore = captureResize(body, previousRowHeight);
    previousRowHeight = height;
    const ticket = ++resizeRevision;
    if (!body || !restore) {
      resizingRows.set(false);
      return;
    }
    scrollLeft.set(mirrorBody(body));
    cancelScroll();
    resizingRows.set(true);
    try {
      // Commit the new spacer height before restoring the anchored row.
      await tick();
      if (ticket === resizeRevision) restore();
    } finally {
      if (ticket === resizeRevision) resizingRows.set(false);
    }
  }

  function measure(target: HTMLDivElement, restore?: () => boolean) {
    const height = target.clientHeight;
    if (!height) return;
    tableWidth.set(target.clientWidth);
    if (height !== get(viewportHeight) && !restore?.()) viewportHeight.set(height);
  }

  function mount() {
    let resizeFrame: number | null = null;
    const observer = new ResizeObserver(() => {
      if (resizeFrame !== null) return;
      const restore = scrollFrame === null && !get(resizingRows) ? captureResize(body, get(rowHeight)) : undefined;
      resizeFrame = requestAnimationFrame(() => {
        resizeFrame = null;
        if (body?.isConnected) measure(body, restore);
      });
    });
    const unsubscribeBody = bodyScrollEl.subscribe(target => {
      if (target === body) return;
      if (body) observer.unobserve(body);
      cancelScroll();
      body = target;
      if (!target) return;
      measure(target);
      observer.observe(target);
      const left = get(scrollLeft), initial = target.scrollLeft, generation = get(viewGeneration);
      // Wait for the replacement grid so the browser can clamp the saved offset.
      void tick().then(() => {
        if (target === body && target.isConnected && generation === get(viewGeneration)
          && scrollFrame === null && get(scrollLeft) === left && target.scrollLeft === initial) syncHorizontal(left);
      });
    });
    // Go/history must update the live body before any queued scroll frame reads it.
    const unsubscribeTop = scrollTop.subscribe(top => applyTop(body, top));
    return () => {
      resizeRevision++;
      unsubscribeTop();
      unsubscribeBody();
      observer.disconnect();
      body = null;
      cancelScroll();
      if (resizeFrame !== null) cancelAnimationFrame(resizeFrame);
    };
  }

  return {
    mount, reconcile, roundingOffset, resizeRows, resizingRows, syncFooter, syncHorizontal, queueScroll,
    handleScroll, handleHorizontalScroll, handleVerticalKey, handleHorizontalKey, forwardWheel,
  };
}
