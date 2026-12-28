import { tick } from 'svelte';
import { get, writable } from 'svelte/store';
import type { WorkspaceController } from '../workspace/controller';
import type { WorkspaceViewport } from '../workspace/session';
import { isHistoryShortcut } from '../utils/keyboard.ts';
import { logicalOffsetAt, maxScrollTop, ROW_HEIGHT, scrollTopForLogicalOffset } from './virtualScroll.ts';

type HorizontalWorkspace = Pick<WorkspaceController, 'bodyScrollEl' | 'headerScrollEl' | 'scrollLeft'>;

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
  body.scrollTop = height === nextHeight && rowHeight === nextRowHeight ? top
    : scrollTopForLogicalOffset(logicalOffsetAt(top, totalRows, height, rowHeight) / rowHeight * nextRowHeight,
      totalRows, nextHeight, nextRowHeight);
  workspace.scrollTop.set(body.scrollTop);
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
    if (!get(resizingRows)) scrollTop.set(body.scrollTop);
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
    const previous = get(scrollTop), top = target.scrollTop;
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

  function handleHorizontalKey(event: KeyboardEvent, maximum: number) {
    if (!body || isHistoryShortcut(event)) return;
    const previous = body.scrollLeft;
    const next = event.key === 'ArrowLeft' ? previous - ROW_HEIGHT
      : event.key === 'ArrowRight' ? previous + ROW_HEIGHT
      : event.key === 'PageUp' ? previous - body.clientWidth
      : event.key === 'PageDown' ? previous + body.clientWidth
      : event.key === 'Home' ? 0 : event.key === 'End' ? maximum : null;
    if (next === null) return;
    event.preventDefault();
    syncHorizontal(next);
  }

  function forwardWheel(event: WheelEvent) {
    if (!body) return;
    const deltaX = event.deltaX || (event.shiftKey ? event.deltaY : 0);
    const deltaY = event.shiftKey && !event.deltaX ? 0 : event.deltaY;
    if (deltaY) workspace.interruptJump();
    if (event.currentTarget === body && !deltaX) return;
    const top = body.scrollTop, left = body.scrollLeft;
    if (deltaY) body.scrollTop += deltaY;
    if (deltaX) {
      body.scrollLeft += deltaX;
      queueScroll(body);
    }
    if (body.scrollTop !== top || body.scrollLeft !== left) event.preventDefault();
  }

  function applyTop(target: HTMLDivElement | null, top: number, maximum?: number) {
    if (!target?.isConnected || Math.abs(target.scrollTop - top) <= 1 || get(resizingRows)) return;
    if (top <= (maximum ?? maxScrollTop(get(totalFilteredRows), get(viewportHeight), get(rowHeight)))) {
      target.scrollTop = top;
    }
  }

  function reconcile(target: HTMLDivElement | null, top: number, maximum: number, settled: boolean) {
    // Loading briefly has no rows. Clamp only once the new result has settled.
    if (settled && top > maximum) {
      if (target && target.clientHeight !== get(viewportHeight)) return;
      scrollTop.set(maximum);
      if (target && target.scrollTop !== maximum) target.scrollTop = maximum;
    } else if (scrollFrame === null) applyTop(target, top, maximum);
  }

  // Both the viewport and text size change the mapping of a compressed scroll range.
  function captureResize(target: HTMLDivElement | null, fromRowHeight: number) {
    const totalRows = get(totalFilteredRows), height = get(viewportHeight);
    if (!target?.isConnected || !height || !totalRows || get(appliedResultStatus) !== 'ready') return;
    const previous = { top: target.scrollTop, height, rowHeight: fromRowHeight, totalRows };
    const top = get(scrollTop), filters = get(appliedFilters), generation = get(viewGeneration);
    const key = get(sortKey), direction = get(sortDirection), nextRowHeight = get(rowHeight);
    return () => {
      if (target !== body || !target.isConnected || !target.clientHeight || height !== get(viewportHeight)
        || totalRows !== get(totalFilteredRows) || get(appliedResultStatus) !== 'ready'
        || filters !== get(appliedFilters) || generation !== get(viewGeneration)
        || key !== get(sortKey) || direction !== get(sortDirection) || top !== get(scrollTop)
        || nextRowHeight !== get(rowHeight)) return false;
      // Growing the viewport can clamp the browser to its new bottom before observation.
      if (fromRowHeight === nextRowHeight && (target.scrollTop !== previous.top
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
    mount, reconcile, resizeRows, resizingRows, syncFooter, syncHorizontal, queueScroll,
    handleScroll, handleHorizontalScroll, handleHorizontalKey, forwardWheel,
  };
}
