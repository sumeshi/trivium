import { MAX_MEMO_WIDTH, MEMO_COL_WIDTH, MIN_DATA_WIDTH, MIN_MEMO_WIDTH, STICKY_COLUMNS_WIDTH } from "../table/state.ts";
import type { TableColumnLayout } from "./columnWindow";

/** Leave at least one minimum-width data column beside the pinned Note where it fits. */
export function annotationColumnLayout(noteWidth: number, viewport: number, hasData: boolean) {
  const controlWidth = STICKY_COLUMNS_WIDTH - MEMO_COL_WIDTH;
  const roomForNote = viewport - controlWidth - (hasData ? MIN_DATA_WIDTH : 0);
  const measured = viewport > 0;
  const pinControls = !measured || viewport > controlWidth;
  const pinNote = !measured || roomForNote >= MIN_MEMO_WIDTH;
  const maxNoteWidth = measured && pinNote ? Math.min(MAX_MEMO_WIDTH, Math.floor(roomForNote)) : MAX_MEMO_WIDTH;
  const visibleNoteWidth = Math.min(noteWidth, maxNoteWidth);
  return {
    pinControls, pinNote, maxNoteWidth, noteWidth: visibleNoteWidth,
    pinnedWidth: (pinControls ? controlWidth : 0) + (pinNote ? visibleNoteWidth : 0),
    dataStart: controlWidth + visibleNoteWidth,
  };
}

export interface FrozenViewport {
  pinnedWidth: number;
  pan: number;
  maxPan: number;
  edge: number;
  reserve: number;
  overflow: boolean;
}

/** Oversized data prefixes pan beneath the always-fixed annotation columns. */
export function frozenColumnViewport(
  layout: TableColumnLayout, annotationWidth: number,
  viewport: number, current: number, focusedScrollingWidth?: number,
): FrozenViewport {
  const available = Math.max(0, viewport - annotationWidth);
  const lastFrozen = layout.columns[layout.frozenCount - 1];
  const frozenEnd = lastFrozen ? lastFrozen.left + lastFrozen.width : annotationWidth;
  const hasScrollingColumns = layout.columns.length > layout.frozenCount;
  const minimumReserve = hasScrollingColumns ? Math.min(80, available / 2) : 0;
  const overflow = Boolean(lastFrozen) && frozenEnd > viewport - minimumReserve;
  // A focus override only affects an already-oversized prefix; ordinary
  // prefixes retain exactly the same fixed positions as before.
  const reserve = hasScrollingColumns && overflow && focusedScrollingWidth !== undefined
    ? Math.min(available, Math.max(minimumReserve, focusedScrollingWidth)) : minimumReserve;
  const maxPan = overflow ? Math.max(0, frozenEnd - (viewport - reserve)) : 0;
  const pan = Math.min(Math.max(0, current), maxPan);
  return { pinnedWidth: annotationWidth, pan, maxPan, edge: frozenEnd - pan, reserve, overflow };
}

/** Reveal a frozen or scrolling column without discarding the requested boundary. */
export function horizontalScrollForColumn(
  index: number, layout: TableColumnLayout, annotationWidth: number, current: number, viewport: number,
): number {
  const column = layout.columns[index];
  if (!column) return current;
  const { left, width, frozen } = column;
  const geometry = frozenColumnViewport(layout, annotationWidth, viewport, current, frozen ? undefined : width);
  const right = left + width;
  if (frozen) {
    if (!geometry.overflow) return current;
    const targetRight = viewport - geometry.reserve;
    const usableWidth = Math.max(0, targetRight - annotationWidth);
    if (width > usableWidth || left - geometry.pan < annotationWidth) {
      return Math.min(geometry.maxPan, Math.max(0, left - annotationWidth));
    }
    if (right - geometry.pan > targetRight) {
      return Math.min(geometry.maxPan, Math.max(0, right - targetRight));
    }
    return current;
  }
  const edge = geometry.edge - (geometry.maxPan - geometry.pan);
  const position = Math.max(current, geometry.maxPan);
  if (left < position + edge || width > Math.max(0, viewport - edge)) {
    return Math.max(geometry.maxPan, left - edge, 0);
  }
  return right > position + viewport ? Math.max(geometry.maxPan, right - viewport, 0) : position;
}
