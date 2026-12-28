/**
 * Physical/logical row mapping for the fixed-height virtual table.
 *
 * Rows have one shared height at each table text size. The spacer height is
 * capped, so a result with millions of rows does not request a DOM element
 * taller than the browser can represent. All conversions between a physical
 * `scrollTop` and a result-relative logical row live here; other components
 * must not re-derive the formula.
 */

/** Height of one rendered row. Row height is presentation, not scroll scale. */
export const ROW_HEIGHT = 32;

/** Upper bound for the physical scroll range (pixels). */
export const MAX_PHYSICAL_HEIGHT = 8_000_000;

const clamp = (value: number, min: number, max: number) =>
  Math.min(max, Math.max(min, value));

/** Number of rows in the result set, normalized to a non-negative integer. */
function normalizeTotal(totalRows: number): number {
  if (!Number.isFinite(totalRows) || totalRows <= 0) {
    return 0;
  }
  return Math.floor(totalRows);
}

function normalizeViewport(height: number): number {
  return Number.isFinite(height) ? Math.max(0, height) : 0;
}

/** Physical spacer height for a result set. */
export function physicalHeight(totalRows: number, rowHeight = ROW_HEIGHT): number {
  const total = normalizeTotal(totalRows);
  return Math.min(total * rowHeight, MAX_PHYSICAL_HEIGHT);
}

/** Largest useful `scrollTop` for the current result and viewport. */
export function maxScrollTop(
  totalRows: number,
  viewportHeight: number,
  rowHeight = ROW_HEIGHT,
): number {
  const viewport = normalizeViewport(viewportHeight);
  return Math.max(0, physicalHeight(totalRows, rowHeight) - viewport);
}

/** Clamps a zero-based result row to the current result set. */
export function clampRow(row: number, totalRows: number): number {
  const total = normalizeTotal(totalRows);
  if (total === 0) {
    return 0;
  }
  if (!Number.isFinite(row)) {
    return 0;
  }
  return clamp(Math.floor(row), 0, total - 1);
}

export function rowForKey(
  key: string | undefined, index: number, count: number, viewport: number, rowHeight: number,
): number | null {
  if (!count) return null;
  const page = Math.max(1, Math.floor(viewport / rowHeight));
  switch (key) {
    case "Home": return 0;
    case "End": return count - 1;
    case "PageUp": return clampRow(index - page, count);
    case "PageDown": return clampRow(index + page, count);
    case "ArrowUp": return clampRow(index - 1, count);
    case "ArrowDown": return clampRow(index + 1, count);
    default: return null;
  }
}

function scaleOffset(offset: number, from: number, to: number): number {
  if (from === to) return offset;
  const scaled = (offset / from) * to;
  // A rounding error at a row boundary can shift the visible range by one row.
  const pixel = Math.round(scaled);
  return Math.abs(scaled - pixel) <= 2 * Number.EPSILON * scaled ? pixel : scaled;
}

function renderedOffsets(scrollTop: number, totalRows: number, viewport: number, rowHeight: number) {
  const total = normalizeTotal(totalRows);
  const physicalMax = maxScrollTop(total, viewport, rowHeight);
  const physicalTop = Number.isFinite(scrollTop) ? clamp(scrollTop, 0, physicalMax) : 0;
  const logicalMax = Math.max(0, total * rowHeight - normalizeViewport(viewport));
  const projected = physicalMax === 0 ? 0 : scaleOffset(physicalTop, physicalMax, logicalMax);
  // Snap the CSS translation, preserving fractional native scrolling without
  // crossing an exact pixel boundary of the projected result.
  const aligned = physicalTop + Math.round(projected - physicalTop);
  const logicalTop = clamp(aligned, Math.floor(projected), Math.ceil(projected));
  return { physicalTop, logicalTop, projected };
}

/** Full-size pixel offset represented by the bounded physical scroll range. */
export function logicalOffsetAt(
  scrollTop: number,
  totalRows: number,
  viewportHeight: number,
  rowHeight = ROW_HEIGHT,
): number {
  return renderedOffsets(scrollTop, totalRows, viewportHeight, rowHeight).projected;
}

/** First logical row intersecting the top of the viewport. */
export function logicalRowAt(
  scrollTop: number,
  totalRows: number,
  viewportHeight: number,
  rowHeight = ROW_HEIGHT,
): number {
  const total = normalizeTotal(totalRows);
  if (total === 0) {
    return 0;
  }
  const { logicalTop } = renderedOffsets(scrollTop, total, viewportHeight, rowHeight);
  return clampRow(logicalTop / rowHeight, total);
}

/**
 * Physical scroll position for the top of a logical row. The result is
 * bounded by the viewport so the last viewport can be reached; callers can
 * also use it directly to position a row at the top when possible.
 */
export function scrollTopForRow(
  rowIndex: number,
  totalRows: number,
  viewportHeight: number,
  rowHeight = ROW_HEIGHT,
): number {
  return scrollTopForLogicalOffset(clampRow(rowIndex, totalRows) * rowHeight, totalRows, viewportHeight, rowHeight);
}

/** Physical position corresponding to a logical offset, including partial rows. */
export function scrollTopForLogicalOffset(
  logicalOffset: number,
  totalRows: number,
  viewportHeight: number,
  rowHeight = ROW_HEIGHT,
): number {
  const total = normalizeTotal(totalRows);
  if (total === 0) {
    return 0;
  }
  const logicalMax = Math.max(0, total * rowHeight - normalizeViewport(viewportHeight));
  if (logicalMax === 0) return 0;
  const logicalTop = Number.isFinite(logicalOffset) ? clamp(logicalOffset, 0, logicalMax) : 0;
  const physicalMax = maxScrollTop(total, viewportHeight, rowHeight);
  return scaleOffset(logicalTop, logicalMax, physicalMax);
}

/** Reveal a focused row with the smallest vertical move in the virtual viewport. */
export function scrollTopToRevealRow(
  rowIndex: number,
  scrollTop: number,
  totalRows: number,
  viewportHeight: number,
  rowHeight = ROW_HEIGHT,
): number {
  const rowTop = clampRow(rowIndex, totalRows) * rowHeight;
  const { logicalTop } = renderedOffsets(scrollTop, totalRows, viewportHeight, rowHeight);
  if (rowTop < logicalTop || viewportHeight < rowHeight) {
    return Math.floor(scrollTopForLogicalOffset(rowTop, totalRows, viewportHeight, rowHeight));
  }
  const rowBottom = rowTop + rowHeight;
  if (rowBottom > logicalTop + viewportHeight) {
    const bottomAligned = scrollTopForLogicalOffset(rowBottom - viewportHeight, totalRows, viewportHeight, rowHeight);
    return Math.min(Math.ceil(bottomAligned), maxScrollTop(totalRows, viewportHeight, rowHeight));
  }
  return scrollTop;
}

/**
 * One geometry contract for DOM placement and backend page selection.
 *
 * Rows remain rowHeight pixels apart. The absolute inner top compensates for
 * the difference between physical and logical offsets; the browser itself
 * subtracts physical scrollTop exactly once. The extra end row handles a
 * partially visible row when the viewport height is not a multiple of rowHeight.
 */
export function virtualWindow(
  scrollTop: number,
  totalRows: number,
  viewportHeight: number,
  bufferRows = 0,
  rowHeight = ROW_HEIGHT,
) {
  const total = normalizeTotal(totalRows);
  const measuredHeight = normalizeViewport(viewportHeight);
  const viewport = measuredHeight || rowHeight;
  const buffer = Number.isFinite(bufferRows) ? Math.max(0, Math.floor(bufferRows)) : 0;
  const { physicalTop, logicalTop } = renderedOffsets(scrollTop, total, viewport, rowHeight);
  const visibleStart = Math.floor(logicalTop / rowHeight);
  const viewportEnd = Math.min(total, Math.ceil((logicalTop + viewport) / rowHeight));
  const visibleEnd = measuredHeight > 0 ? viewportEnd : visibleStart;
  // Enter on a fully visible row unless even one row won't fit.
  const fullStart = Math.ceil(logicalTop / rowHeight);
  const fullEnd = Math.min(total, Math.floor((logicalTop + measuredHeight) / rowHeight));
  // Move the DOM window in batches, keeping at least half the buffer ahead.
  // Selection and page requests without overscan still use exact bounds.
  const step = Math.max(1, Math.floor(buffer / 2));
  const anchor = visibleStart - visibleStart % step;
  const start = Math.max(0, anchor - buffer);
  const renderEnd = step === 1 ? viewportEnd : anchor + Math.ceil(viewport / rowHeight);
  const end = Math.min(total, renderEnd + buffer);
  return {
    start,
    end,
    visibleStart,
    visibleEnd,
    focusStart: fullStart < fullEnd ? fullStart : visibleStart,
    focusEnd: fullStart < fullEnd ? fullEnd : visibleEnd,
    innerTop: physicalTop + start * rowHeight - logicalTop,
    height: physicalHeight(total, rowHeight),
  };
}
