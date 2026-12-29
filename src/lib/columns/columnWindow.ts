export const COLUMN_BLOCK = 32;
export const FULL_COLUMN_LIMIT = 5 * COLUMN_BLOCK;

/** Stable source-column geometry shared by the table header and virtual rows. */
export interface TableColumn {
  id: string;
  index: number;
  gridLine: number | string;
  left: number;
  width: number;
  frozen: boolean;
}

/**
 * The boundary follows display order, including hidden columns. Undefined
 * freezes the first visible column; an empty boundary releases all data.
 */
export function tableColumnLayout(
  ordered: readonly string[], visible: readonly string[], widths: readonly number[],
  frozenThrough: string | undefined, dataStart: number,
) {
  const boundary = frozenThrough === undefined ? visible[0] : frozenThrough || undefined;
  const boundaryIndex = boundary === undefined ? -1 : ordered.indexOf(boundary);
  const frozenIds = new Set(ordered.slice(0, boundaryIndex + 1));
  const windowed = visible.length > FULL_COLUMN_LIMIT;
  let left = dataStart;
  let frozenCount = 0;
  const columns = visible.map((id, index): TableColumn => {
    const width = Number.isFinite(widths[index]) ? Math.max(0, widths[index]) : 0;
    const frozen = frozenIds.has(id);
    const column = { id, index, gridLine: windowed ? `col${index}` : index + 5, left, width, frozen };
    if (frozen) frozenCount += 1;
    left += width;
    return column;
  });
  const byId = new Map(columns.map(column => [column.id, column]));
  const fullTracks = windowed ? null : columns.map(column => `${column.width}px`).join(" ");
  const gridTracks = (rendered: readonly TableColumn[]) => fullTracks ?? windowTracks(rendered, dataStart, left);
  return { columns, byId, width: left, frozenCount, gridTracks };
}

export type TableColumnLayout = ReturnType<typeof tableColumnLayout>;

// Collapse unmounted runs into single gaps. Named lines keep pinned and focused cells in place.
function windowTracks(columns: readonly TableColumn[], start: number, end: number): string {
  const tracks: string[] = [];
  for (const { left, gridLine, width } of columns) {
    if (left > start) tracks.push(`${left - start}px`);
    tracks.push(`[${gridLine}] ${width}px`);
    start = left + width;
  }
  if (end > start) tracks.push(`${end - start}px`);
  return tracks.join(" ");
}

export function tableColumnStyle(column: TableColumn, pan: number): string {
  const sticky = column.frozen ? ` --sticky-data-left: ${column.left - pan}px;` : "";
  return `grid-column: ${column.gridLine};${sticky}`;
}

function columnRange(
  layout: readonly TableColumn[], from: number, to: number, left: number, right: number, buffer: number,
): [number, number] {
  let start = from;
  let high = to;
  while (start < high) {
    const mid = Math.floor((start + high) / 2);
    if (layout[mid].left + layout[mid].width <= left) start = mid + 1;
    else high = mid;
  }
  let end = start;
  while (end < to && layout[end].left < right) end += 1;
  // Round the overscan inward so small pans reuse the same mounted columns.
  if (!buffer) return [start, end];
  const first = Math.ceil(start / buffer) * buffer - buffer;
  const last = Math.floor(end / buffer) * buffer + buffer;
  return [Math.max(from, first), Math.min(to, last)];
}

/** Window the frozen prefix and scrolling suffix in their own coordinate systems. */
export function visibleTableColumns(
  layout: TableColumnLayout, scrollLeft: number, viewportWidth: number,
  frozen: { edge: number; pan: number; pinnedWidth: number },
  previous: readonly TableColumn[] = [], overscan = 2, retainedIds: readonly (string | null)[] = [],
): readonly TableColumn[] {
  const viewport = Math.max(0, viewportWidth);
  const { columns, frozenCount } = layout;
  // Visibility can shrink while the body is unmounted. Match the browser's
  // physical scroll range before using its still-saved offset for virtualization.
  const maximum = Math.max(0, layout.width - viewport);
  const offset = Math.min(Math.max(0, scrollLeft), maximum);
  const buffer = Number.isFinite(overscan) ? Math.max(0, Math.floor(overscan)) : 0;
  const [frozenStart, frozenEnd] = columnRange(columns, 0, frozenCount,
    frozen.pan + Math.min(viewport, frozen.pinnedWidth), frozen.pan + viewport, buffer);
  const [scrollingStart, scrollingEnd] = columnRange(columns, frozenCount, columns.length,
    offset + Math.min(viewport, frozen.edge), offset + viewport, buffer);
  const next = columns.slice(frozenStart, frozenEnd).concat(columns.slice(scrollingStart, scrollingEnd));
  for (const id of retainedIds) {
    const column = id === null ? undefined : layout.byId.get(id);
    if (!column || next.includes(column)) continue;
    const after = next.findIndex(item => item.index > column.index);
    next.splice(after < 0 ? next.length : after, 0, column);
  }
  // Reuse row props while small horizontal movements keep the same window.
  return next.length === previous.length && next.every((column, index) => column === previous[index]) ? previous : next;
}

export function createPageColumnWindow() {
  let prefetched = new Set<string>();
  return (visible: string[], rendered: readonly TableColumn[], fixedCount = 0): string[] => {
    if (visible.length <= FULL_COLUMN_LIMIT) {
      prefetched.clear();
      return visible;
    }
    // Prefetch neighbors only for columns that can scroll. Rendered indexes are in display order.
    const next = visible.slice(0, rendered.length ? fixedCount : COLUMN_BLOCK);
    let end = next.length;
    for (const { index } of rendered) {
      if (index < end) continue;
      const start = Math.floor(index / COLUMN_BLOCK) * COLUMN_BLOCK;
      next.push(...visible.slice(Math.max(start, end), start + COLUMN_BLOCK));
      end = start + COLUMN_BLOCK;
    }

    // Hiding a column need not pull in a new neighbor while all mounted cells are covered.
    if (rendered.length && rendered.every(({ index }) => index >= visible.length || prefetched.has(visible[index]))) {
      return next.filter(id => prefetched.has(id));
    }
    prefetched = new Set(next);
    return next;
  };
}
