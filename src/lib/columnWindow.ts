/** Stable source-column geometry shared by the table header and virtual rows. */
export interface TableColumn {
  id: string;
  index: number;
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
  let left = dataStart;
  let frozenCount = 0;
  const columns = visible.map((id, index): TableColumn => {
    const width = Number.isFinite(widths[index]) ? Math.max(0, widths[index]) : 0;
    const frozen = frozenIds.has(id);
    const column = { id, index, left, width, frozen };
    if (frozen) frozenCount += 1;
    left += width;
    return column;
  });
  return { columns, width: left, frozenCount };
}

export type TableColumnLayout = ReturnType<typeof tableColumnLayout>;

function columnRange(
  layout: readonly TableColumn[], from: number, to: number, left: number, right: number, buffer: number,
): [number, number] {
  let start = from;
  while (start < to && layout[start].left + layout[start].width <= left) start += 1;
  let end = start;
  while (end < to && layout[end].left < right) end += 1;
  return [Math.max(from, start - buffer), Math.min(to, end + buffer)];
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
  // Preserve the original grid indexes, including individually retained columns.
  const next = columns.filter((column, index) =>
    (index >= frozenStart && index < frozenEnd) || (index >= scrollingStart && index < scrollingEnd)
    || retainedIds.includes(column.id));
  // Reuse row props while small horizontal movements keep the same window.
  return next.length === previous.length && next.every((column, index) => column === previous[index]) ? previous : next;
}

// Read neighboring columns together so horizontal scrolling within a block
// doesn't request another page. The window includes pinned and focused cells.
const COLUMN_BLOCK = 32;

export function pageColumnWindow(visible: string[], rendered: readonly TableColumn[]): string[] {
  if (visible.length <= 5 * COLUMN_BLOCK) return visible;
  if (!rendered.length) return visible.slice(0, COLUMN_BLOCK);
  const blocks = new Set(rendered.map(column => Math.floor(column.index / COLUMN_BLOCK)));
  return visible.filter((_, index) => blocks.has(Math.floor(index / COLUMN_BLOCK)));
}
