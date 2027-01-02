import { columnBadge, formatColumnCell, type ColumnDisplayFormat } from './columnDisplay.ts';
import { projectedReadLimit } from '../table/pageCache.ts';
import { clampDataWidth, MAX_DATA_WIDTH, type CachedRow } from '../table/state.ts';
import { previewText } from '../ipcValues.ts';
import type { ProjectRow } from '../types';

const pixels = (value: string) => Number.parseFloat(value) || 0;
function box(element: HTMLElement) {
  const style = getComputedStyle(element);
  return pixels(style.paddingLeft) + pixels(style.paddingRight)
    + pixels(style.borderLeftWidth) + pixels(style.borderRightWidth);
}
const gap = (element: HTMLElement) => pixels(getComputedStyle(element).columnGap);
function outerWidth(element: HTMLElement | null) {
  if (!element) return 0;
  const style = getComputedStyle(element);
  return element.getBoundingClientRect().width + pixels(style.marginLeft) + pixels(style.marginRight);
}

function textMeasure(root: HTMLElement) {
  const range = root.ownerDocument.createRange();
  return (element: Element | null): number => {
    if (!element) return 0;
    range.selectNodeContents(element);
    return range.getBoundingClientRect().width;
  };
}

// Use the actual scrollport, including partial rows but excluding mounted overscan.
function visibleRows(viewport: HTMLElement) {
  const top = viewport.getBoundingClientRect().top + viewport.clientTop;
  const bottom = top + viewport.clientHeight;
  const rows = [...viewport.querySelectorAll<HTMLElement>('.data-row')].filter(row => {
    const bounds = row.getBoundingClientRect();
    return bounds.bottom > top && bounds.top < bottom;
  });
  return rows.some(row => row.dataset.rowIndex === undefined) ? [] : rows;
}

function headerControls(heading: HTMLElement, sort: HTMLElement) {
  const actions = heading.querySelector<HTMLElement>('.column-actions-trigger');
  return box(heading) + box(sort) + outerWidth(actions) + (actions ? gap(heading) : 0);
}

// A small rounding allowance keeps fractional glyph bounds off the ellipsis edge.
const fitted = (width: number) => Math.ceil(width + 2);

function renderedWidths(rows: HTMLElement[], headings: HTMLElement[]) {
  const text = textMeasure(headings[0]);
  const widths = new Map<string, number>();
  const missing = new Set<string>();
  for (const heading of headings) {
    const sort = heading.querySelector<HTMLElement>('.column-sort')!;
    const title = sort.querySelector<HTMLElement>('.column-heading-title')!;
    const badge = title.querySelector('.column-format-badge');
    const indicator = sort.querySelector('.sort-indicator');
    widths.set(heading.dataset.columnId!, headerControls(heading, sort) + text(title.querySelector('.header-label'))
      + text(badge) + (badge ? gap(title) : 0)
      + text(indicator) + (indicator ? gap(sort) : 0));
  }
  for (const row of rows) {
    for (const cell of row.querySelectorAll<HTMLElement>('[data-column-id]')) {
      const id = cell.dataset.columnId!;
      const width = widths.get(id);
      if (width === undefined) continue;
      if (cell.getAttribute('aria-disabled') === 'true') missing.add(id);
      else widths.set(id, Math.max(width, text(cell.querySelector('.cell-text')) + box(cell)));
    }
  }
  return { widths, missing };
}

/** Double-click and Enter fit one rendered column without fetching values. */
export function visibleColumnWidth(
  viewport: HTMLElement, heading: HTMLElement, columnId: string | null, minimum: number, maximum: number,
): number | undefined {
  const rows = visibleRows(viewport);
  if (!rows.length) return;
  if (columnId !== null) {
    const { widths, missing } = renderedWidths(rows, [heading]);
    if (missing.has(columnId)) return;
    return Math.min(maximum, Math.max(minimum, fitted(widths.get(columnId)!)));
  }
  const text = textMeasure(heading);
  let width = box(heading) + text(heading.querySelector('.note-label'));
  for (const row of rows) {
    const cell = row.querySelector<HTMLElement>('.memo-cell');
    const button = cell?.querySelector<HTMLElement>('.memo-button');
    if (!cell || !button) continue;
    const label = button.querySelector('.memo-text,.memo-placeholder');
    const icon = button.querySelector<HTMLElement>('.memo-icon');
    const tags = cell.querySelector<HTMLElement>('.row-tags-button');
    const content = text(label) + outerWidth(icon) + (icon && label ? gap(button) : 0);
    width = Math.max(width, box(cell) + box(button) + content + outerWidth(tags) + (tags ? gap(cell) : 0));
  }
  return Math.min(maximum, Math.max(minimum, fitted(width)));
}

// Sample the live table fonts once. Measuring virtual columns must not mount
// an entire grid or change the horizontal scroll position.
function virtualTextMeasure(sample: HTMLElement) {
  const style = getComputedStyle(sample);
  const context = sample.ownerDocument.createElement('canvas').getContext('2d')!;
  context.font = `${style.fontStyle} ${style.fontWeight} ${style.fontSize} ${style.fontFamily}`;
  const spacing = pixels(style.letterSpacing);
  return (value: string) => context.measureText(value).width + spacing * value.length;
}

type FitOptions = {
  viewport: HTMLElement;
  header: HTMLElement;
  columns: readonly string[];
  labels: ReadonlyMap<string, string>;
  formats: Readonly<Record<string, ColumnDisplayFormat>>;
  sortKey: string | null;
  cache: ReadonlyMap<number, CachedRow>;
  read: (offset: number, limit: number, columns: string[]) => Promise<ProjectRow[] | undefined>;
};

export async function visibleColumnWidths({ viewport, header, columns, labels, formats, sortKey, cache, read }: FitOptions) {
  const rows = visibleRows(viewport);
  const visible = new Set(columns);
  const headings = [...header.querySelectorAll<HTMLElement>('.column-heading[data-column-id]')]
    .filter(heading => visible.has(heading.dataset.columnId!));
  if (!rows.length || !headings.length) return;
  const { widths, missing } = renderedWidths(rows, headings);
  for (const [id, width] of widths) widths.set(id, clampDataWidth(fitted(width)));
  const virtual = columns.filter(id => !widths.has(id) || missing.has(id));
  if (!virtual.length) return widths;

  const heading = headings[0], sort = heading.querySelector<HTMLElement>('.column-sort')!;
  const labelWidth = virtualTextMeasure(sort.querySelector<HTMLElement>('.header-label')!);
  const controls = headerControls(heading, sort);
  const cell = rows[0].querySelector<HTMLElement>('[data-column-id]')!;
  const cellWidth = virtualTextMeasure(cell.querySelector<HTMLElement>('.cell-text')!);
  const padding = box(cell);
  const samples = rows.map(row => ({
    position: Number(row.dataset.position), index: Number(row.dataset.rowIndex),
  })).sort((a, b) => a.position - b.position);
  // Measurements depend on the current font and are valid only for this fit.
  const measured = new Map<string, number>();
  const include = (id: string, row: ProjectRow, cached?: string) => {
    const width = widths.get(id)!;
    if (width >= MAX_DATA_WIDTH) return;
    if (!Object.hasOwn(row.cells, id)) throw new Error('Some column previews are unavailable. Try auto-fit again.');
    const format = formats[id];
    const text = format ? formatColumnCell(row.cells[id], format).text : cached ?? previewText(row.cells[id]);
    const size = measured.get(text) ?? clampDataWidth(fitted(cellWidth(text) + padding));
    if (text.length <= 128) {
      // Keep frequently used measurements even when unique values fill the cache.
      measured.delete(text);
      if (measured.size === 512) measured.delete(measured.keys().next().value!);
      measured.set(text, size);
    }
    widths.set(id, Math.max(width, size));
  };

  const deferred: string[] = [];
  for (const id of virtual) {
    if (!widths.has(id)) {
      const badge = columnBadge(formats[id]);
      const suffix = (badge ? ' ' + badge.text : '') + (sortKey === id ? ' ▲' : '');
      widths.set(id, clampDataWidth(fitted(controls + labelWidth((labels.get(id) ?? id) + suffix))));
    }
    for (const { index } of samples) {
      const row = cache.get(index);
      if (!row || !Object.hasOwn(row.displayCache, id)) {
        if (widths.get(id)! < MAX_DATA_WIDTH) deferred.push(id);
        break;
      }
      include(id, row, row.displayCache[id]);
    }
  }
  if (!deferred.length) return widths;

  // Very wide tables load only the current blocks of columns. Request just
  // the missing previews, in bounded runs of adjacent result positions.
  const batchSize = 256;
  for (let column = 0; column < deferred.length; column += batchSize) {
    let batch = deferred.slice(column, column + batchSize);
    for (let start = 0; start < samples.length && batch.length;) {
      const pageSize = projectedReadLimit(batch);
      const offset = samples[start].position;
      let end = start + 1;
      while (end < samples.length && end - start < pageSize && samples[end].position === offset + end - start) end++;
      const page = await read(offset, end - start, batch);
      if (!page) return;
      if (page.length !== end - start || page.some((row, i) => row.row_index !== samples[start + i].index)) {
        throw new Error('The visible rows changed. Try auto-fit again.');
      }
      for (const row of page) for (const id of batch) include(id, row);
      start = end;
      if (start < samples.length) batch = batch.filter(id => widths.get(id)! < MAX_DATA_WIDTH);
    }
  }
  return widths;
}
