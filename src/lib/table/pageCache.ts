import type { CachedRow } from "./state";
import { PAGE_SIZE } from "./state.ts";

/**
 * Approximate per-row bookkeeping cost (row object, maps, annotation fields).
 * The limit is about retained text, so this is deliberately a rough
 * constant rather than a measurement.
 */
const ROW_OVERHEAD_BYTES = 512;
export const PAGE_CACHE_MAX_BYTES = 16 * 1024 * 1024;
const PREVIEW_CHARS = 256;
const PAGE_TARGET_BYTES = PAGE_CACHE_MAX_BYTES / 4;

/** Leave room for a viewport crossing a boundary and its two neighbors. */
export function projectedReadLimit(columns: readonly string[], widths: Record<string, number> = {}): number {
  let rowBytes = ROW_OVERHEAD_BYTES;
  for (const column of columns) {
    const width = widths[column] ?? PREVIEW_CHARS;
    rowBytes += 2 * Math.min(width, PREVIEW_CHARS) + 1;
  }
  return Math.max(1, Math.min(PAGE_SIZE, Math.floor(PAGE_TARGET_BYTES / rowBytes)));
}

export function projectedPageSize(columns: readonly string[], widths: Record<string, number>): number {
  let size = projectedReadLimit(columns, widths);
  while (size > 1 && PAGE_SIZE % size !== 0) size--;
  return size;
}

/** Widths are sampled. Split unusually dense responses on aligned boundaries. */
export function fittedPageSize(limit: number, rows: readonly CachedRow[]): number {
  if (limit <= 1 || rows.length <= 1 || estimatePageBytes(rows) <= PAGE_TARGET_BYTES) return limit;
  const sizes = rows.map(estimateRowBytes);
  for (let size = limit; size > 1; size--) {
    if (limit % size === 0 && pagesFit(sizes, size)) return size;
  }
  return 1;
}

function pagesFit(sizes: number[], size: number): boolean {
  // Allow one outlier per page, leaving room for the adjacent visible page.
  let bytes = 0, largest = 0;
  for (let i = 0; i < sizes.length; i++) {
    if (i % size === 0) bytes = largest = 0;
    bytes += sizes[i];
    largest = Math.max(largest, sizes[i]);
    if (bytes > PAGE_CACHE_MAX_BYTES / 2 || bytes - largest > PAGE_TARGET_BYTES) return false;
  }
  return true;
}

export type PageCacheEntry = {
  /** Monotonic access counter; a larger value means a more recent access. */
  at: number;
  /** Approximate retained text bytes for this page. */
  bytes: number;
};

/**
 * Annotation text is independent of the source-cell caches and can grow after
 * a page is loaded. Kept separate so normal flag updates never scan the cells.
 */
export function estimateAnnotationBytes(row: Pick<CachedRow, "memo" | "tags">): number {
  let bytes = row.memo.length;
  for (const tag of row.tags) bytes += tag.length;
  return bytes;
}

/**
 * Approximate the bytes retained for one page. Normalization conservatively
 * counts source/display text and exact datetime keys once. Only note/tag sizes
 * can change without new source cells.
 * Character count remains the proxy for bytes used by the eviction bound.
 */
export function estimatePageBytes(rows: readonly CachedRow[]): number {
  let bytes = 0;
  for (const row of rows) bytes += estimateRowBytes(row);
  return bytes;
}

function estimateRowBytes(row: CachedRow): number {
  return ROW_OVERHEAD_BYTES + row.cellBytes + estimateAnnotationBytes(row);
}

/**
 * Chooses pages to evict.
 *
 * - A page whose own bytes exceed `maxBytes` is always evicted (it cannot be
 *   retained under the bound), even when it is the current page. Callers can
 *   detect this by comparing the entry's `bytes` before dropping it.
 * - Protect the top page and evict offscreen pages in LRU order before any
 *   other visible pages, including when small pages span a tall window.
 * - The result is sorted by page number so eviction is deterministic.
 */
export function selectEvictions(
  pages: ReadonlyMap<number, PageCacheEntry>,
  current: number,
  maxPages: number,
  maxBytes: number,
  lastVisible = current,
): number[] {
  const evicted = new Set<number>();
  let remainingPages = pages.size;
  let remainingBytes = 0;
  for (const entry of pages.values()) {
    remainingBytes += entry.bytes;
  }
  if (remainingPages <= maxPages && remainingBytes <= maxBytes) return [];

  for (const [page, entry] of pages) {
    if (entry.bytes > maxBytes) {
      evicted.add(page);
      remainingPages -= 1;
      remainingBytes -= entry.bytes;
    }
  }

  const candidates = [...pages.entries()]
    .filter(([page]) => !evicted.has(page) && page !== current)
    .sort(([leftPage, left], [rightPage, right]) => {
      const leftVisible = leftPage > current && leftPage <= lastVisible;
      const rightVisible = rightPage > current && rightPage <= lastVisible;
      if (leftVisible !== rightVisible) return leftVisible ? 1 : -1;
      if (leftVisible) return rightPage - leftPage;
      if (left.at !== right.at) return left.at - right.at;
      return leftPage - rightPage;
    });

  for (const [page, entry] of candidates) {
    if (remainingPages <= maxPages && remainingBytes <= maxBytes) {
      break;
    }
    evicted.add(page);
    remainingPages -= 1;
    remainingBytes -= entry.bytes;
  }

  return [...evicted].sort((left, right) => left - right);
}
