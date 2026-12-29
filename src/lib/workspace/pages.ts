import { get, writable } from "svelte/store";
import type { CachedRow } from "../table/state";
import { PAGE_SIZE } from "../table/state.ts";
import { estimateAnnotationBytes, estimatePageBytes, PAGE_CACHE_MAX_BYTES, selectEvictions } from "../table/pageCache.ts";

const PAGE_CACHE_MAX_ROWS = 5 * PAGE_SIZE;

/** Bounded row pages and result positions are always evicted together. */
export function createWorkspacePages(viewport: () => { visibleStart: number; visibleEnd: number }) {
  const pageSize = writable(PAGE_SIZE);
  const pageAt = (position: number) => Math.floor(position / get(pageSize));
  const currentVisiblePage = () => pageAt(viewport().visibleStart);
  const rowsCache = writable<Map<number, CachedRow>>(new Map()); // Keyed by row_index
  const loadedPages = writable<Set<number>>(new Set());
  /**
   * Pages that were too large to retain under the byte bound. They are evicted
   * immediately after loading and not retried automatically; the table shows an
   * explicit notice instead of "Loading…". Reset when the result set changes.
   */
  const largePages = writable<Set<number>>(new Set());
  // Unlike a single oversized page, these pages can fit after scrolling.
  const overflowPages = writable<Set<number>>(new Set());

  // Maps display position (offset + i) to backend row_index to preserve backend ordering
  const positionToRowIndex = writable<Map<number, number>>(new Map());

  function updateCachedRow(
    rowIndex: number,
    updater: (row: CachedRow) => CachedRow
  ): CachedRow | null {
    const existing = get(rowsCache).get(rowIndex);
    if (!existing) return null;
    const updated = updater(existing);
    if (updated === existing) return existing;
    // Annotation updates preserve source caches, so even very wide rows only
    // need a note/tag delta. Keep the general updater correct if cells change.
    const byteDelta = updated.cells === existing.cells
      && updated.displayCache === existing.displayCache
      ? estimateAnnotationBytes(updated) - estimateAnnotationBytes(existing)
      : estimatePageBytes([updated]) - estimatePageBytes([existing]);
    rowsCache.update((cache) => {
      const nextCache = new Map(cache);
      nextCache.set(rowIndex, updated);
      return nextCache;
    });
    if (byteDelta !== 0) {
      const owningPages = new Set<number>();
      for (const [position, cachedIndex] of get(positionToRowIndex)) {
        if (cachedIndex === rowIndex) owningPages.add(pageAt(position));
      }
      for (const page of owningPages) {
        const entry = pageCacheMeta.get(page);
        if (entry) pageCacheMeta.set(page, { ...entry, bytes: entry.bytes + byteDelta });
      }
      evictPages();
    }
    return updated;
  }

  /**
   * Per-page access order and retained-byte estimate. Kept outside the Svelte
   * stores because only eviction needs it; the retained rows themselves live in
   * `rowsCache`/`positionToRowIndex`/`loadedPages`.
   */
  let pageCacheMeta = new Map<number, { at: number; bytes: number }>();
  let pageAccessClock = 0;

  /** Marks an already cached page as recently used without reloading it. */
  function touchPage(page: number): void {
    const entry = pageCacheMeta.get(page);
    if (!entry) return;
    pageAccessClock += 1;
    pageCacheMeta.set(page, { at: pageAccessClock, bytes: entry.bytes });
  }

  function dropPages(evicted: number[]) {
    const size = get(pageSize);
    const nextPositions = new Map(get(positionToRowIndex));
    const nextRows = new Map(get(rowsCache));
    const nextPages = new Set(get(loadedPages));
    for (const page of evicted) {
      for (let position = page * size; position < (page + 1) * size; position++) {
        const index = nextPositions.get(position);
        if (index === undefined) continue;
        nextRows.delete(index);
        nextPositions.delete(position);
      }
      nextPages.delete(page);
      pageCacheMeta.delete(page);
    }
    positionToRowIndex.set(nextPositions);
    rowsCache.set(nextRows);
    loadedPages.set(nextPages);
  }

  /** Evicts pages past the page-count or byte bound, protecting the current page. */
  function evictPages(): void {
    const { visibleStart, visibleEnd } = viewport();
    const first = pageAt(visibleStart), last = pageAt(Math.max(visibleStart, visibleEnd - 1));
    const evicted = selectEvictions(
      pageCacheMeta,
      first,
      Math.floor(PAGE_CACHE_MAX_ROWS / get(pageSize)),
      PAGE_CACHE_MAX_BYTES,
      last,
    );
    if (evicted.length === 0) return;

    const oversized: number[] = [], overflow: number[] = [];
    for (const page of evicted) {
      const entry = pageCacheMeta.get(page);
      if (entry && entry.bytes > PAGE_CACHE_MAX_BYTES) {
        oversized.push(page);
      } else if (page >= first && page <= last) {
        overflow.push(page);
      }
    }
    if (overflow.length) {
      overflowPages.update(pages => new Set([...pages, ...overflow].filter(page => page >= first && page <= last)));
    }
    dropPages(evicted);
    if (oversized.length) largePages.update(pages => new Set([...pages, ...oversized]));
  }

  /** Publish one response together, retaining independent eviction for each page. */
  function registerLoadedPage(
    page: number,
    offset: number,
    rows: CachedRow[]
  ): void {
    if (rows.length > 0) {
      rowsCache.update((cache) => {
        const next = new Map(cache);
        for (const row of rows) {
          next.set(row.row_index, row);
        }
        return next;
      });
      positionToRowIndex.update((positions) => {
        const next = new Map(positions);
        rows.forEach((row, index) => {
          next.set(offset + index, row.row_index);
        });
        return next;
      });
    }
    const size = get(pageSize);
    const count = Math.max(1, Math.ceil(rows.length / size));
    const loaded = new Set(get(loadedPages));
    for (let i = 0; i < count; i++) {
      loaded.add(page + i);
      const chunk = count === 1 ? rows : rows.slice(i * size, (i + 1) * size);
      pageCacheMeta.set(page + i, { at: ++pageAccessClock, bytes: estimatePageBytes(chunk) });
    }
    loadedPages.set(loaded);
    for (const markers of [largePages, overflowPages]) {
      const current = get(markers);
      if (!current.size) continue;
      const next = new Set(current);
      for (let i = 0; i < count; i++) next.delete(page + i);
      if (next.size !== current.size) markers.set(next);
    }

    evictPages();
  }

  /** A horizontal shift can retain shared cells until new projections arrive. */
  function resetPageCache(keepRows = false): void {
    if (!keepRows) {
      rowsCache.set(new Map());
      positionToRowIndex.set(new Map());
      pageCacheMeta = new Map();
      pageAccessClock = 0;
    }
    loadedPages.set(new Set());
    largePages.set(new Set());
    overflowPages.set(new Set());
  }

  return {
    rowsCache, positionToRowIndex, loadedPages, largePages, overflowPages, updateCachedRow,
    pageSize, pageAt, currentVisiblePage, touchPage, registerLoadedPage, resetPageCache,
  };
}
