import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";

import { estimatePageBytes, fittedPageSize, projectedPageSize, projectedReadLimit, selectEvictions } from "./pageCache.ts";
import type { PageCacheEntry } from "./pageCache.ts";
import type { CachedRow } from "./state.ts";
import { applyAnnotationEntry, normalizeRow, PAGE_SIZE } from "./state.ts";
import { createWorkspacePages } from "../workspace/pages.ts";

const MIB = 1024 * 1024;
const MAX_BYTES = 16 * MIB;

function rowWithText(text: string): CachedRow {
  return normalizeRow({
    row_index: 0,
    cells: { column: { kind: "string", text, truncated: false, length: text.length } },
    flag: "",
    tags: [],
    bookmarked: false,
    memo: "",
  });
}

function cachePages(entries: Array<[number, number]>): Map<number, PageCacheEntry> {
  const pages = new Map<number, PageCacheEntry>();
  for (const [page, at] of entries) {
    pages.set(page, { at, bytes: 1024 });
  }
  return pages;
}

test("estimatePageBytes counts the rendered cell strings", () => {
  const text = "x".repeat(10_000);
  const bytes = estimatePageBytes([rowWithText(text)]);
  // The conservative estimate counts both text views, plus row overhead.
  assert.ok(bytes >= 20_000);
});

test("only cached pages round down to an aligned row count", () => {
  const columns = Array.from({ length: 256 }, (_, index) => String(index));
  assert.equal(projectedReadLimit(columns), 31);
  assert.equal(projectedPageSize(columns, {}), 25);
});

test("page estimates count exact datetime metadata once per retained cell", () => {
  const source = { length: Array.from("preview").length,  text: "preview", kind: "string" as const, truncated: true };
  const row = normalizeRow({ ...rowWithText("preview"), cells: { first: source, second: source, ordinary: source } });
  const initial = estimatePageBytes([row]);
  const datetimeRow = normalizeRow({
    ...row,
    cells: {
      first: { ...source, datetime_nanos: "1794625445123456789" },
      second: { ...source, datetime_nanos: "-9223372036854775808" },
      ordinary: source,
    },
  });
  const retainedNanosBytes = 19 + 20;
  assert.equal(estimatePageBytes([datetimeRow]), initial + retainedNanosBytes);
  assert.deepEqual(selectEvictions(new Map([[0, { at: 1, bytes: estimatePageBytes([datetimeRow]) }]]),
    0, 5, initial + retainedNanosBytes - 1), [0], "datetime metadata participates in the page byte bound");
});

test("page estimates include notes and tags independently of source cells", () => {
  const row = rowWithText("source");
  const initial = estimatePageBytes([row]);
  assert.equal(estimatePageBytes([{ ...row, memo: "note", tags: ["one", "two"] }]), initial + 10);
});

test("a single large note does not shrink reads for the rest of the table", () => {
  const row = rowWithText("event");
  const rows = Array.from({ length: PAGE_SIZE }, () => row);
  rows[15] = { ...row, memo: "n".repeat(4 * MIB) };
  assert.equal(fittedPageSize(PAGE_SIZE, rows), PAGE_SIZE);

  const dense = rows.map(entry => ({ ...entry, cellBytes: 31 * 512 }));
  dense[15].memo = "n".repeat(6 * MIB);
  const size = fittedPageSize(PAGE_SIZE, dense);
  assert.ok(size > 1 && size < PAGE_SIZE && PAGE_SIZE % size === 0);
  assert.ok(estimatePageBytes(dense.slice(0, size)) <= MAX_BYTES / 2, "two adjacent pages must fit");

  rows[15] = { ...row, memo: "n".repeat(MAX_BYTES) };
  assert.equal(fittedPageSize(PAGE_SIZE, rows), 1, "an uncacheable row must not hide its neighbors");
});

test("oversized notes and tags cannot bypass the page cache bound on load", () => {
  for (const field of ["memo", "tags"] as const) {
    const pages = createWorkspacePages(() => ({ visibleStart: 0, visibleEnd: 1 }));
    const text = "x".repeat(MAX_BYTES + 1);
    const row = { ...rowWithText(""), [field]: field === "memo" ? text : [text] };
    pages.registerLoadedPage(0, 0, [row]);
    assert.equal(get(pages.rowsCache).size, 0);
    assert.equal(get(pages.positionToRowIndex).size, 0);
    assert.equal(get(pages.loadedPages).size, 0);
    assert.deepEqual([...get(pages.largePages)], [0]);
  }
});

test("growing annotations enforce the same bound and preserve the complete update", () => {
  for (const field of ["memo", "tags"] as const) {
    const pages = createWorkspacePages(() => ({ visibleStart: 0, visibleEnd: 1 }));
    pages.registerLoadedPage(0, 0, [rowWithText("")]);
    const text = "x".repeat(MAX_BYTES + 1);
    const updated = pages.updateCachedRow(0, (row) => applyAnnotationEntry(row, {
      flag: "safe", memo: field === "memo" ? text : "", tags: field === "tags" ? [text] : [], bookmarked: false,
    }));
    assert.equal(updated?.memo, field === "memo" ? text : "");
    assert.deepEqual(updated?.tags, field === "tags" ? [text] : []);
    assert.equal(field === "memo" ? updated?.memo.length : updated?.tags[0].length, text.length);
    assert.equal(get(pages.rowsCache).size, 0);
    assert.equal(get(pages.positionToRowIndex).size, 0);
    assert.equal(get(pages.loadedPages).size, 0);
    assert.deepEqual([...get(pages.largePages)], [0]);
  }
});

test("annotation shrink and growth update retained page bytes before LRU eviction", () => {
  const pages = createWorkspacePages(() => ({ visibleStart: 0, visibleEnd: 1 }));
  const register = (page: number, length: number) => pages.registerLoadedPage(page, page * PAGE_SIZE,
    [{ ...rowWithText(""), row_index: page, memo: "n".repeat(length * MIB) }]);
  register(0, 6);
  register(1, 7);
  pages.updateCachedRow(0, (row) => ({ ...row, memo: "n".repeat(MIB) }));
  register(2, 7);
  assert.deepEqual([...get(pages.loadedPages)], [0, 1, 2], "shrunk notes release their byte estimate");
  pages.updateCachedRow(0, (row) => ({ ...row, memo: "n".repeat(7 * MIB) }));
  assert.deepEqual([...get(pages.loadedPages)], [0, 2], "growth evicts the oldest other page");
  assert.deepEqual([...get(pages.rowsCache).keys()], [0, 2]);
  assert.deepEqual([...get(pages.positionToRowIndex).keys()], [0, 2 * PAGE_SIZE]);
});

test("page loads and annotation updates use normalized sizes without scanning source cells", () => {
  let scans = 0;
  const tracked = <T extends object>(value: T): T => new Proxy(value, {
    ownKeys(target) { scans += 1; return Reflect.ownKeys(target); },
  });
  const source = normalizeRow({ ...rowWithText(""), cells: {
    memo: { kind: "string", text: "source note field", truncated: false, length: 17 },
    c1: { kind: "string", text: "source value", truncated: false, length: 12 },
  } });
  const initial = { ...source, cells: tracked(source.cells),
    displayCache: tracked(source.displayCache) };
  const pages = createWorkspacePages(() => ({ visibleStart: 0, visibleEnd: 1 }));
  pages.registerLoadedPage(0, 0, [initial]);
  assert.equal(scans, 0, "registering a normalized page must not enumerate source cells or text views");
  for (const memo of ["", "changed note", ""]) {
    const updated = pages.updateCachedRow(0, (row) => applyAnnotationEntry(row, {
      flag: "critical", memo, tags: ["tag"], bookmarked: true,
    }));
    assert.equal(updated?.displayCache, initial.displayCache);
    assert.equal(updated?.cells, initial.cells);
    assert.equal(updated?.cellBytes, initial.cellBytes);
    assert.equal(updated?.displayCache.memo, "source note field");
    assert.equal(updated?.memo, memo);
  }
  assert.equal(scans, 0, "annotation updates must not enumerate source cells or text views");
  assert.deepEqual([...get(pages.loadedPages)], [0]);
});

test("six pages with the oldest access evicts the oldest, keeping current", () => {
  const pages = cachePages([
    [0, 0],
    [1, 1],
    [2, 2],
    [3, 3],
    [4, 4],
    [5, 5],
  ]);

  assert.deepEqual(selectEvictions(pages, 5, 5, MAX_BYTES), [0]);
});

test("total bytes over the bound evict oldest pages first and keep current", () => {
  const pages = new Map<number, PageCacheEntry>([
    [0, { at: 0, bytes: 7 * MIB }],
    [1, { at: 1, bytes: 7 * MIB }],
    [2, { at: 2, bytes: 7 * MIB }],
  ]);

  assert.deepEqual(selectEvictions(pages, 2, 5, MAX_BYTES), [0]);
});

test("a page larger than the bound is evicted even when it is current", () => {
  const pages = new Map<number, PageCacheEntry>([
    [0, { at: 0, bytes: 1024 }],
    [1, { at: 1, bytes: MAX_BYTES + 1 }],
  ]);

  assert.deepEqual(selectEvictions(pages, 1, 5, MAX_BYTES), [1]);
});

test("a fresh access keeps a page that would otherwise be oldest", () => {
  const pages = cachePages([
    [0, 0],
    [1, 1],
    [2, 2],
    [3, 3],
    [4, 4],
    [5, 5],
  ]);
  pages.set(0, { at: 99, bytes: 1024 });

  assert.deepEqual(selectEvictions(pages, 5, 5, MAX_BYTES), [1]);
});

test("small pages retain the full viewport ahead of offscreen reads within the same byte budget", () => {
  const pages = createWorkspacePages(() => ({ visibleStart: 2, visibleEnd: 10 }));
  pages.pageSize.set(1);
  for (let position = 0; position < 14; position++) {
    pages.registerLoadedPage(position, position, [{ ...rowWithText("x"), row_index: 100 - position,
      memo: "n".repeat(2 * MIB - 1024) }]);
  }
  assert.deepEqual([...get(pages.loadedPages)], [2, 3, 4, 5, 6, 7, 8, 9]);
  assert.ok(estimatePageBytes([...get(pages.rowsCache).values()]) <= MAX_BYTES);
  for (let position = 2; position < 10; position++) {
    assert.equal(get(pages.positionToRowIndex).get(position), 100 - position);
  }
});
