import assert from "node:assert/strict";
import { test } from "node:test";
import { createPageColumnWindow, tableColumnLayout, visibleTableColumns } from "./columnWindow.ts";
import { frozenColumnViewport, horizontalScrollForColumn } from "./frozenColumns.ts";

const annotations = 450;
const annotationViewport = { edge: annotations, pan: 0, pinnedWidth: annotations };

test("160 columns keep a stable grid with bounded offscreen DOM at both ends", () => {
  const columns = Array.from({ length: 160 }, (_, index) => `c${index}`);
  const widths = columns.map(() => 100);
  const layout = tableColumnLayout(columns, columns, widths, "c0", annotations);
  const viewport = { ...annotationViewport, edge: annotations + 100 };
  for (const left of [0, 51, 99, 200, 5000, 15000, 15450]) {
    const rendered = visibleTableColumns(layout, left, 1000, viewport);
    assert.ok(rendered.length <= 11, `Only fixed, intersecting and nearby columns are mounted at ${left}`);
    assert.equal(layout.gridTracks(rendered), widths.map(width => `${width}px`).join(" "));
    assert.equal(rendered[0].id, "c0");
    const visible = layout.columns.filter((column) => !column.frozen && column.left + column.width > left + viewport.edge && column.left < left + 1000);
    for (const column of visible) assert.ok(rendered.includes(column), `Column ${column.id} cannot leave a viewport hole`);
    assert.deepEqual(rendered.map(({ index }) => index), [...rendered.map(({ index }) => index)].sort((a, b) => a - b));
    for (const column of rendered) assert.equal(column.left, annotations + column.index * 100);
  }
});

test("161 columns window the grid and reuse a row's column props on small movements", () => {
  const columns = Array.from({ length: 161 }, (_, index) => `c${index}`);
  const layout = tableColumnLayout(columns, columns, columns.map(() => 100), "", annotations);
  const first = visibleTableColumns(layout, 500, 1000, annotationViewport);
  assert.ok(layout.gridTracks(first).split(" ").length < columns.length);
  assert.equal(visibleTableColumns(layout, 510, 1000, annotationViewport, first), first);
  const next = visibleTableColumns(layout, 601, 1000, annotationViewport, first);
  assert.notEqual(next, first);
  assert.ok(next.every((column) => layout.columns[column.index] === column));
});

test("hiding columns keeps the original read window until a mounted cell needs a new neighbor", () => {
  const ids = Array.from({ length: 256 }, (_, i) => `c${i}`);
  const page = createPageColumnWindow();
  const first = page(ids, []);
  const visible = ids.slice(10);
  const { columns } = tableColumnLayout(ids, visible, [], "c11", annotations);
  const mounted = columns.slice(0, 8);
  assert.deepEqual(page(visible, mounted), first.slice(10));
  assert.deepEqual(page(ids, mounted), first, "visibility can change before the table publishes its new layout");
  const focused = columns[visible.indexOf("c32")];
  const extended = page(visible, [...mounted, focused]);
  assert.ok(extended.includes(focused.id), "an offscreen focused column extends the window");
  assert.ok(extended.every(id => visible.includes(id)));
});

test("arbitrary frozen prefixes, hidden widths and oversized panning share the same source indexes", () => {
  const columns = ["source", "hidden", "timestamp", "message", "last"];
  const visible = ["source", "timestamp", "message", "last"];
  const widths = [450, 450, 450, 170];
  const layout = tableColumnLayout(columns, visible, widths, "message", annotations);
  const viewport = frozenColumnViewport(layout, annotations, 1000, 1000);
  const rendered = visibleTableColumns(layout, 1000, 1000, { ...viewport, pinnedWidth: annotations });
  assert.deepEqual(rendered.map(({ id }) => id), visible);
  assert.deepEqual(layout.columns.map(({ left }) => left), [450, 900, 1350, 1800]);
  assert.deepEqual(rendered.filter(({ frozen }) => frozen).map(({ id }) => id), ["source", "timestamp", "message"]);
});

test("empty views and narrower-than-annotation viewports cannot fabricate or duplicate columns", () => {
  const empty = tableColumnLayout([], [], [], undefined, annotations);
  assert.deepEqual(visibleTableColumns(empty, 0, 0, annotationViewport), []);
  const columns = ["a", "b", "c"];
  const layout = tableColumnLayout(columns, columns, [80, 80, 80], "", annotations);
  const rendered = visibleTableColumns(layout, 0, 300, annotationViewport);
  assert.equal(new Set(rendered.map(({ id }) => id)).size, rendered.length);
  assert.ok(rendered.length <= 2);
});

test("one focused offscreen column retains its identity without widening the virtual window", () => {
  const columns = Array.from({ length: 120 }, (_, index) => `c${index}`);
  const layout = tableColumnLayout(columns, columns, columns.map(() => 100), "", annotations);
  const normal = visibleTableColumns(layout, 6000, 1000, annotationViewport);
  const focused = visibleTableColumns(layout, 6000, 1000, annotationViewport, normal, 2, ["c2"]);
  assert.equal(focused.length, normal.length + 1);
  assert.ok(focused.includes(layout.columns[2]));
  for (const column of normal) assert.ok(focused.includes(column));
  assert.equal(visibleTableColumns(layout, 6010, 1000, annotationViewport, focused, 2, ["c2"]), focused);
  assert.equal(visibleTableColumns(layout, 6000, 1000, annotationViewport, normal, 2, ["hidden-column"]), normal);
});

test("a saved offset cannot hide leading columns after the visible layout shrinks", () => {
  const columns = Array.from({ length: 6 }, (_, index) => `c${index}`);
  const widths = columns.map(() => 80);
  const layout = tableColumnLayout(columns, columns, widths, "c0", annotations);
  const geometry = { ...annotationViewport, edge: annotations + 80 };
  const initial = visibleTableColumns(layout, 0, 1000, geometry);
  assert.deepEqual(initial.map(({ id }) => id), columns);
  assert.equal(visibleTableColumns(layout, 2000, 1000, geometry, initial), initial);
});

test("stale offsets beyond a still-scrollable layout use its actual rightmost window", () => {
  const columns = Array.from({ length: 12 }, (_, index) => `c${index}`);
  const layout = tableColumnLayout(columns, columns, columns.map(() => 100), "", annotations);
  const maximum = annotations + 1200 - 1000;
  const last = visibleTableColumns(layout, maximum, 1000, annotationViewport);
  assert.equal(visibleTableColumns(layout, 2000, 1000, annotationViewport, last), last);
  for (const column of layout.columns.filter(column => column.left + column.width > maximum + annotations)) {
    assert.ok(last.includes(column), `Column ${column.id} remains in the browser's clamped viewport`);
  }
});

test("oversized frozen prefixes mount only the panned window, including when all columns are frozen", () => {
  const columns = Array.from({ length: 120 }, (_, index) => `c${index}`);
  const widths = columns.map(() => 100);
  const viewport = 1000;
  const maximum = annotations + columns.length * 100 - viewport;
  for (const boundary of ["c99", "c119"]) {
    const layout = tableColumnLayout(columns, columns, widths, boundary, annotations);
    const { maxPan } = frozenColumnViewport(layout, annotations, viewport, 0);
    for (const scrollLeft of [0, 500, 6000, maxPan - 60, maxPan, maximum, maximum + 1500]) {
      const geometry = frozenColumnViewport(layout, annotations, viewport, scrollLeft);
      const rendered = visibleTableColumns(layout, scrollLeft, viewport, { ...geometry, pinnedWidth: annotations });
      const visible = layout.columns.filter((column) => {
        const left = column.left - (column.frozen ? geometry.pan : Math.min(scrollLeft, maximum));
        return left < viewport && left + column.width > (column.frozen ? annotations : geometry.edge);
      });
      assert.ok(rendered.filter((column) => column.frozen).length <= 11, `${boundary} at ${scrollLeft}`);
      for (const column of visible) assert.ok(rendered.includes(column), `${column.id} visible at ${scrollLeft}`);
      assert.ok(rendered.every((column) => layout.columns[column.index] === column));
      assert.deepEqual(rendered.map(({ index }) => index), rendered.map(({ index }) => index).sort((a, b) => a - b));
    }
  }
});

test("frozen windows keep focused and gesturing columns individually and reuse unchanged row props", () => {
  const columns = Array.from({ length: 120 }, (_, index) => `c${index}`);
  const widths = columns.map(() => 100);
  const layout = tableColumnLayout(columns, columns, widths, "c99", annotations);
  const geometry = (left: number) => ({
    ...frozenColumnViewport(layout, annotations, 1000, left), pinnedWidth: annotations,
  });
  const normal = visibleTableColumns(layout, 6000, 1000, geometry(6000));
  const retained = visibleTableColumns(layout, 6000, 1000, geometry(6000), normal, 2, ["c2", "c99", "c119"]);
  assert.equal(retained.length, normal.length + 3);
  assert.ok([2, 99, 119].every((index) => retained.includes(layout.columns[index])));
  assert.equal(visibleTableColumns(layout, 6010, 1000, geometry(6010), retained, 2, ["c2", "c99", "c119"]), retained);
  assert.deepEqual(visibleTableColumns(layout, 6000, 1000, geometry(6000), retained), normal);

  const left = horizontalScrollForColumn(2, layout, annotations, 6000, 1000);
  const focused = visibleTableColumns(layout, left, 1000, geometry(left), retained, 0);
  assert.ok(focused.includes(layout.columns[2]), "keyboard reveal mounts a previously offscreen frozen column");
});

test("panning retains remote columns once and fetches only their ordered blocks", () => {
  const ids = Array.from({ length: 2049 }, (_, i) => `c${i}`);
  const layout = tableColumnLayout(ids, ids, ids.map(() => 100), "c0", annotations);
  const viewport = { ...annotationViewport, edge: annotations + 100 };
  const retained = ["c2048", "c1", "c2048"];
  const first = visibleTableColumns(layout, 100000, 1050, viewport, [], 2, retained);
  const next = visibleTableColumns(layout, 100100, 1050, viewport, first, 2, retained);
  assert.equal(next, first);
  const pageColumnWindow = createPageColumnWindow();
  assert.deepEqual(pageColumnWindow(ids, next), [...ids.slice(0, 32), ...ids.slice(992, 1024), "c2048"]);
  assert.equal(next.filter(column => column.id === "c2048").length, 1);
  const tracks = layout.gridTracks(next).split(" ");
  assert.equal(tracks.length, 2 * next.length + 2, "each offscreen run occupies one gap");
  let left = annotations, mounted = 0;
  for (const token of tracks) {
    if (token.startsWith("[")) {
      const column = next[mounted++];
      assert.equal(token, `[${column.gridLine}]`);
      assert.equal(left, column.left);
    } else left += Number.parseFloat(token);
  }
  assert.equal(mounted, next.length);
  assert.equal(left, layout.width);
});
