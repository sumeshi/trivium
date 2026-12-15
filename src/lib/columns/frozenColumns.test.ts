import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { annotationColumnLayout, frozenColumnViewport, horizontalScrollForColumn } from "./frozenColumns.ts";
import { tableColumnLayout, visibleTableColumns } from "./columnWindow.ts";
import type { TableColumn } from "./columnWindow.ts";
import { savedViewFromUnknown, viewStateWarnings } from "../workspace/viewStateMapping.ts";
import { createWorkspaceController } from "../workspace/controller.ts";
import { createWorkspaceView } from "../workspace/view.ts";
import { copyWorkspaceSession } from "../workspace/session.ts";
import { applyPresetView } from "../presets/presetView.ts";
import type { Backend } from "../backend.ts";
import type { LoadProjectResponse, LoadViewStateResult, ViewState } from "../types.ts";

const columns = ["source", "host", "TimeCreated", "message", "extra"];
const widths = [90, 120, 210, 260, 140];
const annotations = 450;
const frozenPositions = (columns: readonly TableColumn[]) => columns.filter(({ frozen }) => frozen)
  .map(({ id, left }) => [id, left]);
const editor = () => ({ type: "group" as const, id: "root", kind: "and" as const, collapsed: false, children: [] });
const saved = () => ({ version: 1, search: "", searchColumns: [], flagFilter: "all" as const, bookmarkedOnly: false,
  condition: editor(), hiddenColumns: [], sortKey: null, sortDirection: "asc" as const,
  columnWidths: {}, logicalRow: 0 });

test("freezing TimeCreated freezes the cumulative visible source prefix with exact offsets", () => {
  const layout = tableColumnLayout(columns, columns, widths, "TimeCreated", annotations);
  assert.deepEqual(frozenPositions(layout.columns), [["source", 450], ["host", 540], ["TimeCreated", 660]]);
  assert.equal(layout.width, 1270);
  assert.equal(frozenColumnViewport(layout, annotations, 2000, 0).edge, 870);
  assert.equal(layout.columns[3].frozen, false);
  const wide = tableColumnLayout(columns, columns, widths, "extra", annotations);
  assert.equal(wide.frozenCount, 5, "the user's boundary is not silently capped at the viewport");
});

test("hidden prefix columns and a hidden boundary keep source identity without wasting frozen width", () => {
  const firstHidden = tableColumnLayout(columns, ["host", "TimeCreated", "message", "extra"], widths.slice(1), "TimeCreated", annotations);
  assert.deepEqual(frozenPositions(firstHidden.columns), [["host", 450], ["TimeCreated", 570]]);
  const boundaryHidden = tableColumnLayout(columns, ["source", "host", "message"], [90, 120, 260], "TimeCreated", annotations);
  assert.deepEqual(frozenPositions(boundaryHidden.columns), [["source", 450], ["host", 540]]);
  assert.equal(frozenColumnViewport(boundaryHidden, annotations, 2000, 0).edge, 660);
  const allPrefixHidden = tableColumnLayout(columns, ["message", "extra"], [260, 140], "TimeCreated", annotations);
  assert.equal(allPrefixHidden.frozenCount, 0);
  assert.equal(frozenColumnViewport(allPrefixHidden, annotations, 2000, 0).edge, annotations);
});

test("the default freezes the first visible column while explicit unfreeze freezes no data", () => {
  const visible = ["host", "TimeCreated", "message"];
  const defaultLayout = tableColumnLayout(columns, visible, [120, 210, 260], undefined, annotations);
  assert.deepEqual(frozenPositions(defaultLayout.columns), [["host", annotations]]);
  const unfreeze = tableColumnLayout(columns, visible, [120, 210, 260], "", annotations);
  assert.equal(unfreeze.frozenCount, 0);
  assert.equal(frozenColumnViewport(unfreeze, annotations, 2000, 0).edge, annotations);
  const empty = tableColumnLayout(columns, [], [], undefined, annotations);
  assert.equal(empty.frozenCount, 0);
});

test("a wide saved Note leaves evidence reachable as the table viewport narrows", () => {
  const noteWidth = 600;
  const ordinary = annotationColumnLayout(noteWidth, 1280, true);
  assert.equal(ordinary.noteWidth, noteWidth);
  const constrained = annotationColumnLayout(noteWidth, 800, true);
  assert.equal(constrained.noteWidth, 504);
  assert.equal(constrained.pinnedWidth, 720);
  const narrow = annotationColumnLayout(noteWidth, 320, true);
  assert.equal(narrow.pinNote, false);
  assert.equal(narrow.pinControls, true);
  assert.equal(narrow.pinnedWidth, 216);
  assert.equal(narrow.dataStart, 816);
  for (const [viewport, geometry] of [[800, constrained], [320, narrow]] as const) {
    for (const boundary of ["", "source"]) {
      const layout = tableColumnLayout(columns, columns, widths, boundary, geometry.dataStart);
      const target = columns.indexOf("host");
      const left = horizontalScrollForColumn(target, layout, geometry.pinnedWidth, 0, viewport);
      const frozenViewport = frozenColumnViewport(layout, geometry.pinnedWidth, viewport, left, widths[target]);
      const visible = visibleTableColumns(layout, left, viewport, { ...frozenViewport, pinnedWidth: geometry.pinnedWidth }, [], 0);
      assert.ok(visible.some(column => column.id === "host"), JSON.stringify({ viewport, boundary, left, frozenViewport }));
    }
  }
  assert.equal(annotationColumnLayout(noteWidth, 200, true).pinnedWidth, 0);
  assert.equal(annotationColumnLayout(noteWidth, 1280, true).noteWidth, noteWidth);
});

test("keyboard focus reveals nonfrozen columns beside the whole prefix and preserves frozen focus", () => {
  const layout = tableColumnLayout(columns, columns, widths, "TimeCreated", annotations);
  assert.equal(horizontalScrollForColumn(1, layout, annotations, 200, 1280), 200);
  const scroll = horizontalScrollForColumn(4, layout, annotations, 0, 1280);
  const left = annotations + widths.slice(0, 4).reduce((sum, width) => sum + width, 0);
  assert.equal(scroll, 0, "the last column already fits this viewport");
  const constrained = horizontalScrollForColumn(4, layout, annotations, 0, 1100);
  assert.ok(left - constrained >= 870);
  assert.ok(left + widths[4] - constrained <= 1100);
  const back = horizontalScrollForColumn(3, layout, annotations, 250, 1280);
  assert.equal(back, 0, "a scrolling column hidden behind frozen cells returns to their right edge");
});

test("wire/view parsing preserves explicit unfreeze and hidden boundaries, defaults, and warns on unknown ids", () => {
  const defaultView = savedViewFromUnknown(saved(), columns)!;
  assert.equal(Object.hasOwn(defaultView, "frozenThrough"), false);
  for (const boundary of ["", "TimeCreated"]) {
    const source = { ...saved(), hiddenColumns: ["TimeCreated"], frozenThrough: boundary };
    const restored = savedViewFromUnknown(source, columns)!;
    assert.equal(restored.frozenThrough, boundary);
  }
  const unknown = { ...saved(), frozenThrough: "removed-column" };
  assert.equal(savedViewFromUnknown(unknown, columns)?.frozenThrough, undefined);
  assert.deepEqual(viewStateWarnings(unknown, columns), ["frozen column removed-column"]);
  assert.equal(savedViewFromUnknown({ ...saved(), frozenThrough: 100 }, columns), null);
});

test("per-case pin state survives save/reload and tab copies without changing filters or presets", async () => {
  const writes: ViewState[] = [];
  const backend = { saveViewState: async ({ state }: { state: ViewState }) => { writes.push(structuredClone(state)); },
    loadViewState: async (): Promise<LoadViewStateResult> => ({ status: "ok", revision: "loaded", state: writes.at(-1)! }) } as unknown as Backend;
  const detail: LoadProjectResponse = {
    project: { meta: { description: null, source_sha256: null, source_file_name: null, source_format: null, source_size: null, source_path: null, storage_version: 2, columns: [], id: "pin-case", name: "pin-case", created_at: "2026-11-12", total_records: 100,
      flagged_records: 0 } },
    columns, columns_meta: [], column_max_chars: {}, column_kinds: {},
    iocs: [], color_rules: [],
  };
  const workspace = createWorkspaceController();
  workspace.currentProjectId.set("pin-case"); workspace.projectDetail.set(detail);
  workspace.search.set("keep query"); workspace.searchColumns.set(["message"]);
  workspace.frozenThrough.set("TimeCreated"); workspace.hiddenColumns.set(new Set(["host"]));
  const createView = (owner: ReturnType<typeof createWorkspaceController>) => createWorkspaceView(owner,
    { backend, isReady: () => true, columnWidths: () => new Map(), logicalRow: () => 0,
      scrollLeft: () => 200, signature: () => "same-query", notify: () => {} });
  const view = createView(workspace);
  await view.flushPersist("pin-case");
  const snapshot = copyWorkspaceSession(view.snapshotSession()!);
  assert.equal(snapshot.view.frozenThrough, "TimeCreated");
  workspace.frozenThrough.set("");
  assert.equal(snapshot.view.frozenThrough, "TimeCreated", "inactive snapshots are immutable");
  await view.flushPersist("pin-case");
  const replacement = createWorkspaceController(); replacement.currentProjectId.set("pin-case");
  replacement.projectDetail.set(detail);
  const reopened = await createView(replacement).loadSavedView(detail, null, () => true);
  assert.equal(reopened?.frozenThrough, "");
  const restoredTab = await view.loadSavedView(detail, snapshot, () => true);
  assert.equal(restoredTab?.frozenThrough, "TimeCreated");
  workspace.frozenThrough.set("TimeCreated");
  applyPresetView(workspace, { condition: null, hiddenColumns: [], sortKey: null, sortDirection: null, unknown_columns: [] });
  assert.equal(get(workspace.frozenThrough), "TimeCreated", "partial presets preserve this case preference");
  assert.equal(get(workspace.search), "keep query"); assert.deepEqual(get(workspace.searchColumns), ["message"]);
  workspace.dispose(); replacement.dispose();
});


test("oversized prefixes pan beneath fixed annotations and stop once a scrolling reserve fits", () => {
  const visible = ["a", "b", "c", "timestamp", "next"];
  const wideWidths = [450, 450, 450, 450, 170];
  const layout = tableColumnLayout(visible, visible, wideWidths, "timestamp", annotations);
  const start = frozenColumnViewport(layout, annotations, 1280, 0);
  assert.deepEqual({ pan: start.pan, maxPan: start.maxPan, edge: start.edge, reserve: start.reserve, overflow: start.overflow },
    { pan: 0, maxPan: 1050, edge: 2250, reserve: 80, overflow: true });
  const midway = frozenColumnViewport(layout, annotations, 1280, 400);
  assert.equal(midway.pan, 400);
  const settled = frozenColumnViewport(layout, annotations, 1280, 1140);
  assert.equal(settled.pan, 1050); assert.equal(settled.edge, 1200);
  assert.equal(layout.columns[3].left - settled.pan, 750);
  assert.equal(layout.frozenCount, 4, "panning never changes the requested frozen prefix");
});

test("keyboard focus reaches every oversized frozen column and the first scrolling header in full", () => {
  const visible = ["a", "b", "c", "timestamp", "next"];
  const wideWidths = [450, 450, 450, 450, 170];
  const layout = tableColumnLayout(visible, visible, wideWidths, "timestamp", annotations);
  let scroll = 1140;
  for (let index = 0; index < visible.length; index += 1) {
    scroll = horizontalScrollForColumn(index, layout, annotations, scroll, 1280);
    const frozen = index < 4;
    const geometry = frozenColumnViewport(layout, annotations, 1280, scroll,
      frozen ? undefined : wideWidths[index]);
    const sourceLeft = annotations + wideWidths.slice(0, index).reduce((sum, width) => sum + width, 0);
    const left = sourceLeft - (frozen ? geometry.pan : scroll);
    assert.ok(left >= annotations, `column ${index} must be beside the fixed annotations`);
    assert.ok(left + wideWidths[index] <= 1280, `column ${index} must be fully inside the viewport`);
    if (!frozen) {
      assert.ok(left >= geometry.edge);
      assert.equal(geometry.reserve, 170, "the focused scrolling column gets enough space");
    }
  }
  scroll = horizontalScrollForColumn(0, layout, annotations, scroll, 1280);
  const restored = frozenColumnViewport(layout, annotations, 1280, scroll);
  assert.equal(restored.reserve, 80); assert.equal(scroll, 0);
});

test("all-frozen prefixes still pan to their end and resizing restores ordinary fixed geometry", () => {
  const visible = ["a", "b", "c", "timestamp"];
  const wideWidths = [450, 450, 450, 450];
  const layout = tableColumnLayout(visible, visible, wideWidths, "timestamp", annotations);
  const end = horizontalScrollForColumn(3, layout, annotations, 0, 1280);
  const small = frozenColumnViewport(layout, annotations, 1280, end);
  assert.equal(small.reserve, 0); assert.equal(small.pan, 970); assert.equal(small.edge, 1280);
  assert.equal(layout.columns[3].left - small.pan + wideWidths[3], 1280);
  const larger = frozenColumnViewport(layout, annotations, 2600, end);
  assert.equal(larger.overflow, false); assert.equal(larger.pan, 0);
  assert.deepEqual(frozenPositions(layout.columns).at(-1), ["timestamp", 1800]);
  const ordinary = tableColumnLayout(columns, columns, widths, "TimeCreated", annotations);
  assert.equal(frozenColumnViewport(ordinary, annotations, 1280, 200, 900).pan, 0,
    "focus reserves cannot move an ordinary fitting frozen prefix");
});
