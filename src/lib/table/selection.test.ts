import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { createWorkspaceController } from "../workspace/controller.ts";
import { emptySelection, isRowSelected, selectionCount, selectionTarget, toggleRowId } from "./selection.ts";

test("manual row selection uses original IDs and snapshots each change", () => {
  const first = toggleRowId(emptySelection(), 7);
  const second = toggleRowId(first, 9);
  const third = toggleRowId(second, 7);
  assert.deepEqual([...first.ids], [7]);
  assert.deepEqual([...second.ids], [7, 9]);
  assert.deepEqual([...third.ids], [9]);
  assert.ok(isRowSelected(third, 9));
  assert.equal(selectionCount(third), 1);
});

test("select all covers the whole result without loading pages or storing every row ID", () => {
  const workspace = createWorkspaceController();
  workspace.syncSelectionScope("a", "filtered");
  workspace.totalRows.set(5_000_000);
  workspace.totalFilteredRows.set(2_000_000);
  workspace.resultToken.set("snapshot");
  workspace.selectAllRows(true);
  assert.equal(get(workspace.selectedCount), 0, "the count is not yet confirmed");
  workspace.queryCountKnown.set(true);
  workspace.selectAllRows(true);
  const all = get(workspace.rowSelection);
  assert.equal(all.ids.size, 0);
  assert.equal(get(workspace.selectedCount), 2_000_000);
  assert.ok(isRowSelected(all, 4_000_000));
  workspace.toggleRowSelection(4_000_000);
  const partial = get(workspace.rowSelection);
  assert.equal(get(workspace.selectedCount), 1_999_999);
  assert.deepEqual([...partial.ids], [4_000_000]);
  assert.ok(!isRowSelected(partial, 4_000_000));
  assert.ok(isRowSelected(partial, 1));
  workspace.syncSelectionScope("a", "filtered");
  assert.equal(get(workspace.selectedCount), 1_999_999);
  workspace.selectAllRows(true);
  assert.equal(get(workspace.selectedCount), 2_000_000);
  workspace.selectAllRows(false);
  assert.equal(get(workspace.selectedCount), 0);
  assert.ok(!isRowSelected(get(workspace.rowSelection), 1));
  workspace.selectAllRows(true);
  workspace.syncSelectionScope("a", "new filter");
  assert.equal(get(workspace.selectedCount), 0);
  workspace.toggleRowSelection(3);
  workspace.syncSelectionScope("b", "new filter");
  assert.equal(get(workspace.selectedCount), 0);
  workspace.dispose();
});

test("selecting every result except specific rows freezes exclusions only for the selected scope", () => {
  const all = { ids: new Set<number>(), all: { total: 2, token: "original" } };
  const partial = toggleRowId(all, 90);
  assert.deepEqual(selectionTarget("selected", all), { scope: "filtered", expectedResultToken: "original" });
  for (const scope of ["selected", "selection"] as const) {
    assert.deepEqual(selectionTarget(scope, partial), {
      scope: "filteredExcept", rowIndices: [90], expectedResultToken: "original",
    });
  }
  assert.deepEqual(selectionTarget("filtered", partial, "current"), { scope: "filtered", expectedResultToken: "current" });
  assert.deepEqual(selectionTarget("all", partial), { scope: "all" });
  assert.deepEqual(toggleRowId(partial, 33), emptySelection());
});
