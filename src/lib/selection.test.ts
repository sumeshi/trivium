import assert from "node:assert/strict";
import { test } from "node:test";
import { runSvelteTest } from "../../tests/ui/headlessSvelte.ts";

import {
  headerSelectionState,
  selectionAfterScopeChange,
  setRowsSelected,
  toggleRowId,
} from "./selection.ts";
import type { SelectionScope } from "./selection.ts";

const scope: SelectionScope = {
  projectId: "project-a",
  specSignature: "search::all::false::::asc::null",
};

test("toggle adds and removes only the addressed row id", () => {
  const first = toggleRowId(new Set(), 7);
  assert.deepEqual([...first], [7]);
  const second = toggleRowId(first, 9);
  assert.deepEqual([...second], [7, 9]);
  const third = toggleRowId(second, 7);
  assert.deepEqual([...third], [9]);
});

test("selecting visible rows preserves selections outside the viewport", () => {
  const selected = new Set([1, 4]);
  const next = setRowsSelected(selected, [4, 8, 9], true);
  assert.deepEqual([...next].sort((a, b) => a - b), [1, 4, 8, 9]);

  const cleared = setRowsSelected(next, [4, 8], false);
  assert.deepEqual([...cleared].sort((a, b) => a - b), [1, 9]);
});

test("scope changes clear selection while page moves keep it", () => {
  const selected = new Set([3, 12, 41]);

  const same = selectionAfterScopeChange(selected, scope, { ...scope });
  assert.deepEqual([...same].sort((a, b) => a - b), [3, 12, 41]);

  const otherSpec = selectionAfterScopeChange(selected, scope, {
    ...scope,
    specSignature: `${scope.specSignature}-sorted`,
  });
  assert.equal(otherSpec.size, 0);

  const otherProject = selectionAfterScopeChange(selected, scope, {
    projectId: "project-b",
    specSignature: scope.specSignature,
  });
  assert.equal(otherProject.size, 0);

  const firstScope = selectionAfterScopeChange(selected, null, scope);
  assert.equal(firstScope.size, 0);
});

test("header state distinguishes none, some, and all visible rows", () => {
  const visible = [2, 5, 6];
  assert.equal(headerSelectionState(visible, new Set()), "none");
  assert.equal(headerSelectionState(visible, new Set([2])), "some");
  assert.equal(headerSelectionState(visible, new Set([5, 6])), "some");
  assert.equal(headerSelectionState(visible, new Set([2, 5, 6])), "all");
  // Off-screen selections do not make the header look "all".
  assert.equal(headerSelectionState(visible, new Set([2, 5, 6, 99])), "all");
  assert.equal(headerSelectionState([], new Set([1])), "none");
});

test("the table header selects only rows intersecting the viewport in result order", () => runSvelteTest(String.raw`
import { get } from 'svelte/store';
import { createWorkspaceController } from './src/lib/workspaceController.ts';
import { normalizeRow } from './src/lib/components/project_view/state.ts';
globalThis.document={dispatchEvent(){},activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.HTMLElement=class {};
const workspace=createWorkspaceController();
globalThis.__workspace=workspace;
workspace.totalRows.set(100);
workspace.totalFilteredRows.set(100);
workspace.queryCountKnown.set(true);
workspace.viewportHeight.set(64);
workspace.scrollTop.set(20 * 32 + 1);
const rows=Array.from({length:100},(_,position)=>normalizeRow({
  row_index:99-position,cells:{},flag:'',memo:null,tags:[],bookmarked:false,
}));
workspace.registerLoadedPage(0,0,rows.slice(0,21),0);
workspace.toggleRowSelection(10);
const table=await mountHeadless(await compileHeadless('DataTable'));
const state=()=>table.$capture_state();
await tick();
assert.ok(state().virtualRows.length>3, 'overscan is active');
state().toggleVisibleRows();await tick();
assert.deepEqual([...get(workspace.selectedRowIds)], [10], 'a partially loaded viewport cannot be selected');
workspace.registerLoadedPage(0,0,rows.slice(0,23),0);
await tick();
state().toggleVisibleRows();await tick();
assert.deepEqual([...get(workspace.selectedRowIds)], [10,79,78,77],
  'select the two partial rows and one full row using original row ids');
workspace.scrollTop.set(21 * 32);
await tick();
assert.equal(state().headerState,'all', 'offscreen rows do not make this viewport mixed');
state().toggleVisibleRows();
assert.deepEqual([...get(workspace.selectedRowIds)], [10,79],
  'clearing the next viewport must preserve both offscreen selections');

workspace.totalRows.set(500000);
workspace.totalFilteredRows.set(500000);
workspace.viewportHeight.set(640);
workspace.registerLoadedPage(43,10750,Array.from({length:250},(_,i)=>normalizeRow({
  row_index:10750+i,cells:{},flag:'',memo:null,tags:[],bookmarked:false,
})),0);
for(const [top,first,count] of [[174936,10933,21],[174937,10934,20],[174938,10934,21]]){
  workspace.clearSelection();workspace.scrollTop.set(top);await tick();
  state().toggleVisibleRows();await tick();
  assert.deepEqual([...get(workspace.selectedRowIds)],Array.from({length:count},(_,i)=>first+i));
  assert.equal(state().headerState,'all');
}
table.$destroy();workspace.dispose();
`));
