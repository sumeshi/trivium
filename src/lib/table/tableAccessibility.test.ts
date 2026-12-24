import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('table row flags and sort headers expose their current state to assistive technology', () => runSvelteTest(String.raw`
globalThis.document={dispatchEvent:()=>true,activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.HTMLElement=class {};
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();globalThis.__workspace=workspace;
workspace.projectDetail.set({project:{meta:{id:'case',total_records:1,columns:[
 {id:'c1',label:'Time',source:'time',order:0},{id:'c2',label:'Message',source:'message',order:1},
]}},columns:['c1','c2'],column_kinds:{c1:'datetime'},column_max_chars:{},iocs:[]});
workspace.currentProjectId.set('case');
workspace.totalRows.set(1);workspace.totalFilteredRows.set(1);workspace.queryCountKnown.set(true);
workspace.columnFormats.set({c1:'+09:00'});
const Row=await compileHeadless('table/TableRow');
const row=await mountHeadless(Row,{
 projectId:'case',position:0,gridTemplate:'',frozenPan:0,lastFrozen:null,columns:[],columnCount:0,
 focusColumn(){},openCellMenu(){},columnTab(){},
 row:{row_index:0,flag:'critical',memo:'',tags:[],bookmarked:false,cells:{},displayCache:{}},
});
let state=row.$capture_state();
assert.equal(state.flagSelected('critical'),true);
assert.equal(state.flagSelected('safe'),false);
row.$set({row:{row_index:0,flag:'safe',memo:'',tags:[],bookmarked:false,cells:{},displayCache:{}}});await tick();
state=row.$capture_state();
assert.equal(state.flagSelected('safe'),true);
assert.equal(state.flagSelected('critical'),false);
row.$set({row:null});await tick();
assert.equal(row.$capture_state().flagSelected('safe'),false);
row.$destroy();

const Table=await compileHeadless('table/DataTable');
const table=await mountHeadless(Table,{saveDateTimeFormat:async()=>{}});await tick();
state=table.$capture_state();
assert.equal(state.columnSortLabel('Message',undefined,false,'asc'),'Message');
assert.equal(state.columnSortLabel('Message',undefined,true,'asc'),'Message, sorted ascending');
assert.equal(state.columnSortLabel('Message',undefined,true,'desc'),'Message, sorted descending');
assert.equal(state.columnSortLabel('Time','+09:00',true,'desc'),'Time (UTC+09:00), sorted descending');
workspace.sortKey.set('c1');workspace.sortDirection.set('asc');await tick();
assert.equal(table.$capture_state().columnSortState('c1'),'ascending');
assert.equal(table.$capture_state().columnSortState('c2'),undefined);
workspace.sortDirection.set('desc');await tick();
assert.equal(table.$capture_state().columnSortState('c1'),'descending');
table.$destroy();workspace.dispose();
`));
