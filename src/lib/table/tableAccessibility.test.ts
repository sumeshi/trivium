import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('table row flags and sort header labels describe their current state', () => runSvelteTest(String.raw`
globalThis.document={dispatchEvent:()=>true,activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.HTMLElement=class {};
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();globalThis.__workspace=workspace;
workspace.projectDetail.set({project:{meta:{id:'case',total_records:1,columns:[
 {id:'c1',label:'Time',source:'time',order:0},{id:'c2',label:'Message',source:'message',order:1},
]}},columns:['c1','c2'],column_kinds:{c1:'datetime'},column_max_chars:{},iocs:[]});
workspace.currentProjectId.set('case');
workspace.totalRows.set(1);workspace.totalFilteredRows.set(1);workspace.appliedResultStatus.set('ready');
workspace.columnFormatPreferences.set({c1:'+09:00'});
const Row=await compileHeadless('table/TableRow');
const row=await mountHeadless(Row,{
 projectId:'case',position:0,gridTemplate:'',frozenPan:0,lastFrozen:null,columns:[],columnCount:0,
 focusColumn(){},openCellMenu(){},columnTab(){},
 row:{row_index:0,flag:'critical',memo:'',tags:[],bookmarked:false,cells:{},displayCache:{}},
});
assert.equal(row.$capture_state().selectedFlag,'critical');
row.$set({row:{row_index:0,flag:'safe',memo:'',tags:[],bookmarked:false,cells:{},displayCache:{}}});await tick();
assert.equal(row.$capture_state().selectedFlag,'safe');
row.$set({row:{row_index:1,flag:'',memo:'',tags:[],bookmarked:false,cells:{},displayCache:{}}});await tick();
assert.equal(row.$capture_state().selectedFlag,'','a reused row loses the previous flag');
row.$set({row:null});await tick();
assert.equal(row.$capture_state().selectedFlag,'');
row.$destroy();

const Table=await compileHeadless('table/DataTable');
const table=await mountHeadless(Table,{saveDateTimeFormat:async()=>{}});await tick();
const state=table.$capture_state();
assert.equal(state.columnSortLabel('Message',undefined,undefined),'Message');
assert.equal(state.columnSortLabel('Message',undefined,'asc'),'Message, sorted ascending');
assert.equal(state.columnSortLabel('Message',undefined,'desc'),'Message, sorted descending');
assert.equal(state.columnSortLabel('Message','base64-parts','asc'),'Message (Base64 in text), sorted ascending');
assert.equal(state.columnSortLabel('Time','+09:00','desc'),'Time (UTC+09:00), sorted descending');
const whole={kind:'string',text:'%41%E3%81',truncated:false};
const prefix={...whole,truncated:true};
for (const cells of [[whole,prefix],[prefix,whole]]) {
 const rows=[...cells,whole].map((c2,position)=>({position,row:{cells:{c2}}}));
 assert.deepEqual(state.decodeSamples('c2',rows,0,rows.length),cells,'a truncated escape and an identical complete value decode differently');
}
table.$destroy();workspace.dispose();
`));
