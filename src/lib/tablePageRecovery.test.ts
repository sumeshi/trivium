import { test } from 'node:test';
import { runSvelteTest } from '../../tests/ui/headlessSvelte.ts';

test('the actual table waits for the first result and reloads unblocked visible pages once', () => runSvelteTest(String.raw`
  // Run the real reactive component/controller/query with no-op DOM rendering.
import { get } from 'svelte/store';
import { createWorkspaceController } from './src/lib/workspaceController.ts';
import { createWorkspaceQuery } from './src/lib/workspaceQuery.ts';
import { maxScrollTop } from './src/lib/virtualScroll.ts';
import { normalizeRow } from './src/lib/components/project_view/state.ts';
globalThis.document={dispatchEvent:()=>true,activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.HTMLElement=class {};globalThis.Element=class {};
const Table=await compileHeadless('DataTable');
const settle=async()=>{for(let step=0;step<24;step++){await Promise.resolve();await tick();}};
{
 const offsets=[];let revision=0;let release;const held=new Promise(resolve=>{release=resolve;});
 const row=id=>({row_index:id,cells:{c1:{kind:'string',text:String(id)}},flag:'',memo:revision?'reviewed externally':'',tags:[],bookmarked:false});
 const records=offset=>Array.from({length:Math.min(250,276-offset)},(_,i)=>row(offset+i));
 const filters=search=>({search,searchColumns:[],flag:'all',bookmarkedOnly:false,condition:null});
 const api={cancelRequest:async()=>0,queryProjectRows:async args=>{
  offsets.push(args.offset);if(args.offset===0)await held;
  return {offset:args.offset,rows:records(args.offset),total_rows:276,total_filtered_rows:276,annotated_total:0,annotated_filtered:0,annotation_revision:revision};
 }};
 const workspace=createWorkspaceController();globalThis.__workspace=workspace;
 workspace.projectDetail.set({project:{meta:{id:'bootstrap',total_records:276}},columns:['c1'],columns_meta:[],column_max_chars:{c1:4},column_kinds:{c1:'string'},iocs:[],hidden_columns:[],});
 workspace.currentProjectId.set('bootstrap');workspace.backend.set(api);workspace.viewportHeight.set(800);
 const queries=createWorkspaceQuery(workspace,{backend:api,isReady:()=>true,restoreViewport:async()=>{},scopeChanged(){},summary(){},notify(){}});
 queries.initialize(filters(''));workspace.totalFilteredRows.set(276);workspace.queryCountKnown.set(true);
 workspace.registerLoadedPage(0,0,records(0).map(normalizeRow));workspace.registerLoadedPage(1,250,records(250).map(normalizeRow));
 const table=await mountHeadless(Table,{ensureRangeLoaded:queries.ensureRangeLoaded});
 const applying=queries.applyFilters(filters('keep'),true,true);await settle();
 assert.deepEqual(offsets,[0],'only the explicit first request may run while the new result count is unknown');
 assert.equal(get(workspace.queryCountKnown),false);assert.equal(table.$capture_state().rowSlots.length,0,'a held first response must not publish placeholder rows');
 release();await applying;await settle();
 assert.equal(get(workspace.queryCountKnown),true);assert.deepEqual(offsets,[0,250],'normal visible-range prefetch resumes after the first result');
 // A prefetched page observes a change on disk while page zero stays on screen.
 revision=1;
 await queries.requestPage(1,true);await settle();
 assert.deepEqual(offsets,[0,250,250,0],'the visible page reloads without scrolling');
 const first=table.$capture_state().virtualRows.find(item=>item.position===0);
 assert.equal(first.row.memo,'reviewed externally');
 assert.equal(get(workspace.scrollTop),0);
 table.$destroy();workspace.dispose();
}
for (const hideWhileReading of [false, true]) {
 const columns = Array.from({length: 150}, (_, index) => 'c' + index);
 const cell = { kind: 'string', text: 'x'.repeat(256), length: 256, truncated: false };
 let release;
 const gate = new Promise(resolve => { release = resolve; });
 const calls = [];
 const api = { cancelRequest: async () => 0, queryProjectRows: async args => {
   calls.push(args);
   if (calls.length === 1) await gate;
   const cells = Object.fromEntries(args.pageColumns.map(column => [column, cell]));
   const rows = Array.from({length: 250}, (_, i) => ({
     row_index: i + 100, cells, flag: 'critical', memo: '', tags: [], bookmarked: false
   }));
   return {rows, offset: 0, total_rows: 500, total_filtered_rows: 250,
     annotated_total: 250, annotated_filtered: 250, annotation_revision: 1};
 }};
 const workspace = createWorkspaceController();
 globalThis.__workspace = workspace;
 workspace.projectDetail.set({project: {meta: {id: 'wide', total_records: 500}}, columns, columns_meta: [],
   column_kinds: {}, column_max_chars: {}, hidden_columns: [], iocs: []});
 workspace.currentProjectId.set('wide');
 workspace.backend.set(api);
 workspace.viewportHeight.set(800);
 const queries = createWorkspaceQuery(workspace, {backend: api, isReady: () => true, restoreViewport: async () => {},
   scopeChanged() {}, summary() {}, notify() {}});
 queries.initialize({search: 'needle', searchColumns: [], flag: 'critical', bookmarkedOnly: false, condition: null});
 workspace.toggleRowSelection(101);
 const table = await mountHeadless(Table, {ensureRangeLoaded: queries.ensureRangeLoaded});
 const firstPage = queries.requestPage(0);
 await settle();
 if (!hideWhileReading) {
   release(); await firstPage; await settle();
   assert.deepEqual([...get(workspace.largePages)], [0]);
   assert.equal(calls.length, 1, 'a truly oversized page does not retry itself');
 }
 workspace.hiddenColumns.set(new Set(columns.slice(1)));
 release(); await firstPage; await settle();
 assert.equal(get(workspace.largePages).size, 0, 'the smaller projection now fits');
 assert.equal(get(workspace.rowsCache).size, 250);
 assert.equal(table.$capture_state().virtualRows[0].row.row_index, 100);
 assert.deepEqual(Object.keys(get(workspace.rowsCache).get(100).cells), ['c0']);
 assert.deepEqual([...get(workspace.selectedRowIds)], [101]);
 assert.ok(calls.every(args => args.search === 'needle' && args.flagFilter === 'critical'));
 assert.equal(calls.length, hideWhileReading ? 1 : 2);
 table.$destroy(); workspace.dispose();
}
for(const succeeds of [false,true]){
 const offsets=[];let finish;const pending=new Promise((resolve,reject)=>{finish=()=>succeeds?resolve({entry:note,revision:1,flaggedRecords:0}):reject(Error('disk full'));});
 const row=id=>({row_index:id,cells:{c1:{kind:'string',text:String(id)}},flag:'',memo:'',tags:[],bookmarked:false});
 const cells=Object.fromEntries(Array.from({length:1259},(_,i)=>['c'+i,{kind:'string',text:'x'.repeat(256),truncated:false}]));
 const records=Array.from({length:26},(_,i)=>({...row(250+i),cells}));
 const note={flag:'',memo:'n'.repeat(10*1024),tags:[],bookmarked:false};
 const api={updateFlag:()=>pending,cancelRequest:async()=>0,queryProjectRows:async args=>{
  offsets.push(args.offset);return {offset:args.offset,rows:args.offset===250?records.map((r,i)=>i===0&&succeeds?{...r,...note}:r):[row(0)],
   total_rows:276,total_filtered_rows:276,annotated_total:0,annotated_filtered:0,annotation_revision:succeeds?1:0};
 }};
 const workspace=createWorkspaceController();globalThis.__workspace=workspace;
 workspace.projectDetail.set({project:{meta:{id:'case',total_records:276}},columns:['c1'],columns_meta:[],column_max_chars:{c1:4},column_kinds:{c1:'string'},iocs:[],hidden_columns:[],});
 workspace.currentProjectId.set('case');workspace.backend.set(api);
 const queries=createWorkspaceQuery(workspace,{backend:api,isReady:()=>true,restoreViewport:async()=>{},scopeChanged(){},summary(){},notify(){}});
 queries.initialize({search:'',searchColumns:[],flag:'all',bookmarkedOnly:false,condition:null});
 workspace.queryCountKnown.set(true);workspace.totalFilteredRows.set(276);
 const height=get(workspace.rowHeight);workspace.viewportHeight.set(25*height);workspace.scrollTop.set(maxScrollTop(276,25*height,height));
 const cached=records.map(normalizeRow);workspace.registerLoadedPage(0,0,[normalizeRow(row(0))]);workspace.registerLoadedPage(1,250,cached);
 const table=await mountHeadless(Table,{ensureRangeLoaded:queries.ensureRangeLoaded});
 const saving=workspace.saveAnnotation('case',cached[0],{memo:note.memo}).catch(()=>false);
 workspace.viewportHeight.set(28*height);await settle();
 assert.equal(workspace.currentVisiblePage(),0);assert.deepEqual(offsets,[]);
 finish();await saving;await settle();
 assert.deepEqual(offsets.slice().sort((a,b)=>a-b),[0,250],'a settled edit must reload both currently visible pages');
 assert.equal(get(workspace.largePages).has(1),succeeds);
 assert.equal(get(workspace.rowsCache).has(250),!succeeds);
 const slots=table.$capture_state().virtualRows.filter(item=>item.position>=250);
 assert.ok(slots.length>0,'the adjacent page remains inside the rendered range');
 assert.ok(succeeds||slots.every(item=>item.row),'a recovered page must not remain blank/loading');
 await settle();assert.equal(offsets.length,2,'a genuinely oversized stored page remains blocked without repeated reads');
 table.$destroy();workspace.dispose();
}
`, 15_000));
