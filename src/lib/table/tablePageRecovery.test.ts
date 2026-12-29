import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const tableSetup = String.raw`
  // Run the real reactive component/controller/query with no-op DOM rendering.
import { get } from 'svelte/store';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
import { createWorkspaceQuery } from './src/lib/workspace/query.ts';
import { maxScrollTop } from './src/lib/table/virtualScroll.ts';
import { estimatePageBytes, PAGE_CACHE_MAX_BYTES } from './src/lib/table/pageCache.ts';
import { normalizeRow } from './src/lib/table/state.ts';
globalThis.document={dispatchEvent:()=>true,activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.HTMLElement=class {};globalThis.Element=class {};
const Table=await compileHeadless('table/DataTable');
const settle=async()=>{for(let step=0;step<24;step++){await Promise.resolve();await tick();}};`;

test('the actual table waits for the first result and reloads unblocked visible pages once', () => runSvelteTest(tableSetup + String.raw`
{
 const offsets=[];let revision=0;let release;const held=new Promise(resolve=>{release=resolve;});
 const row=id=>({row_index:id,cells:{c1:{kind:'string',text:String(id)}},flag:'',memo:revision?'reviewed externally':'',tags:[],bookmarked:false});
 const records=offset=>Array.from({length:Math.min(250,276-offset)},(_,i)=>row(offset+i));
 const filters=search=>({search,searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null});
 const api={cancelRequest:async()=>0,queryProjectRows:async args=>{
  offsets.push(args.offset);if(args.offset===0)await held;
  return {offset:args.offset,rows:records(args.offset),total_rows:276,total_filtered_rows:276,annotated_total:0,annotated_filtered:0,annotation_revision:revision};
 }};
 const workspace=createWorkspaceController();globalThis.__workspace=workspace;
 workspace.projectDetail.set({project:{meta:{id:'bootstrap',total_records:276}},columns:['c1'],column_max_chars:{c1:4},column_kinds:{c1:'string'},iocs:[],});
 workspace.currentProjectId.set('bootstrap');workspace.backend.set(api);workspace.viewportHeight.set(800);
 const queries=createWorkspaceQuery(workspace,{backend:api,isReady:()=>true,restoreViewport:async()=>{},summary(){},notify(){}});
 queries.initialize(filters(''));workspace.totalFilteredRows.set(276);workspace.appliedResultStatus.set('ready');
 workspace.registerLoadedPage(0,0,records(0).map(normalizeRow));workspace.registerLoadedPage(1,250,records(250).map(normalizeRow));
 const table=await mountHeadless(Table,{ensureRangeLoaded:queries.ensureRangeLoaded});
 const applying=queries.applyFilters(filters('keep'),true,true);await settle();
 assert.deepEqual(offsets,[0],'only the explicit first request may run while the new result count is unknown');
 assert.equal(get(workspace.appliedResultStatus),'pending');assert.equal(table.$capture_state().rowSlots.length,0,'a held first response must not publish placeholder rows');
 release();await applying;await settle();
 assert.equal(get(workspace.appliedResultStatus),'ready');assert.deepEqual(offsets,[0,250],'normal visible-range prefetch resumes after the first result');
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
 const columns = Array.from({length: 140}, (_, index) => 'c' + index);
 const cell = { kind: 'string', text: 'x'.repeat(256), length: 318, truncated: true };
 let release;
 const gate = new Promise(resolve => { release = resolve; });
 const calls = [];
 const api = { cancelRequest: async () => 0, queryProjectRows: async args => {
   calls.push(args);
   if (calls.length === 1) await gate;
   const cells = Object.fromEntries(args.pageColumns.map(column => [column, cell]));
   const rows = Array.from({length: Math.min(args.limit,250-args.offset)}, (_, i) => ({
     row_index: args.offset + i + 100, cells, flag: 'critical', memo: '', tags: [], bookmarked: false
   }));
   return {rows, offset: args.offset, total_rows: 500, total_filtered_rows: 250,
     annotated_total: 250, annotated_filtered: 250, annotation_revision: 1};
 }};
 const workspace = createWorkspaceController();
 globalThis.__workspace = workspace;
 workspace.projectDetail.set({project: {meta: {id: 'wide', total_records: 500}}, columns,
   column_kinds: {}, column_max_chars: Object.fromEntries(columns.map(id=>[id,318])), iocs: []});
 workspace.currentProjectId.set('wide');
 workspace.backend.set(api);
 workspace.viewportHeight.set(800);
 const queries = createWorkspaceQuery(workspace, {backend: api, isReady: () => true, restoreViewport: async () => {},
   summary() {}, notify() {}});
 queries.initialize({search: 'needle', searchColumns: [], flagFilter: 'critical', bookmarkedOnly: false, condition: null});
 workspace.rowSelection.set({ids:new Set([101])});
 const table = await mountHeadless(Table, {ensureRangeLoaded: queries.ensureRangeLoaded});
 const firstPage = queries.requestPage(0);
 await settle();
 const size = get(workspace.pageSize);
 assert.ok(size > 1 && size < 250);
 if (hideWhileReading) workspace.hiddenColumns.set(new Set(columns.slice(1)));
 release(); await firstPage; await settle();
 const first = table.$capture_state().virtualRows[0].row;
 assert.equal(first.row_index,100);
 assert.equal(Object.keys(first.cells).length,hideWhileReading ? 1 : 140);
 for (const target of [size-1,size,125,249,0]) {
   workspace.scrollTop.set(Math.min(target*get(workspace.rowHeight),maxScrollTop(250,800,get(workspace.rowHeight))));
   await settle();
   const visible = table.$capture_state().virtualRows;
   assert.ok(visible.some(item=>item.position===target));
   assert.ok(visible.every(item=>item.row?.row_index===100+item.position));
   assert.ok(estimatePageBytes([...get(workspace.rowsCache).values()])<=PAGE_CACHE_MAX_BYTES);
 }
 assert.equal(get(workspace.largePages).size, 0);
 assert.deepEqual([...get(workspace.rowSelection).ids], [101]);
 assert.ok(calls.every(args => args.search === 'needle' && args.flagFilter === 'critical' && args.offset%size===0));
 if (hideWhileReading) {
   assert.deepEqual(calls.map(({offset,limit})=>[offset,limit]), [[0,size],[size,250-size]]);
   assert.deepEqual(calls[1].pageColumns, [columns[0]]);
 } else assert.ok(calls.every(args => args.limit===size));
 const reads=calls.length;await settle();assert.equal(calls.length,reads);
 table.$destroy(); workspace.dispose();
}
for(const succeeds of [false,true]){
 const offsets=[];let finish;const pending=new Promise((resolve,reject)=>{finish=()=>succeeds?resolve({entry:note,revision:1,flaggedRecords:0}):reject(Error('disk full'));});
 const row=id=>({row_index:id,cells:{c1:{kind:'string',text:String(id)}},flag:'',memo:'',tags:[],bookmarked:false});
 const records=[row(250)];
 const note={flag:'',memo:'n'.repeat(PAGE_CACHE_MAX_BYTES),tags:[],bookmarked:false};
 const api={updateFlag:()=>pending,cancelRequest:async()=>0,queryProjectRows:async args=>{
  offsets.push(args.offset);return {offset:args.offset,rows:args.offset===250?records.map((r,i)=>i===0&&succeeds?{...r,...note}:r):[row(0)],
   total_rows:251,total_filtered_rows:251,annotated_total:0,annotated_filtered:0,annotation_revision:succeeds?1:0};
 }};
 const workspace=createWorkspaceController();globalThis.__workspace=workspace;
 workspace.projectDetail.set({project:{meta:{id:'case',total_records:276}},columns:['c1'],column_max_chars:{c1:4},column_kinds:{c1:'string'},iocs:[],});
 workspace.currentProjectId.set('case');workspace.backend.set(api);
 const queries=createWorkspaceQuery(workspace,{backend:api,isReady:()=>true,restoreViewport:async()=>{},summary(){},notify(){}});
 queries.initialize({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null});
 workspace.appliedResultStatus.set('ready');workspace.totalFilteredRows.set(251);
 const height=get(workspace.rowHeight);workspace.viewportHeight.set(height);workspace.scrollTop.set(maxScrollTop(251,height,height));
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
`));

test('horizontal paging preserves all visible rows and retries viewport overflow after scrolling', () => runSvelteTest(tableSetup + String.raw`
{
 const columns=Array.from({length:2048},(_,i)=>'c'+i);
 const value=(id,column)=>(id+' '+column).padEnd(256,'!');
 const calls=[];
 let release;
 const held=new Promise(resolve=>{release=resolve;});
 const api={queryProjectRows:async args=>{
   calls.push(args);
   if (calls.length===2) await held;
   const rows=Array.from({length:Math.min(args.limit,30-args.offset)},(_,i)=>{
     const id=29-args.offset-i;
     return {row_index:id,cells:Object.fromEntries(args.pageColumns.map(column=>[column,
       {kind:'string',text:value(id,column),length:256,truncated:false}])),flag:'',memo:'',tags:[],bookmarked:false};
   });
   return {rows,offset:args.offset,total_rows:30,total_filtered_rows:30,annotated_total:0,annotated_filtered:0,annotation_revision:1};
 }};
 const workspace=createWorkspaceController();globalThis.__workspace=workspace;
 workspace.projectDetail.set({project:{meta:{id:'dense',total_records:30}},columns,column_kinds:{},
   column_max_chars:Object.fromEntries(columns.map(id=>[id,256])),iocs:[]});
 workspace.currentProjectId.set('dense');workspace.backend.set(api);
 workspace.viewportHeight.set(640);workspace.tableWidth.set(1200);
 const queries=createWorkspaceQuery(workspace,{backend:api,isReady:()=>true,restoreViewport:async()=>{},
   summary(){},notify:assert.fail});
 queries.initialize({search:'!',searchColumns:['c999'],flagFilter:'all',bookmarkedOnly:false,condition:null});
 const table=await mountHeadless(Table,{ensureRangeLoaded:queries.ensureRangeLoaded});
 const state=()=>table.$capture_state();
 const check=async()=>{
   await settle();
   assert.equal(get(workspace.pendingPageCount),0);
   assert.ok(estimatePageBytes([...get(workspace.rowsCache).values()])<=PAGE_CACHE_MAX_BYTES);
   assert.ok(state().virtualRows.length>=20);
   for(const {row,position} of state().virtualRows){
     assert.equal(row?.row_index,29-position);
     for(const {id} of state().renderedColumns) assert.equal(row.displayCache[id],value(29-position,id));
   }
 };
 await queries.requestPage(0);await check();
 workspace.toggleRowSelection(0);
 workspace.scrollTop.set(maxScrollTop(30,640,get(workspace.rowHeight)));
 const initialColumns=state().renderedColumns;
 const initialPage=get(workspace.pageColumns);
 workspace.scrollLeft.set(800);await check();
 assert.notEqual(state().renderedColumns,initialColumns);
 assert.equal(get(workspace.pageColumns),initialPage,'panning within a block preserves the page projection');
 assert.equal(calls.length,1,'small scrolls reuse the page');
 table.$inject_state({focusedColumnId:'c10'});
 workspace.scrollLeft.set(80*250);await settle();
 assert.equal(calls.length,2);
 assert.equal(state().virtualRows.at(-1).row.displayCache.c10,value(0,'c10'));
 workspace.scrollLeft.set(state().horizontalMaximum);await settle();
 release();await check();
 const last=state().virtualRows.at(-1).row;
 for(const column of ['c0','c10','c2047']) assert.equal(last.displayCache[column],value(0,column));
 assert.equal(last.cells.c250,undefined,'the abandoned projection cannot replace the last window');
 assert.equal(get(workspace.visibleColumns).length,2048,'the export projection is independent');
 assert.deepEqual([...get(workspace.rowSelection).ids],[0]);
 assert.ok(calls.every(args=>args.pageColumns.length<columns.length&&args.searchColumns[0]==='c999'));
 workspace.hiddenColumns.set(new Set(columns.filter(id=>id!=='c999')));await check();
 assert.equal(state().virtualRows.at(-1).row.displayCache.c999,value(0,'c999'));
 workspace.hiddenColumns.set(new Set());await check();
 const count=calls.length;
 await settle();assert.equal(calls.length,count);
 table.$destroy();workspace.dispose();
}
{
 const workspace=createWorkspaceController();globalThis.__workspace=workspace;
 const memo='n'.repeat(PAGE_CACHE_MAX_BYTES/4);
 let reads=0;
 const api={queryProjectRows:async ({offset,limit})=>{
   reads++;
   const rows=Array.from({length:Math.min(limit,5-offset)},(_,i)=>({
     row_index:offset+i,cells:{},flag:'',memo,tags:[],bookmarked:false
   }));
   return {rows,offset,total_rows:5,total_filtered_rows:5,annotated_total:0,annotated_filtered:0,annotation_revision:1};
 }};
 workspace.projectDetail.set({project:{meta:{id:'notes',total_records:5}},columns:[],column_kinds:{},column_max_chars:{},iocs:[]});
 workspace.currentProjectId.set('notes');workspace.backend.set(api);
 const height=get(workspace.rowHeight);
 workspace.viewportHeight.set(5*height);
 const queries=createWorkspaceQuery(workspace,{backend:api,isReady:()=>true,restoreViewport:async()=>{},
   summary(){},notify:assert.fail});
 queries.initialize({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null});
 const table=await mountHeadless(Table,{ensureRangeLoaded:queries.ensureRangeLoaded});
 await queries.requestPage(0);await settle();
 assert.deepEqual([...get(workspace.overflowPages)],[3,4],'only visibly evicted pages show a cache notice');
 assert.equal(get(workspace.largePages).size,0,'each page alone fits');
 const idle=reads;await settle();assert.equal(reads,idle);
 workspace.viewportHeight.set(2*height);
 workspace.scrollTop.set(3*height);await settle();
 assert.deepEqual(table.$capture_state().virtualRows.slice(3).map(item=>item.row?.row_index),[3,4]);
 assert.equal(get(workspace.overflowPages).size,0);
 table.$destroy();workspace.dispose();
}
`));

test('a failed new query clears the previous spacer and placeholder rows from the table', () => runSvelteTest(tableSetup + String.raw`
{
 const calls = [];
 const api = { cancelRequest: async () => 0, queryProjectRows: async args => {
   calls.push(args);
   if (calls.length === 1) {
     const rows = Array.from({length: 21}, (_, index) => ({ row_index: index,
       cells: {c1: {kind: 'string', text: String(index), truncated: false, length: String(index).length}},
       flag: '', memo: '', tags: [], bookmarked: false }));
     return { offset: args.offset, rows, total_rows: 276, total_filtered_rows: 21,
       annotated_total: 0, annotated_filtered: 0, annotation_revision: 0 };
   }
   throw new Error('Invalid search expression.');
 }};
 const workspace = createWorkspaceController(); globalThis.__workspace = workspace;
 workspace.projectDetail.set({project: {meta: {id: 'failed-scope', total_records: 276}}, columns: ['c1'],
   column_max_chars: {c1: 4}, column_kinds: {c1: 'string'}, iocs: []});
 workspace.currentProjectId.set('failed-scope'); workspace.backend.set(api); workspace.viewportHeight.set(800);
 const filters = search => ({search, searchColumns: [], flagFilter: 'all', bookmarkedOnly: false, condition: null});
 const queries = createWorkspaceQuery(workspace, {backend: api, isReady: () => true,
   restoreViewport: async () => {}, summary() {}, notify() {}});
 queries.initialize(filters(''));
 const initial = queries.requestPage(0); await settle(); await initial;
 assert.equal(get(workspace.totalFilteredRows), 21);
 assert.equal(get(workspace.appliedResultStatus), 'ready');
 workspace.selectAllRows(true);
 const table = await mountHeadless(Table, {ensureRangeLoaded: queries.ensureRangeLoaded});
 await settle();
 let state = table.$capture_state();
 assert.equal(state.totalHeight, 21 * get(workspace.rowHeight));
 assert.equal(state.$selectedCount, 21);
 const changed = queries.applyFilters(filters('bad'), true, true); await settle();
 assert.equal(get(workspace.totalFilteredRows), 0, 'the old count is dropped before the new result is known');
 state = table.$capture_state();
 assert.equal(state.totalHeight, 0, 'no old-count spacer remains while the new query is pending');
 assert.equal(state.virtualRows.length, 0);
 assert.equal(state.rowSlots.length, 0);
 await changed;
 assert.equal(get(workspace.totalFilteredRows), 0, 'a failed new query keeps no old spacer count');
 assert.equal(get(workspace.queryError)?.message, 'Invalid search expression.');
 state = table.$capture_state();
 assert.equal(state.totalHeight, 0); assert.equal(state.rowSlots.length, 0);
 table.$destroy(); workspace.dispose();
}
`));
