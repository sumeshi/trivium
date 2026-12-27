import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('the table waits for its first result before creating evidence rows, while known results retain uncached scroll slots', () => runSvelteTest(String.raw`
globalThis.document={dispatchEvent:()=>true,activeElement:null,documentElement:{style:{setProperty(){}}}};
const {get}=await import("svelte/store");
globalThis.HTMLElement=class {};
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const {normalizeRow}=await import('./src/lib/table/state.ts');
const workspace=createWorkspaceController();
globalThis.__workspace=workspace;
workspace.projectDetail.set({project:{meta:{id:'restored-csv',total_records:5}},columns:['message','pending','blank'],column_max_chars:{},column_kinds:{message:'string'},iocs:[],});
workspace.currentProjectId.set('restored-csv');
workspace.totalRows.set(5);workspace.totalFilteredRows.set(5);workspace.viewportHeight.set(160);
workspace.appliedResultStatus.set('pending');
const Table=await compileHeadless('table/DataTable');
const table=await mountHeadless(Table);await tick();
let state=table.$capture_state();
assert.equal(state.totalHeight,160,'restoring scroll geometry does not require mounting placeholder rows');
assert.deepEqual(state.virtualRows,[],'unknown first results are not evidence rows');
assert.deepEqual(state.rowSlots,[],'loading and failed initial queries have no recycled controls');
const memo='Sender: <alice@example.org>\n"quoted"';
workspace.registerLoadedPage(0,0,[normalizeRow({row_index:0,cells:{
 message:{kind:'string',text:'source',truncated:false},blank:{kind:'string',text:'',truncated:false}},
 flag:'critical',memo,tags:['restored'],bookmarked:true})]);
await tick();
assert.deepEqual(table.$capture_state().virtualRows,[],'a received cache stays hidden until the result is ready');
workspace.appliedResultStatus.set('ready');await tick();
state=table.$capture_state();
assert.equal(state.virtualRows.length,5);
assert.equal(state.virtualRows[0].row.memo,memo);assert.equal(state.virtualRows[0].row.flag,'critical');
assert.equal(state.virtualRows[0].row.bookmarked,true);
assert.ok(state.virtualRows.slice(1).every(item=>item.row===null),'known results keep normal uncached-page slots');
const comparisons=[];
table.$on('investigate',event=>comparisons.push(event.detail.mode));
workspace.selectAllRows(true);
workspace.pendingFilters.set({ resetScroll: false });await tick();
state.compareRows();
workspace.selectAllRows(false);
workspace.toggleRowSelection(0);
assert.deepEqual(comparisons,[]);
assert.equal(table.$capture_state().$selectedCount,5);
workspace.pendingFilters.set(null);await tick();
state.compareRows();
assert.deepEqual(comparisons,['compare']);
globalThis.MouseEvent=class {};
const rightClick=Object.assign(new MouseEvent(),{
 preventDefault(){},stopPropagation(){},clientX:12,clientY:20,
 currentTarget:{getBoundingClientRect:()=>({left:12,bottom:20})},
});
state.openCellMenu(rightClick,state.virtualRows[0].row,'pending');
assert.equal(table.$capture_state().cellMenu,null,'an unfetched value cannot create an empty-string filter or IOC rule');
state.openCellMenu(rightClick,state.virtualRows[0].row,'blank');
assert.equal(table.$capture_state().cellMenu?.preview.kind,'string');
assert.equal(table.$capture_state().cellMenu?.preview.text,'','a fetched empty value still supports exact matching');
workspace.appliedResultStatus.set('unavailable');workspace.rowsCache.set(new Map());workspace.positionToRowIndex.set(new Map());
workspace.queryError.set({page:0,message:'Invalid query'});await tick();
state=table.$capture_state();
assert.equal(state.totalHeight,160);assert.deepEqual(state.virtualRows,[]);assert.deepEqual(state.rowSlots,[]);
table.$destroy();workspace.dispose();
`));

test('metadata summaries and offscreen pages preserve table geometry and unchanged row slots', () => runSvelteTest(String.raw`
globalThis.document={dispatchEvent(){},activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.HTMLElement=class {};
const {get}=await import('svelte/store');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const {normalizeRow}=await import('./src/lib/table/state.ts');
const workspace=createWorkspaceController();globalThis.__workspace=workspace;
const columns=Array.from({length:120},(_,i)=>'c'+i);
const meta={id:'stable-table',total_records:10000,flagged_records:0,
 columns:columns.map((id,order)=>({id,label:id,source:id,order}))};
let detail={project:{meta},columns,column_kinds:{c0:'string'},
 column_max_chars:{},iocs:[]};
workspace.projectDetail.set(detail);workspace.currentProjectId.set('stable-table');
workspace.columnFormatPreferences.set({c0:'+09:00'});
workspace.totalRows.set(10000);workspace.totalFilteredRows.set(10000);
workspace.viewportHeight.set(800);workspace.tableWidth.set(1200);workspace.appliedResultStatus.set('ready');
const rows=start=>Array.from({length:250},(_,i)=>normalizeRow({row_index:start+i,
 cells:{c0:{kind:'string',text:String(start+i),truncated:false}},flag:'',memo:'',tags:[],bookmarked:false}));
workspace.observeAnnotations({ revision: 0 });
workspace.registerLoadedPage(0,0,rows(0));
const Table=await compileHeadless('table/DataTable');
const table=await mountHeadless(Table);await tick();
const state=()=>table.$capture_state();
const labels=get(workspace.columnLabels),ordered=get(workspace.orderedColumns),visible=get(workspace.visibleColumns);
const geometry=state().columnLayout,rendered=state().renderedColumns,frozen=state().frozenViewport;
const formats=[];
const unsubscribe=workspace.columnFormats.subscribe(active=>formats.push(active));
detail={...detail,project:{meta:{...detail.project.meta,flagged_records:1}}};
workspace.projectDetail.set(detail);await tick();
assert.deepEqual(formats,[{}],'a count summary does not invalidate displayed formats');
assert.equal(get(workspace.columnLabels),labels);
assert.equal(get(workspace.orderedColumns),ordered);assert.equal(get(workspace.visibleColumns),visible);
assert.equal(state().columnLayout,geometry,'a count summary creates no source-column geometry');
assert.equal(state().renderedColumns,rendered);assert.equal(state().frozenViewport,frozen);
workspace.tableWidth.set(1199);await tick();
assert.equal(state().viewportWidth,'1199px');
assert.equal(state().columnLayout,geometry,'resizing the viewport preserves unchanged column geometry');
let previous=state().virtualRows,slots=state().rowSlots;
workspace.registerLoadedPage(3,750,rows(750));await tick();
assert.equal(state().virtualRows,previous,'offscreen page publication creates no virtual-row wrappers');
assert.equal(state().rowSlots,slots,'offscreen prefetch leaves every DOM slot entry intact');
workspace.updateCachedRow(0,row=>({...row,memo:'visible annotation'}));await tick();
assert.equal(state().virtualRows.filter((item,i)=>item!==previous[i]).length,1);
assert.equal(state().rowSlots.filter((entry,i)=>entry!==slots[i]).length,1);
assert.equal(state().virtualRows[0].row.memo,'visible annotation');
workspace.scrollTop.set(100*get(workspace.rowHeight));await tick();
previous=state().virtualRows;slots=state().rowSlots;
workspace.scrollTop.set(101*get(workspace.rowHeight));await tick();
assert.equal(state().virtualRows,previous);
assert.equal(state().rowSlots,slots);
assert.equal(state().windowGeometry.visibleStart,101);
workspace.scrollTop.set(104*get(workspace.rowHeight));await tick();
const retained=new Map(previous.map(item=>[item.position,item]));
const retainedSlots=new Map(slots.map(entry=>[entry.value.position,entry]));
assert.equal(state().virtualRows.filter(item=>item!==retained.get(item.position)).length,4,'only entering rows need new wrappers');
assert.equal(state().rowSlots.filter(entry=>entry!==retainedSlots.get(entry.value.position)).length,4);
workspace.scrollTop.set(230*get(workspace.rowHeight));await tick();
previous=state().virtualRows;
const pending=previous.filter(item=>item.row===null).length;assert.ok(pending>0);
workspace.registerLoadedPage(1,250,rows(250));await tick();
assert.equal(state().virtualRows.filter((item,i)=>item!==previous[i]).length,pending,'arriving evidence replaces every pending cell');
assert.ok(state().virtualRows.every(item=>item.row!==null));
detail={...detail,column_kinds:{c0:'datetime'}};
workspace.projectDetail.set(detail);await tick();
detail={...detail,column_kinds:{c0:'string'}};
workspace.projectDetail.set(detail);await tick();
unsubscribe();
assert.deepEqual(formats,[{},{c0:'+09:00'},{}],'only the datetime interpretation activates a saved offset');
assert.equal(state().columnLayout,geometry,'kind changes need no new column geometry');
workspace.columnWidths.note.set(state().annotationLayout.noteWidth+10);await tick();
assert.equal(state().columnLayout.columns[0].left,geometry.columns[0].left+10);
const renamed = detail.project.meta.columns.map(c=>c.id==='c0'?{...c,label:'Time'}:c);
detail={...detail,project:{meta:{...detail.project.meta,columns:renamed}}};
workspace.projectDetail.set(detail);await tick();
assert.equal(get(workspace.columnLabels).get('c0'),'Time','changed labels replace the display map');
assert.notEqual(get(workspace.columnLabels),labels);
detail={...detail,columns:[...columns,'added'],project:{meta:{...detail.project.meta,
 columns:[...renamed,{id:'added',label:'Added',source:'added',order:120}]}}};
workspace.projectDetail.set(detail);await tick();
assert.equal(state().columnLayout.columns.length,121);assert.equal(state().columnLayout.columns.at(-1).id,'added');
workspace.columnOrder.set(['added',...columns]);await tick();
assert.equal(state().columnLayout.columns[0].id,'added','a real order change replaces column geometry');
table.$destroy();workspace.dispose();
`));

const projectFixture = String.raw`
globalThis.window={dispatchEvent(){}};
globalThis.document={dispatchEvent(){},addEventListener(){},removeEventListener(){},activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.Element=class {};globalThis.HTMLElement=class {};
const {get}=await import('svelte/store');
const Project=await compileHeadless('ProjectView');
const settle=async()=>{for(let i=0;i<25;i++){await Promise.resolve();await tick();}};
`;

test('overlapping searches keep the measured position in compressed results', () => runSvelteTest(projectFixture + String.raw`
const count=1000000;
const detail={project:{meta:{id:'compressed',total_records:count}},columns:['c1'],
 column_kinds:{},column_max_chars:{},iocs:[]};
const first=Promise.withResolvers();
const backend={loadViewState:async()=>({status:'missing'}),cancelRequest:async()=>0,saveViewState:async()=>{},
 queryProjectRows:async({offset,search})=>{
   if(search==='a')await first.promise;
   return {rows:[],offset,total_rows:count,total_filtered_rows:count,
    annotated_total:0,annotated_filtered:0,annotation_revision:0};
 }};
const project=await mountHeadless(Project,{projectDetail:detail,backend});
await settle();
const {workspace,submitSearch}=project.$capture_state();
const body={isConnected:true,clientHeight:777,clientWidth:900,scrollLeft:0,top:79994,
 get scrollTop(){return this.top;},set scrollTop(value){this.top=Math.round(value);}};
workspace.bodyScrollEl.set(body);
workspace.viewportHeight.set(body.clientHeight);
workspace.scrollTop.set(body.scrollTop);
const before=project.snapshotSession();
workspace.search.set('a');await submitSearch();await settle();
assert.equal(get(workspace.resultStatus),'pending');
body.scrollTop=0;
assert.equal(project.snapshotSession().view.logicalRow,before.view.logicalRow);
for(const text of ['al','alp']){
  workspace.search.set(text);await submitSearch();await settle();
  assert.equal(get(workspace.appliedFilters).search,text);
  assert.equal(body.scrollTop,79994);
  assert.equal(project.snapshotSession().view.logicalRow,before.view.logicalRow);
}
first.resolve();await settle();
workspace.flagFilter.set('critical');await submitSearch();await settle();
assert.equal(body.scrollTop,0,'an explicit reset must still go to the beginning');
project.$destroy();
`));

test('restoration reads the saved page first and uses the filtered count to recover a shorter result', () => runSvelteTest(projectFixture + String.raw`
const Table=await compileHeadless('table/DataTable');
const saved={search:'login',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,
 sortKey:null,sortDirection:'asc',hiddenColumns:[],columnWidths:{},logicalRow:9999,
 condition:{type:'group',id:'root',kind:'and',collapsed:false,children:[]}};
for(const count of [1000000,350]){
 const detail={project:{meta:{id:'restore-'+count,total_records:1000000}},columns:['c1'],
  column_kinds:{},column_max_chars:{},iocs:[]};
 const requests=[];
 const backend={loadViewState:async()=>({status:'ok',state:saved}),cancelRequest:async()=>0,saveViewState:async()=>{},
  queryProjectRows:async({offset,limit})=>{
   requests.push({offset,limit});
   const rows=Array.from({length:Math.min(limit,count-offset)},(_,i)=>({
     row_index:offset+i,cells:{},flag:'',memo:'',tags:[],bookmarked:false
   }));
   return {rows,offset,total_rows:1000000,total_filtered_rows:count,annotated_total:0,annotated_filtered:0,annotation_revision:0};
  }};
 const project=await mountHeadless(Project,{projectDetail:detail,backend});
 const {workspace,ensureRangeLoaded}=project.$capture_state();
 globalThis.__workspace=workspace;
 workspace.viewportHeight.set(10*get(workspace.rowHeight));
 const table=await mountHeadless(Table,{ensureRangeLoaded});
 await settle();
 const {offset,limit}=requests[0];
 assert.ok(offset<=saved.logicalRow && saved.logicalRow<offset+limit);
 const top=Math.min(count-10,saved.logicalRow);
 assert.equal(project.snapshotSession().view.logicalRow,top);
 assert.equal(get(workspace.positionToRowIndex).get(top),top);
 table.$destroy();project.$destroy();
}
`));

test('leaving during the filter debounce saves a viewport belonging to the new result', () => runSvelteTest(projectFixture + String.raw`
for(const mode of ['tab','close','flag-then-search','reverted']){
 const writes=[];
 const detail={project:{meta:{id:'viewport-'+mode,total_records:500}},columns:['c1','c2'],
  column_kinds:{},column_max_chars:{},iocs:[]};
 const backend={loadViewState:async()=>({status:writes.length?'ok':'missing',state:writes.at(-1)??null}),cancelRequest:async()=>0,
  saveViewState:async({state})=>writes.push(state),
  queryProjectRows:async()=>({rows:[],offset:0,total_rows:500,total_filtered_rows:500,
   annotated_total:250,annotated_filtered:250,annotation_revision:0})};
 const project=await mountHeadless(Project,{projectDetail:detail,backend});
 await settle();
 const {workspace}=project.$capture_state();
 const rowHeight=get(workspace.rowHeight);
 workspace.bodyScrollEl.set({isConnected:true,scrollTop:100*rowHeight,scrollLeft:150});
 assert.equal(project.snapshotSession().view.logicalRow,100);
 workspace.toggleSort('c1');await settle();
 workspace.bodyScrollEl.set({isConnected:true,scrollTop:100*rowHeight,scrollLeft:150});
 workspace.hiddenColumns.set(new Set(['c2']));
 workspace.flagFilter.set('critical');await tick();
 if(mode==='flag-then-search'){workspace.search.set('login');await tick();}
 if(mode==='reverted'){workspace.flagFilter.set('all');await tick();}
 const top=mode==='reverted'?100:0,left=mode==='reverted'?150:0;
 const snapshot=project.snapshotSession();
 assert.equal(snapshot.view.logicalRow,top,mode+' saved a row from the outgoing result');
 assert.equal(snapshot.scrollLeft,left,mode+' retained an outgoing horizontal position');
 assert.equal(snapshot.history.entries[snapshot.history.index].offset,top);
 if(mode==='close'){project.pauseForClose();await project.flushForClose();}
 project.$destroy();await settle();
 assert.equal(writes.at(-1).logicalRow,top,'disk and tab snapshot agree');
 assert.equal(writes.at(-1).flagFilter,mode==='reverted'?'all':'critical');
 assert.deepEqual(writes.at(-1).hiddenColumns,['c2']);
 assert.equal(writes.at(-1).sortKey,'c1');
 const reopened=await mountHeadless(Project,{projectDetail:detail,backend,session:mode==='tab'?snapshot:null});
 await settle();
 const restored=reopened.snapshotSession();
 assert.equal(restored.view.logicalRow,top);
 assert.equal(restored.view.flagFilter,snapshot.view.flagFilter);
 assert.deepEqual(restored.view.hiddenColumns,['c2']);
 assert.equal(restored.view.sortKey,'c1');
 reopened.$destroy();await settle();
}
`));

test('unmatched group ownership keeps the saved rules editable and sorting applies edits once', () => runSvelteTest(projectFixture + String.raw`
const timers=new Map();let nextTimer=0;
globalThis.setTimeout=(callback,delay)=>{const id=++nextTimer;timers.set(id,{callback,delay});return id;};
globalThis.clearTimeout=id=>timers.delete(id);
const rules=[
 {type:'condition',id:'edited',column:'c1',op:'eq',value:'edited',exact:true,negated:false},
];
const state={search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,
 sortKey:null,sortDirection:'asc',hiddenColumns:[],columnWidths:{},logicalRow:0,
 condition:{type:'group',id:'root',kind:'and',collapsed:false,children:rules},
 groupPanel:{open:true,columns:['c1'],granularities:{},sortBy:'name',sortDirection:'asc',
  filter:{ids:rules.map(rule=>rule.id),selection:{columns:['c1'],path:[{label:'',value:null,count:1,children:[]}]}}}};
const detail={project:{meta:{id:'edited-group-sort',total_records:50}},columns:['c1','c2'],
 column_kinds:{c1:'string',c2:'string'},column_max_chars:{},iocs:[]};
const requests=[];
const backend={loadViewState:async()=>({status:'ok',state}),saveViewState:async()=>{},cancelRequest:async()=>0,
 queryProjectRows:async args=>{requests.push(args);return {rows:[],offset:args.offset,total_rows:50,
  total_filtered_rows:args.condition?0:50,annotated_total:0,annotated_filtered:0,annotation_revision:0};}};
const project=await mountHeadless(Project,{projectDetail:detail,backend});
await settle();
const {workspace}=project.$capture_state();
assert.equal(get(workspace.queryError),null);
assert.equal(get(workspace.groupSelection),null);
assert.deepEqual(get(workspace.groupRuleIds),[]);
assert.equal(requests.length,1);
assert.ok(requests[0].condition);
requests.length=0;

for(const rule of rules)workspace.removeNode(rule.id);
await tick();
assert.equal([...timers.values()].filter(timer=>timer.delay===160).length,1);
workspace.toggleSort('c1');await settle();
assert.deepEqual(requests.map(({condition,sortKey,sortDirection})=>({condition,sortKey,sortDirection})),
 [{condition:null,sortKey:'c1',sortDirection:'asc'}]);
assert.equal(get(workspace.queryError),null);
assert.equal(get(workspace.totalFilteredRows),50);
assert.equal([...timers.values()].filter(timer=>timer.delay===160).length,0);
project.$destroy();
`));

test('temporary projects keep tab session snapshots without loading or saving view_state', () => runSvelteTest(projectFixture + String.raw`
const detail={project:{meta:{id:'temporary-view',total_records:2}},columns:['c1'],column_kinds:{},
 column_max_chars:{},iocs:[]};
const loads=[],writes=[];
const backend={loadViewState:async args=>{loads.push(args.projectId);return {status:'missing'};},
 saveViewState:async({projectId,state})=>{writes.push([projectId,state.search]);return 'saved';},
 cancelRequest:async()=>0,
 queryProjectRows:async args=>({rows:[],offset:0,total_rows:2,total_filtered_rows:2,
  annotated_total:0,annotated_filtered:0,annotation_revision:0})};
const snapshots=[];
const project=await mountHeadless(Project,{projectDetail:detail,backend,temporary:true,
 onSessionSnapshot:(snapshot,saving)=>snapshots.push({snapshot,saving})});
await settle();
const {workspace}=project.$capture_state();
assert.equal(loads.length,0,'a temporary project does not read view_state');
workspace.search.set('kept in memory');
await tick();
await project.saveBeforeTabClose();
assert.deepEqual(writes,[],'saving for a tab close must skip temporary view_state');
const snapshot=project.snapshotSession();
assert.ok(snapshot);
assert.equal(snapshot.writable,false);
assert.equal(snapshot.view.search,'kept in memory');
assert.equal(snapshot.canReload,false);
project.$destroy();
await settle();
assert.deepEqual(writes,[],'teardown must not write temporary view_state');
assert.ok(snapshots.length>0);
const last=snapshots.at(-1);
assert.equal(last.saving,undefined);
assert.equal(last.snapshot.view.search,'kept in memory');
const restored=await mountHeadless(Project,{projectDetail:detail,backend,temporary:true,
 session:last.snapshot});
await settle();
assert.equal(get(restored.$capture_state().workspace.search),'kept in memory',
 'switching back to a temporary tab restores its session view');
await restored.saveBeforeTabClose();
restored.$destroy();
await settle();
assert.equal(loads.length,0);
assert.deepEqual(writes,[]);
`));

test('an unchanged view preserves newer external settings across tab switches and close', () => runSvelteTest(projectFixture + String.raw`
for(const mode of ['missing','restored','clamped']){
const detail={project:{meta:{id:'external-view-'+mode,total_records:50}},columns:['c1','c2'],
 column_kinds:{},column_max_chars:{},iocs:[]};
const initial={search:'restored',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,
 sortKey:null,sortDirection:'asc',hiddenColumns:[],columnWidths:{},logicalRow:mode==='clamped'?45:0,
 condition:{type:'group',id:'root',kind:'and',collapsed:false,children:[]}};
let disk=mode==='missing'?null:initial,release;
const ready=new Promise(resolve=>{release=resolve;});
const writes=[];
const backend={loadViewState:async()=>({status:disk?'ok':'missing',state:disk}),cancelRequest:async()=>0,
 saveViewState:async({state})=>{disk=state;writes.push(state.search);},
 queryProjectRows:async()=>{await ready;return {rows:[],offset:0,total_rows:50,total_filtered_rows:50,
  annotated_total:0,annotated_filtered:0,annotation_revision:0};}};
let session;
const project=await mountHeadless(Project,{projectDetail:detail,backend,onSessionSnapshot:snapshot=>{session=snapshot;}});
await settle();
const {workspace,flushPersist}=project.$capture_state();
workspace.viewportHeight.set(10*get(workspace.rowHeight));
release();await settle();
assert.equal(project.snapshotSession().view.logicalRow,mode==='clamped'?40:0);
disk={...initial,search:'external change'};
await flushPersist(detail.project.meta.id);
await project.saveBeforeTabClose();
assert.deepEqual(writes,[]);
assert.equal(disk.search,'external change');
workspace.search.set('local');await settle();
await flushPersist(detail.project.meta.id);
disk={...disk,search:'saved externally',hiddenColumns:['c2']};
project.$destroy();await settle();
const restored=await mountHeadless(Project,{projectDetail:detail,backend,session});
await settle();
assert.equal(get(restored.$capture_state().workspace.search),'local');
await restored.saveBeforeTabClose();restored.markTabViewSaved();restored.$destroy();
assert.deepEqual(writes,['local']);
assert.equal(disk.search,'saved externally');
assert.deepEqual(disk.hiddenColumns,['c2']);
}
`));

test('visible evidence cells follow the saved view and visibility controls while view saving is pending', () => runSvelteTest(projectFixture + String.raw`
const Controls=await compileHeadless('filters/ColumnPicker');
for(const action of ['toggle','show-all','save-failure']){
 let finishSave,failSave,observeSave;
 let holdSave=false;
 const entered=new Promise(resolve=>{observeSave=resolve;});
 const saving=new Promise((resolve,reject)=>{finishSave=resolve;failSave=reject;});
 const requests=[];
 const saved={search:'',searchColumns:[],condition:{type:'group',id:'root',kind:'and',collapsed:false,children:[]},
  flagFilter:'all',bookmarkedOnly:false,hiddenColumns:['c2'],sortKey:null,sortDirection:'asc',columnWidths:{},logicalRow:0};
 const api={loadViewState:async()=>({status:'ok',state:saved}),cancelRequest:async()=>0,
  saveViewState:async ({state})=>{if(holdSave){observeSave(state);await saving;}},
  queryProjectRows:async args=>{requests.push(args);assert.ok(Array.isArray(args.pageColumns),'the page captures the requested presentation columns');
   return {offset:0,rows:[{row_index:0,
   cells:Object.fromEntries([['c1','visible'],['c2','restored source value']]
    .filter(([id])=>args.pageColumns.includes(id)).map(([id,text])=>[id,{kind:'string',text,truncated:false}])),
   flag:'',memo:'',tags:[],bookmarked:false}],total_rows:1,total_filtered_rows:1,
   annotated_total:0,annotated_filtered:0,annotation_revision:0};}};
 const detail={project:{meta:{id:'hidden-'+action,name:'source.csv',source_file_name:'source.csv',total_records:1,flagged_records:0}},
  columns:['c1','c2'],column_kinds:{c1:'string',c2:'string'},column_max_chars:{},
  iocs:[]};
 const project=await mountHeadless(Project,{projectDetail:detail,backend:api});
 await settle();
 const workspace=project.$capture_state().workspace;
 assert.equal(get(workspace.appliedResultStatus),'ready');
 assert.deepEqual(requests[0].pageColumns,['c1']);
 assert.equal(get(workspace.rowsCache).get(0).cells.c2,undefined,'the opened page was fetched while c2 was hidden');
 workspace.toggleRowSelection(0);
 globalThis.__workspace=workspace;
 const controls=await mountHeadless(Controls,{columns:detail.columns,labels:new Map(),selection:get(workspace.hiddenColumns),inverted:true});
 controls.$on('change',event=>workspace.hiddenColumns.set(event.detail));
 if(action!=='show-all') controls.$capture_state().toggleColumn('c2');
 else controls.$capture_state().setAllColumns(true);
 holdSave=true;
 const closeSave=project.saveBeforeTabClose();
 const savedView=await entered;
 await settle();
 assert.deepEqual(savedView.hiddenColumns,[]);
 assert.deepEqual(get(workspace.visibleColumns),['c1','c2']);
 assert.equal(get(workspace.rowsCache).get(0)?.displayCache.c2,'restored source value',
  action+': a visible source cell must replace the loading placeholder without another filter or tab change');
 assert.deepEqual([...get(workspace.rowSelection).ids],[0],'presentation changes keep the evidence selection');
 assert.deepEqual(requests.at(-1).pageColumns,['c1','c2']);
 if(action==='save-failure'){
  const failed=assert.rejects(closeSave,/View write failed/);
  failSave(Error('View write failed'));
  await failed;
 }else{
  finishSave();await closeSave;
 }
 holdSave=false;
 await settle();
 assert.equal(get(workspace.rowsCache).get(0)?.displayCache.c2,'restored source value','save settlement cannot replace the requested page projection');
 controls.$destroy();project.$destroy();
}
`));
