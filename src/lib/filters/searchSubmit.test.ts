import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const projectFixture = String.raw`
globalThis.window={dispatchEvent(){}};
globalThis.document={dispatchEvent(){},activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.Element=class {};globalThis.HTMLElement=class {};
const {get}=await import('svelte/store');
const Project=await compileHeadless('ProjectView');
const timers=new Map();let nextTimer=0;
globalThis.setTimeout=(callback,delay)=>{const id=++nextTimer;timers.set(id,{callback,delay});return id;};
globalThis.clearTimeout=id=>timers.delete(id);
const pendingSearch=()=>[...timers.values()].filter(timer=>timer.delay===160);
const expireSearch=(delay=160)=>{for(const [id,timer] of [...timers])if(timer.delay===delay){timers.delete(id);timer.callback();}};
const requests=[],saves=[];
const rowAt=index=>({row_index:index,cells:{},flag:'',memo:'',tags:[],bookmarked:false});
const backend={loadViewState:async()=>({status:'missing'}),saveViewState:async args=>{saves.push(args);},cancelRequest:async()=>0,
 queryProjectRows:async args=>{requests.push(args);return {offset:args.offset,rows:[],total_rows:100,total_filtered_rows:100,
  annotated_total:0,annotated_filtered:0,annotation_revision:0};}};
const detail={project:{meta:{id:'search-enter',name:'source.csv',source_file_name:'source.csv',total_records:100,flagged_records:0}},
 columns:['c1','c2'],column_kinds:{c1:'string',c2:'string'},column_max_chars:{},iocs:[]};
const project=await mountHeadless(Project,{projectDetail:detail,backend});
const settle=async()=>{for(let i=0;i<25;i++){await Promise.resolve();await tick();}};
await settle();
assert.equal(project.$capture_state().initialized,true);
const workspace=project.$capture_state().workspace;
globalThis.__workspace=workspace;
`;

test('a tab switched before the search delay supplies its latest filters to the unified timeline', () => runSvelteTest(projectFixture + String.raw`
workspace.search.set('allowed');
workspace.searchColumns.set(['c2']);
workspace.addFilterCondition('c1','eq','vpn');
await settle();
assert.equal(pendingSearch().length,1);
assert.equal(get(workspace.appliedFilters).search,'');
const snapshot=project.snapshotSession();
const {configureLog}=await import('./src/lib/analysis/logs.ts');
const log=await configureLog(backend,{id:snapshot.projectId,view:snapshot.view,
  columnsMeta:detail.columns.map(id=>({id,label:id}))},detail.column_kinds);
assert.equal(log.filters.search,'allowed');
assert.deepEqual(log.filters.searchColumns,['c2']);
assert.deepEqual(log.filters.condition,get(workspace.conditionPayload));
project.$destroy();
`));

test('source links and Go share the latest jump while filters settle, and stop on a later edit', () => runSvelteTest(projectFixture + String.raw`
const lookups=[],read=backend.queryProjectRows;
backend.queryProjectRows=async args=>({...await read(args),rows:[rowAt(args.search==='third'?7:42)]});
backend.locateProjectRow=async ({rowIndex,search})=>{
 lookups.push([rowIndex,search]);
 return {position:0,total_rows:100,total_filtered_rows:100,annotation_revision:0};
};
for(const search of ['first','second']){
 workspace.search.set(search);await settle();
 project.jumpFromLog(detail.project.meta.id,42);await settle();
 if(search==='first')workspace.search.set('replacement');
 await project.$capture_state().submitSearch();await settle();
}
assert.deepEqual(lookups,[[42,'second']]);
workspace.search.set('third');await settle();
const {jumpToEnteredRow}=project.$capture_state();
project.jumpFromLog(detail.project.meta.id,3);
jumpToEnteredRow(8);await settle();
assert.equal(lookups.length,1);
expireSearch();await settle();
assert.deepEqual(lookups,[[42,'second'],[7,'third']]);
project.$destroy();
`));

const restoreFixture = projectFixture + String.raw`
workspace.search.set('alice');
await project.$capture_state().submitSearch();
await settle();
const session=project.snapshotSession();
project.$destroy();await settle();
const read=backend.queryProjectRows;
`;

test('a source link opens once without retrying the cancelled search on a restored tab', () => runSvelteTest(restoreFixture + String.raw`
session.cancelledSearchPage=0;
requests.length=0;
backend.queryProjectRows=async args=>{
 const page=await read(args);
 if(args.limit===1)page.rows=[rowAt(args.offset)];
 return page;
};
const restored=await mountHeadless(Project,{projectDetail:detail,backend,session});
restored.jumpFromLog(session.projectId,42);
await settle();
const {workspace:active,submitSearch}=restored.$capture_state();
assert.equal(get(active.expandedCell)?.rowIndex,42);
assert.equal(get(active.queryError)?.cancelled,true);
assert.deepEqual(requests.map(r=>[r.offset,r.limit,r.search]),[[42,1,'']]);
active.expandedCell.set(null);
active.search.set('other');
await submitSearch();await settle();
assert.equal(get(active.expandedCell),null);
restored.$destroy();
`));

test('timeline and source links recheck ownership through view restoration and row lookup', () => runSvelteTest(restoreFixture + String.raw`
for(const keep of [false,true]){
 const view=await mountHeadless(Project,{projectDetail:detail,backend,session});
 let current=true;
 assert.equal(view.openTimeline(()=>current),true);
 current=keep;
 await settle();
 assert.equal(view.$capture_state().investigation?.mode,keep?'timeline':undefined);
 view.$destroy();
}
const lookup=Promise.withResolvers();
backend.locateProjectRow=()=>lookup.promise;
const view=await mountHeadless(Project,{projectDetail:detail,backend,session});
let current=true;
view.jumpFromLog(session.projectId,42,()=>current);
await settle();
const active=view.$capture_state().workspace;
assert.ok(get(active.pendingJump));
current=false;
lookup.resolve({position:null,total_rows:100,total_filtered_rows:0,annotation_revision:0});
await settle();
assert.equal(get(active.pendingJump),null);
assert.equal(requests.some(r=>r.limit===1),false,'an abandoned link cannot open a hidden row');

const reload=Promise.withResolvers();
backend.locateProjectRow=async()=>({position:42,total_rows:100,total_filtered_rows:100,annotation_revision:0,result_token:'new'});
backend.queryProjectRows=async args=>{await reload.promise;return {...await read(args),result_token:'new'};};
current=true;
view.jumpFromLog(session.projectId,42,()=>current);
await settle();
assert.equal(get(active.resultStatus),'pending');
current=false;
reload.resolve();
await settle();
assert.equal(get(active.resultToken),'new');
assert.equal(get(active.scrollTop),0,'a refreshed result cannot scroll to an abandoned source link');
assert.equal(view.snapshotSession().view.logicalRow,0);
view.$destroy();
`));

test('clearing filters during tab restore discards the saved horizontal offset', () => runSvelteTest(restoreFixture + String.raw`
session.scrollLeft=1000;
let release;
backend.queryProjectRows=async args=>{
 if(args.search)await new Promise(resolve=>{release=resolve;});
 return read(args);
};
const restored=await mountHeadless(Project,{projectDetail:detail,backend,session});
await settle();
const {workspace:active,clearAllFilters}=restored.$capture_state();
const body={isConnected:true,scrollTop:0,scrollLeft:1000,clientHeight:777,clientWidth:900};
active.bodyScrollEl.set(body);
assert.equal(restored.snapshotSession().scrollLeft,1000);
clearAllFilters();await settle();
assert.equal(body.scrollLeft,0);
release();await settle();
assert.equal(restored.snapshotSession().scrollLeft,0);
restored.$destroy();
`));

test('qualified terms ignore the picker until unscoped text or a rule needs it', () => runSvelteTest(projectFixture + String.raw`
const read=backend.queryProjectRows;
backend.queryProjectRows=async args=>({...await read(args),qualified_search:args.search==='User:alice|bob',
  matching_selected_row_ids:args.selectedRowIds});
const status=await mountHeadless(await compileHeadless('filters/FilterStatus'));
const submit=async()=>{await project.$capture_state().submitSearch();await settle();};
workspace.searchColumns.set(['c1']);
workspace.search.set('User:alice|bob');
await submit();
workspace.toggleRowSelection(7);
const scopes=[];
const stop=workspace.inputScope.subscribe(scope=>scopes.push(scope));
const reads=requests.length;
workspace.searchColumns.set(['c2']);await submit();
assert.equal(requests.length,reads);
assert.equal(get(workspace.selectedCount),1);
assert.equal(status.$capture_state().description.text,'Search: User:alice|bob');
const session=project.snapshotSession();
assert.deepEqual(scopes,[session.selectionSignature]);
assert.deepEqual(session.view.searchColumns,['c2']);
const restored=await mountHeadless(Project,{projectDetail:detail,backend,session});
await settle();
assert.deepEqual([...get(restored.$capture_state().workspace.rowSelection).ids],[7]);
restored.$destroy();
workspace.addFilterCondition('','contains','read');await settle();
assert.notEqual(scopes.at(-1),session.selectionSignature);
assert.equal(project.snapshotSession().selectionSignature,session.selectionSignature);
await submit();
assert.equal(scopes.at(-1),project.snapshotSession().selectionSignature);
stop();
assert.deepEqual(requests.at(-1).searchColumns,['c2']);
assert.match(status.$capture_state().description.text,/Search in:/);
workspace.searchColumns.set(['c1']);await submit();
assert.deepEqual(requests.at(-1).searchColumns,['c1']);
workspace.goBack();await submit();
workspace.search.set('User:alice read');await submit();
workspace.toggleRowSelection(7);
workspace.searchColumns.set(['c2']);await submit();
assert.deepEqual(requests.at(-1).searchColumns,['c2']);
assert.equal(get(workspace.selectedCount),0);
status.$destroy();project.$destroy();
`));

test('equivalent flags and clearing inactive inputs preserve the current result and viewport', () => runSvelteTest(projectFixture + String.raw`
const select=async flags=>{workspace.flagFilter.set(flags);await tick();expireSearch();await settle();};
const {clearAllFilters}=project.$capture_state();
const body={isConnected:true,scrollTop:23*get(workspace.rowHeight),scrollLeft:120,clientHeight:400,clientWidth:900};
workspace.bodyScrollEl.set(body);
workspace.toggleRowSelection(7);
const reads=requests.length;
for(const flags of ['safe|suspicious|critical|none','all']){
 await select(flags);
 const {view,rowSelection}=project.snapshotSession();
 assert.equal(view.flagFilter,flags);
 assert.equal(view.logicalRow,23);
 assert.deepEqual([...rowSelection.ids],[7]);
 assert.equal(requests.length,reads);
}
workspace.searchColumns.set(['c2']);
workspace.addCondition('root','c1');
workspace.search.set(' ');
await settle();
clearAllFilters();await settle();
assert.equal(get(workspace.search),'');
assert.deepEqual(get(workspace.searchColumns),[]);
assert.equal(get(workspace.conditionTree).children.length,0);
assert.equal(requests.length,reads);
assert.equal(get(workspace.selectedCount),1);
assert.equal(project.snapshotSession().view.logicalRow,23);
assert.equal(body.scrollLeft,120);
await select('safe');
assert.equal(requests.length,reads+1);
assert.equal(get(workspace.selectedCount),0);
assert.equal(body.scrollTop,0);
assert.equal(body.scrollLeft,0);
project.$destroy();
`));

test('Enter flushes one pending search with the latest scope and rules without restarting unchanged results', () => runSvelteTest(projectFixture + String.raw`
const Search=await compileHeadless('filters/SearchControls');
const search=await mountHeadless(Search);
search.$on('submit',project.$capture_state().submitSearch);
let prevented=0;
const enter=()=>search.$capture_state().handleSearchKeydown({key:'Enter',isComposing:false,keyCode:13,timeStamp:100,preventDefault(){prevented++;}});
const initial=requests.length;
workspace.search.set('pow');await settle();
assert.equal(pendingSearch().length,1);assert.equal(requests.length,initial,'typing retains its debounce');
workspace.search.set('powershell');workspace.searchColumns.set(['c2']);
workspace.flagFilter.set('critical');workspace.bookmarkedOnly.set(true);
workspace.addFilterCondition('c1','eq','confirmed');
const {markBulkAnnotationsChanged}=await import('./src/lib/annotations/annotationVersions.ts');
markBulkAnnotationsChanged(detail.project.meta.id);
enter();enter();await settle();
assert.equal(prevented,2);assert.equal(requests.length,initial+1,'two Enters consume one pending update');
assert.equal(pendingSearch().length,0,'the old debounce cannot submit again');
const submitted=requests.at(-1);
assert.equal(submitted.search,'powershell');assert.deepEqual(submitted.searchColumns,['c2']);
assert.equal(submitted.flagFilter,'critical');assert.equal(submitted.bookmarkedOnly,true);
assert.deepEqual(submitted.condition,get(workspace.conditionPayload));
assert.equal(workspace.snapshotHistory().entries.length,2,'the rule edit records one history entry');
expireSearch(50);expireSearch();await settle();
assert.equal(requests.length,initial+1,'a queued annotation refresh must not repeat the submitted query');

workspace.scrollTop.set(900);workspace.rowSelection.set({ ids: new Set([7]) });
const history=workspace.snapshotHistory();
enter();await settle();
assert.equal(requests.length,initial+1,'unchanged Enter never forces another query');
assert.equal(get(workspace.scrollTop),900);assert.deepEqual([...get(workspace.rowSelection).ids],[7]);
assert.deepEqual(workspace.snapshotHistory(),history,'unchanged Enter keeps history and selection intact');
workspace.search.set('next');await settle();
assert.equal(requests.length,initial+1);assert.equal(pendingSearch().length,1);
expireSearch();await settle();
assert.equal(requests.length,initial+2);assert.equal(requests.at(-1).search,'next','automatic search still fires without Enter');

workspace.flagFilter.set('safe');await settle();
assert.equal(get(workspace.pendingFilters).resetScroll,true);
enter();project.$set({closing:true});await settle();
expireSearch();await settle();
assert.equal(requests.length,initial+2,'a close request blocks the pending Enter');
assert.equal(get(workspace.pendingFilters).resetScroll,true,'closing retains the pending view reset');
project.pauseForClose();await project.flushForClose();
assert.equal(saves.at(-1).state.logicalRow,0,'close saves the pending reset instead of the previous scrolled position');
assert.equal(saves.at(-1).state.flagFilter,'safe');
search.$destroy();project.$destroy();
`));

test('history distinguishes fixed rules from Patterns and keeps Forward when only Search in changes', () => runSvelteTest(projectFixture + String.raw`
const {applyPresetView}=await import('./src/lib/presets/presetView.ts');
const {submitSearch}=project.$capture_state();
const submit=async()=>{await submitSearch();await settle();};
const login={id:'login',name:'Login',pattern:'login'};
workspace.searchColumns.set(['c1']);
workspace.filterByFormat(['c1'],login);
await submit();
const reads=requests.length;
const preset={condition:null,patterns:[login],hiddenColumns:[],sortKey:null,sortDirection:'asc',unknown_columns:[]};
applyPresetView(workspace,preset);await submit();
workspace.goBack();await submit();
assert.equal(get(workspace.patternSnippets).length,0);
workspace.goForward();await submit();
assert.equal(get(workspace.patternSnippets).length,1);
assert.equal(requests.length,reads,'identical queries reuse the displayed rows');
workspace.addTagFilter('review');await submit();
workspace.goBack();await submit();
const before=workspace.snapshotHistory();
workspace.searchColumns.set(['c2']);await submit();
assert.deepEqual(requests.at(-1).condition.columns,['c2']);
assert.deepEqual(workspace.snapshotHistory(),before);
workspace.goForward();await submit();
assert.equal(requests.at(-1).condition.children[0].tag,'review');
assert.deepEqual(requests.at(-1).condition.children[1].columns,['c2']);
project.$destroy();
`));

test('preset and group replacements have history even when the column and operator stay the same', () => runSvelteTest(projectFixture + String.raw`
const {applyPresetView}=await import('./src/lib/presets/presetView.ts');
const submit=async()=>{await project.$capture_state().submitSearch();await settle();};
const host=value=>({column:'c1',op:'contains',values:[value],negated:false});
const preset=value=>applyPresetView(workspace,{condition:host(value),hiddenColumns:[]});
const group=label=>workspace.filterByGroupPath(['c1'],[{label,value:label,count:1,children:[]}]);
preset('alpha');await submit();
preset('beta');await submit();
workspace.goBack();await submit();
assert.deepEqual(get(workspace.conditionPayload),host('alpha'));
preset('alpha');await submit();
workspace.goForward();await submit();
assert.deepEqual(get(workspace.conditionPayload),host('beta'));

group('one');await submit();
group('two');await submit();
workspace.goBack();await submit();
assert.equal(get(workspace.groupSelection).path[0].label,'one');
workspace.goForward();await submit();
assert.equal(get(workspace.groupSelection).path[0].label,'two');
project.$destroy();
`));

test('moving AND and OR rules keeps their order in history without invalidating the result', () => runSvelteTest(projectFixture + String.raw`
const {applyPresetView}=await import('./src/lib/presets/presetView.ts');
const submit=async()=>{await project.$capture_state().submitSearch();await settle();};
const rule=value=>({column:'c1',op:'contains',values:[value],negated:false});
const tree=()=>get(workspace.conditionTree);
const order=()=>tree().children[0].children.map(child=>child.value);
const status=await mountHeadless(await compileHeadless('filters/FilterStatus'));
const summary=()=>status.$capture_state().description.text;
for (const kind of ['and','or']) {
 const pair={kind,children:[rule('alpha'),rule('beta')]};
 applyPresetView(workspace,{condition:{kind:'and',children:[pair,rule('gamma')]},hiddenColumns:[]});
 await submit();
 workspace.scrollTop.set(23*get(workspace.rowHeight));
 workspace.selectAllRows(true);
 workspace.toggleRowSelection(0);
 const reads=requests.length,signature=get(workspace.inputScope);
 workspace.moveNode(tree().children[0].children[0].id,1);
 await settle();
 assert.equal(pendingSearch().length,0);
 assert.deepEqual(order(),['beta','alpha']);
 assert.match(summary(),/beta.*alpha.*gamma/);
 assert.equal(get(workspace.inputScope),signature);
 assert.equal(project.snapshotSession().selectionSignature,signature);
 workspace.goBack();await submit();
 assert.deepEqual(order(),['alpha','beta']);
 workspace.goForward();await submit();
 assert.deepEqual(order(),['beta','alpha']);
 let lookup;
 backend.locateProjectRow=async args=>{
   lookup=args;
   return {position:null,total_rows:100,total_filtered_rows:100,annotation_revision:0};
 };
 project.$capture_state().jumpToEnteredRow(1);await settle();
 assert.deepEqual(lookup.condition,requests.at(-1).condition,'row lookup reuses the applied order');
 assert.deepEqual(order(),['beta','alpha']);
 assert.equal(requests.length,reads);
 assert.equal(get(workspace.selectedCount),99);
 assert.equal(project.snapshotSession().view.logicalRow,23);

 const edited=tree().children[0].children[0].id;
 const applied=status.$capture_state().description;
 assert.match(applied.text,/beta.*alpha.*gamma/);
 workspace.patchCondition(edited,{value:'chang'});
 await settle();
 assert.equal(status.$capture_state().description,applied);
 workspace.patchCondition(edited,{value:'changed'});
 await settle();
 assert.equal(status.$capture_state().description,applied,'typing reuses the applied summary until submission');
 await submit();
 assert.match(summary(),/changed.*alpha/);
 assert.equal(requests.length,reads+1);
 assert.equal(get(workspace.selectedCount),0);
 assert.equal(requests.at(-1).condition.children[0].children[0].values[0],'changed');
}
project.$set({projectDetail:{...detail,project:{meta:{...detail.project.meta,id:'another'}}}});
await settle();
assert.equal(status.$capture_state().description.active,false);
status.$destroy();
project.$destroy();
`));

test('reapplying the same preset after a JSON round trip preserves selection and Forward', () => runSvelteTest(projectFixture + String.raw`
const {applyPresetView}=await import('./src/lib/presets/presetView.ts');
const {submitSearch}=project.$capture_state();
const submit=async()=>{await submitSearch();await settle();};
const saved={examples:[{values:['ok'],text:'ok'}],id:'ok',name:'OK',pattern:'ok'};
const preset={id:'ok',name:'OK',pattern:'ok',examples:[{text:'ok',values:['ok']}]};
workspace.filterByFormat(['c1'],saved);
workspace.addPatternSnippet(saved);await submit();
workspace.addTagFilter('review');await submit();
workspace.goBack();await submit();
workspace.toggleRowSelection(0);
const reads=requests.length;
applyPresetView(workspace,{condition:{columns:['c1'],format:preset,negated:false},patterns:[preset],hiddenColumns:[]});
await submit();
assert.equal(get(workspace.selectedCount),1);
assert.equal(get(workspace.canGoForward),true);
assert.equal(requests.length,reads);
project.$destroy();
`));

test('Back and preset restore keep the group that will receive the next rule', () => runSvelteTest(projectFixture + String.raw`
const {applyPresetView}=await import('./src/lib/presets/presetView.ts');
const {submitSearch}=project.$capture_state();
const submit=async()=>{await submitSearch();await settle();};
const tree=()=>get(workspace.conditionTree);
const add=(id,value)=>{
  workspace.addCondition(id,'c1');
  const group=id==='root'?tree():tree().children[0];
  workspace.patchCondition(group.children.at(-1).id,{op:'eq',value});
};
add('root','alice,bob');await submit();
workspace.toggleRowSelection(0);
const reads=requests.length;
workspace.setGroupKind('root','or');await submit();
applyPresetView(workspace,{...get(workspace.editableCondition),hiddenColumns:[]});await submit();
assert.equal(requests.length,reads);
assert.equal(get(workspace.selectedCount),1);
add('root','bob');await submit();
workspace.goBack();await submit();
assert.equal(tree().kind,'or');
workspace.patchCondition(tree().children[0].id,{op:'in'});
add('root','carol');await submit();
assert.equal(requests.at(-1).condition.kind,'or');
assert.deepEqual(requests.at(-1).condition.children[0].values,['alice,bob']);

workspace.conditionTree.set({type:'group',id:'root',kind:'and',collapsed:false,children:[]});
workspace.addGroup('root');
const id=tree().children[0].id;
workspace.setGroupKind(id,'or');
add(id,'alice');add(id,'bob');await submit();
const saved=structuredClone(get(workspace.editableCondition));
const before=get(workspace.conditionPayload);
assert.equal(before.kind,'or');
add('root','carol');await submit();
const expected=get(workspace.conditionPayload);
applyPresetView(workspace,{...saved,hiddenColumns:[]});await submit();
assert.deepEqual(get(workspace.conditionPayload),before);
add('root','carol');await submit();
assert.deepEqual(get(workspace.conditionPayload),expected);
assert.equal(expected.kind,'and');
project.$destroy();
`));

test('history keeps equivalent manual rules independent of Groups and time controls', () => runSvelteTest(projectFixture + String.raw`
const {applyPresetView}=await import('./src/lib/presets/presetView.ts');
const {submitSearch}=project.$capture_state();
const submit=async()=>{await submitSearch();await settle();};
const group=()=>workspace.filterByGroupPath(['c1'],[{label:'alice',value:'alice',count:1,children:[]}]);
const preset=()=>applyPresetView(workspace,{condition:get(workspace.conditionPayload),hiddenColumns:[]});
for(const [setup,convert] of [
 [group,workspace.makeGroupRulesEditable],
 [group,()=>workspace.filterByValue('c1','alice')],
 [group,preset],
 [()=>workspace.filterByRange('c1','1','5'),preset],
 [()=>workspace.filterByRange('c1','1','5','time-analysis'),preset],
]){
 workspace.conditionTree.set({type:'group',id:'root',kind:'and',collapsed:false,children:[]});await submit();
 setup();await submit();
 workspace.addTagFilter('review');await submit();
 workspace.goBack();await submit();
 setup();await submit();
 assert.equal(get(workspace.canGoForward),true,'selecting the same group or time range preserves Forward');
 workspace.scrollTop.set(30*get(workspace.rowHeight));
 const query=get(workspace.conditionPayload),reads=requests.length;
 convert();await submit();
 assert.deepEqual(get(workspace.conditionPayload),query);
 assert.equal(requests.length,reads);
 assert.equal(project.snapshotSession().view.logicalRow,30);
 workspace.addTagFilter('review');await submit();
 workspace.goBack();await submit();
 assert.equal(get(workspace.groupSelection),null);
 assert.equal(workspace.activePeriod('timeline'),null);
 assert.equal(workspace.activePeriod('time-analysis'),null);
 workspace.clearGroupFilter();workspace.clearTimelineRange();
 assert.deepEqual(get(workspace.conditionPayload),query);
 assert.equal(project.snapshotSession().view.logicalRow,30);
}
project.$destroy();
`));

test('rapid Back restores the last destination when a matching result is pending or already visible', () => runSvelteTest(projectFixture + String.raw`
const {applyPresetView}=await import('./src/lib/presets/presetView.ts');
const {submitSearch}=project.$capture_state();
const submit=async()=>{await submitSearch();await settle();};
const height=get(workspace.rowHeight);
workspace.viewportHeight.set(10*height);
const login={id:'login',name:'Login',pattern:'login'};
workspace.searchColumns.set(['c1']);
workspace.filterByFormat(['c1'],login);await submit();
workspace.scrollTop.set(62*height);
applyPresetView(workspace,{patterns:[login],hiddenColumns:[]});await submit();
workspace.scrollTop.set(35*height);
workspace.addTagFilter('review');await submit();
workspace.scrollTop.set(15*height);

const gate=Promise.withResolvers(),read=backend.queryProjectRows;
backend.queryProjectRows=async args=>{await gate.promise;return read(args);};
const initial=requests.length;
workspace.goBack();await submit();
workspace.goBack();await submit();
assert.equal(project.snapshotSession().view.logicalRow,62);
gate.resolve();await settle();
assert.equal(project.snapshotSession().view.logicalRow,62);
assert.equal(requests.length,initial+1);

workspace.goForward();await submit();
workspace.goForward();await tick();
workspace.goBack();await tick();
workspace.goBack();await submit();
assert.equal(project.snapshotSession().view.logicalRow,62);
assert.equal(requests.length,initial+1,'the displayed rows already match');
project.$destroy();
`));

test('Back before a rule runs leaves subsequent scrolling alone when a page arrives', () => runSvelteTest(projectFixture + String.raw`
const height=get(workspace.rowHeight);
const body={isConnected:true,scrollTop:35*height,scrollLeft:0,clientHeight:400,clientWidth:900};
workspace.bodyScrollEl.set(body);
workspace.viewportHeight.set(body.clientHeight);
workspace.addTagFilter('review');await tick();
workspace.goBack();await tick();expireSearch();await settle();
assert.equal(requests.length,1,'the applied query is unchanged');
body.scrollTop=62*height;
workspace.scrollTop.set(body.scrollTop);
await project.$capture_state().queries.requestPage(0,true);
assert.equal(body.scrollTop,62*height);
assert.equal(project.snapshotSession().view.logicalRow,62);
project.$destroy();
`));

test('Forward during a pending Back keeps the destination row despite browser clamping', () => runSvelteTest(projectFixture + String.raw`
const table=await mountHeadless(await compileHeadless('table/DataTable'));
const {handleScroll}=table.$capture_state();
const frames=[];globalThis.requestAnimationFrame=callback=>frames.push(callback);
const {submitSearch}=project.$capture_state();
const height=get(workspace.rowHeight);
const body={isConnected:true,scrollTop:0,scrollLeft:0,clientHeight:10*height,clientWidth:900};
workspace.bodyScrollEl.set(body);await settle();
const scroll=async row=>{
 body.scrollTop=row*height;
 handleScroll({currentTarget:body});
 for(const frame of frames.splice(0))frame();
 await settle();
};
await scroll(62);
workspace.addTagFilter('review');await submitSearch();await settle();
await scroll(35);
const first=Promise.withResolvers(),read=backend.queryProjectRows;
backend.queryProjectRows=()=>first.promise;
workspace.goBack();await submitSearch();await settle();
assert.equal(get(workspace.appliedResultStatus),'pending');
await scroll(0); // The browser clamps the empty spacer before the new count arrives.
backend.queryProjectRows=read;
workspace.goForward();await submitSearch();await settle();
assert.equal(body.scrollTop,35*height);
first.resolve();
workspace.goBack();await submitSearch();await settle();
assert.equal(body.scrollTop,62*height);
table.$destroy();project.$destroy();
`));

test('changing or clearing rules while Back is debouncing preserves the destination row', () => runSvelteTest(projectFixture + String.raw`
const {clearAllFilters,submitSearch}=project.$capture_state();
const height=get(workspace.rowHeight);
workspace.viewportHeight.set(10*height);
workspace.addTagFilter('saved');await submitSearch();await settle();
for(const change of [()=>workspace.addTagFilter('new'),clearAllFilters]){
 workspace.scrollTop.set(62*height);
 workspace.addTagFilter('outgoing');await submitSearch();await settle();
 workspace.scrollTop.set(35*height);
 workspace.goBack();await tick();
 assert.equal(get(workspace.pendingFilters).restoredRow,62);
 change();await submitSearch();await settle();
 workspace.goBack();await submitSearch();await settle();
 assert.equal(project.snapshotSession().view.logicalRow,62);
}
project.$destroy();
`));

test('Keep open resumes a new search but leaves a reverted search canceled', () => runSvelteTest(projectFixture + String.raw`
const first=Promise.withResolvers(),read=backend.queryProjectRows;
backend.queryProjectRows=args=>args.search==='first'?first.promise:read(args);
const {submitSearch,queries}=project.$capture_state();
const keepOpen=async()=>{
 project.$set({closing:true});await settle();
 project.$set({closing:false});await settle();expireSearch();await settle();
};
workspace.search.set('first');await submitSearch();await settle();
queries.cancelResult();await settle();
assert.equal(get(workspace.queryError)?.cancelled,true);
workspace.search.set('edit');await tick();
workspace.search.set('first');await tick();await keepOpen();
assert.equal(get(workspace.queryError)?.cancelled,true);
assert.equal(get(workspace.pendingFilters),null);
workspace.search.set('second');await tick();await keepOpen();
assert.deepEqual(requests.map(r=>r.search),['','second']);
assert.equal(get(workspace.resultStatus),'ready');
first.resolve();project.$destroy();
`));

test('Enter and Retry run only the latest search after cancellation, even after reverting an edit', () => runSvelteTest(restoreFixture + String.raw`
session.cancelledSearchPage=0;
for(const retry of [false,true]){
 requests.length=0;
 const view=await mountHeadless(Project,{projectDetail:detail,backend,session});
 await settle();
 const {workspace:active,submitSearch}=view.$capture_state();
 assert.equal(get(active.queryError)?.cancelled,true);
 active.search.set('bob');await tick();
 if(!retry)active.search.set('alice');
 await submitSearch(new CustomEvent(retry?'retry':'submit'));await settle();
 assert.deepEqual(requests.map(r=>r.search),[retry?'bob':'alice']);
 assert.equal(get(active.queryError),null);
 assert.equal(pendingSearch().length,0);
 view.$destroy();await settle();
}
`));

test('search Enter leaves IME confirmation alone on Chromium and WebKit', () => runSvelteTest(String.raw`
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();globalThis.__workspace=workspace;
const Search=await compileHeadless('filters/SearchControls');
const search=await mountHeadless(Search);
let submitted=0,prevented=0;
search.$on('submit',()=>submitted++);
const state=search.$capture_state();
const key=patch=>state.handleSearchKeydown({key:'Enter',isComposing:false,keyCode:13,timeStamp:100,preventDefault(){prevented++;},...patch});
key({isComposing:true});key({keyCode:229});
state.searchComposition.start();key({});
state.searchComposition.end({timeStamp:100});key({timeStamp:101});
assert.equal(submitted,0);assert.equal(prevented,0,'the confirming Enter stays available to the IME');
key({timeStamp:151});
assert.equal(submitted,1);assert.equal(prevented,1,'a subsequent intentional Enter submits immediately');
key({shiftKey:true,timeStamp:180});
assert.equal(submitted,1);assert.equal(prevented,1,'Shift+Enter can insert a query line break');
key({key:'Escape',timeStamp:200});assert.equal(submitted,1);
search.$destroy();workspace.dispose();
`));

test('preset and statistics actions commit one query before export, including changed sorts', () => runSvelteTest(projectFixture + String.raw`
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
mockIPC(async (command,args)=>{assert.equal(command,'choose_import_files');assert.equal(args.kind,'preset');return ['saved.json'];});
const preset=await mountHeadless(await compileHeadless('filters/PresetControls'));
const list=await mountHeadless(await compileHeadless('analysis/ValueCountList'),{column:'c1'});
const state=()=>project.$capture_state();
for(const component of [preset,list])component.$on('submit',state().submitSearch);
const read=backend.queryProjectRows;
backend.queryProjectRows=async args=>{
 const cells=Object.fromEntries(args.pageColumns.map(id=>[id,{kind:'string',text:id,truncated:false}]));
 return {...await read(args),rows:[{...rowAt(0),cells}]};
};
requests.length=0;
workspace.sortKey.set('c1');workspace.sortDirection.set('desc');await settle();
assert.deepEqual(requests.map(r=>[r.sortKey,r.sortDirection]),[['c1','desc']]);
for(const [search,sortDirection,hiddenColumns,changed] of [
 ['alpha','asc',['c1'],true],['beta','asc',[],true],['beta','desc',['c1'],true],
 ['beta','desc',[],true],['beta','desc',[],false],
]){
 backend.loadPreset=async()=>({filters:{search,searchColumns:[],flagFilter:'all',bookmarkedOnly:false},
   condition:null,unknown_columns:[],hiddenColumns,sortKey:'c2',sortDirection});
 requests.length=0;
 await preset.$capture_state().loadPreset();await settle();
 assert.equal(requests.length,0,'previewing does not submit a search');
 preset.$capture_state().applyPreset();await settle();
 assert.equal(preset.$capture_state().notice,'Preset applied.');
 assert.equal(pendingSearch().length,0);
 assert.deepEqual(requests.map(r=>[r.search,r.sortKey,r.sortDirection,r.pageColumns]),
  changed?[[search,'c2',sortDirection,hiddenColumns.length?['c2']:['c1','c2']]]:[]);
 state().openExportDialog();await tick();
 assert.equal(state().exportSnapshot.query.search,search);
 project.$inject_state({exportSnapshot:null});
}
requests.length=0;
workspace.toggleSort('c2');await settle();
assert.deepEqual(requests.map(r=>[r.sortKey,r.sortDirection]),[[null,'asc']]);
requests.length=0;
for(let i=0;i<2;i++){
 list.$capture_state().selectValue({value:'alpha',valueKind:'string',count:1});await settle();
 assert.equal(pendingSearch().length,0);
 assert.equal(requests.length,1);
 assert.deepEqual(requests[0].condition,{kind:'and',children:[
  {column:'c1',op:'eq',values:['alpha'],negated:false},
  {column:'c1',op:'kind',values:['string'],negated:false},
 ]});
}
workspace.search.set('draft');await tick();
workspace.search.set('beta');await tick();
state().openExportDialog();
assert.equal(state().exportSnapshot.query.search,'beta','reverting the draft keeps the current result exportable');
assert.equal(requests.length,1);
project.$inject_state({exportSnapshot:null});
workspace.search.set('pending');await tick();
state().openExportDialog();
assert.equal(state().exportSnapshot,null,'export waits for a pending search to return');
await settle();
state().openExportDialog();
assert.equal(state().exportSnapshot.query.search,'pending');
list.$destroy();preset.$destroy();project.$destroy();clearMocks();
`));

test('bulk edits and extraction wait for the new search even when result counts match', () => runSvelteTest(projectFixture + String.raw`
const bulk=await mountHeadless(await compileHeadless('annotations/BulkControls'));
const extract=await mountHeadless(await compileHeadless('patterns/ExtractPanel'));
const edits=[],scans=[];
backend.bulkApply=async args=>{edits.push(args);return {updated:0};};
extract.$on('extract',event=>scans.push(event.detail.request));
workspace.bulkEditor.edit({clearMemo:true});
const runBoth=async()=>{
 await bulk.$capture_state().run('apply');
 extract.$capture_state().run({});
};
workspace.search.set('drop');await tick();expireSearch();await settle();
workspace.toggleRowSelection(0);
workspace.search.set('keep');await tick();
assert.equal(get(workspace.appliedFilters).search,'drop');
assert.equal(bulk.$capture_state().cannotApply,true);
assert.equal(extract.$capture_state().cannotRun,true);
await runBoth();
assert.deepEqual([edits,scans],[[],[]]);
workspace.bulkEditor.edit({target:'selection'});await tick();
assert.equal(get(workspace.selectedCount),1);
assert.equal(bulk.$capture_state().cannotApply,true);
await bulk.$capture_state().run('apply');
assert.deepEqual(edits,[],'manual selection must wait for the same result as Select all');

workspace.bulkEditor.edit({target:'all'});extract.$set({scope:'all'});await tick();
await runBoth();
assert.equal(edits[0].target,'all');assert.equal(scans[0].scope,'all');
workspace.bulkEditor.edit({target:'filtered'});extract.$set({scope:'filtered'});await tick();
const gate=Promise.withResolvers(),query=backend.queryProjectRows;
backend.queryProjectRows=args=>gate.promise.then(()=>query(args));
await project.$capture_state().submitSearch();await settle();
assert.equal(get(workspace.appliedResultStatus),'pending');
await runBoth();
assert.deepEqual([edits.length,scans.length],[1,1],'the new query is still loading');
gate.resolve();await settle();
await runBoth();
assert.equal(edits[1].search,'keep');assert.equal(edits[1].memo,null);
assert.equal(scans[1].search,'keep');
bulk.$destroy();extract.$destroy();project.$destroy();
`));

test('Alt arrows navigate rules once while focus stays on the same tool', () => runSvelteTest(projectFixture + String.raw`
document.getElementById=()=>null;
document.removeEventListener=()=>{};
const tools=await mountHeadless(await compileHeadless('filters/FilterControls'));
const state=()=>tools.$capture_state();
workspace.addTagFilter('review');await project.$capture_state().submitSearch();
await state().selectTool('timeline');await tick();
const arrow=(defaultPrevented=false)=>({key:'ArrowLeft',altKey:true,target:{tagName:'BUTTON'},
 defaultPrevented,preventDefault(){this.defaultPrevented=true;}});
const handle=project.$capture_state().handleKeydown;
handle(arrow(true));
assert.equal(workspace.snapshotHistory().index,1,'a consumed event does not move history');
const event=arrow();
await state().moveToolTab(event,'timeline');
assert.equal(event.defaultPrevented,false);
handle(event);await settle();
assert.equal(event.defaultPrevented,true);
assert.equal(state().activeTool,'timeline');
assert.equal(workspace.snapshotHistory().index,0);
tools.$destroy();project.$destroy();
`));

test('bookmarks keep internal clicks and consume Escape like analysis drawers', () => runSvelteTest(projectFixture + String.raw`
document.getElementById=()=>null;document.removeEventListener=()=>{};
const tools=await mountHeadless(await compileHeadless('filters/FilterControls'));
const state=()=>tools.$capture_state();
const press=()=>{const event={key:'Escape',defaultPrevented:false,prevented:false,stopped:false,
 preventDefault(){this.prevented=true;},stopPropagation(){this.stopped=true;}};state().handleEscape(event);return event;};
const picker=new Element(), retry=new Element();
picker.contains=()=>false;
picker.querySelector=()=>null;
tools.$inject_state({bookmarkPickerEl:picker,menu:'bookmarks'});
state().handleClickOutside({target:retry,composedPath:()=>[retry,picker,document]});
assert.equal(state().menu,'bookmarks','Retry disappeared while its click was bubbling');
state().handleClickOutside({target:retry,composedPath:()=>[retry,document]});
assert.equal(state().menu,null,'outside clicks still dismiss bookmarks');
tools.$inject_state({menu:'bookmarks'});
let event=press();
assert.equal(state().menu,null);
assert.deepEqual([event.prevented,event.stopped],[true,true]);
tools.$inject_state({activeTool:'stats'});
event=press();
assert.equal(state().activeTool,null);
assert.deepEqual([event.prevented,event.stopped],[true,true]);
tools.$destroy();project.$destroy();
`));

test('a pending pattern edit blocks toolbar and column actions before they change the query or drafts', () => runSvelteTest(projectFixture + String.raw`
const tools=await mountHeadless(await compileHeadless('filters/FilterControls'));
const search=await mountHeadless(await compileHeadless('filters/SearchControls'));
const state=()=>tools.$capture_state();
tools.$inject_state({searchControls:search});
search.$inject_state({popover:'patterns',patternDirty:true});
const columnId=get(workspace.projectDetail).columns[0];
const tree=get(workspace.conditionTree);
await tools.openRuleForColumn(columnId);
await tools.openGroupingForColumn(columnId);
await tools.openIocEditor({columnId,value:'evidence'});
await tools.openBulkEditor();
await state().toggleMenu('flags');
await state().toggleMenu('bookmarks');
const request=new Event('open',{cancelable:true});
state().requestPopover(request);
assert.equal(request.defaultPrevented,true);
assert.equal(state().activeTool,null);
assert.equal(state().menu,null);
assert.deepEqual(state().groupColumns,[]);
assert.equal(get(workspace.conditionTree),tree);
assert.equal(workspace.iocEditor.hasUnsavedChanges(),false);
assert.equal(search.$capture_state().popover,'patterns');
search.$inject_state({patternDirty:false});
await tools.openRuleForColumn(columnId);
assert.equal(state().activeTool,'conditions');
assert.notEqual(get(workspace.conditionTree),tree);
assert.equal(search.$capture_state().popover,null);
tools.$destroy();search.$destroy();project.$destroy();
`));
