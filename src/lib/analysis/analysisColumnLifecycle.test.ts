import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('clearing a datetime column retires results, pending responses and queued timeline scans', () => runSvelteTest(String.raw`
const {DEFAULT_TIME_ANALYSIS_INPUTS}=await import('./src/lib/analysis/analysisInputs.ts');
const flush=async()=>{for(let i=0;i<5;i++){await Promise.resolve();await tick();}};
const timers=new Map();let nextTimer=0;
globalThis.setTimeout=(callback,delay=0)=>{const id=++nextTimer;timers.set(id,{callback,delay});return id;};
globalThis.clearTimeout=id=>timers.delete(id);
const runTimers=async()=>{const scheduled=[...timers.values()];timers.clear();for(const timer of scheduled)timer.callback();await flush();};
for(const name of ['TimePanel','TimelinePanel']){
 const pending=[];let cancelled=0;
 const read=()=>new Promise((resolve,reject)=>pending.push({resolve,reject}));
 const api={timeAnalysis:read,histogram:read};
 globalThis.__annotations=writable({});
 globalThis.__workspace={backend:writable(api),
  projectDetail:writable({project:{meta:{id:'case'}},columns:['timestamp']}),
  columnLabels:writable(new Map()),
  analysisQuery:writable({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null}),
  filterByRange(){throw Error('Retiring analysis must not change filters.');},
  beginPanelRead: () => () => false,
  createReadScope:()=>({run:(_key,_api,work)=>work('request'),cancel(){cancelled++;},cancelAll(){cancelled++;},dispose(){}})};
 const Panel=await compileHeadless('analysis/'+name);
 const timeInputs=column=>name==='TimePanel'?{inputs:{...DEFAULT_TIME_ANALYSIS_INPUTS,column}}:{column};
 const panel=await mountHeadless(Panel,{resultReady:true,...timeInputs('timestamp')});
 const state=()=>panel.$capture_state();
 const field=name==='TimePanel'?'analysis':'histogram';
 const result=name==='TimePanel'
  ? {column:'timestamp',gaps:[],sessions:[],bursts:[],missing:0,invalid:0}
  : {column:'timestamp',buckets:[{start:'2026-11-18T00:00:00Z',end:'2026-11-19T00:00:00Z',count:1}],full_range:null,outside:0,missing:0,invalid:0};
 if(name==='TimelinePanel'){
  panel.$set(timeInputs(''));await flush();await runTimers();
  assert.equal(pending.length,0,'A cleared selection must not start the previously queued scan.');
  panel.$set(timeInputs('timestamp'));await flush();await runTimers();
 }
 assert.equal(pending.length,1);
 panel.$set(timeInputs(''));await flush();
 const cancelledAtClear=cancelled;
 pending[0].resolve(result);await flush();
 assert.equal(state()[field],null,'An old response cannot repopulate an unselected column.');
 assert.equal(state().loading,false);
 assert.equal(state().error,'');
 assert.ok(cancelledAtClear>0);
 // Reselecting the same column is a new request, not an already-loaded key.
 panel.$set(timeInputs('timestamp'));await flush();if(name==='TimelinePanel')await runTimers();
 assert.equal(pending.length,2);
 pending[1].resolve(result);await flush();
 assert.deepEqual(state()[field],result);
 panel.$set(timeInputs(''));await flush();
 assert.equal(state()[field],null,'Already displayed results must also clear.');
 panel.$set(timeInputs('timestamp'));await flush();if(name==='TimelinePanel')await runTimers();
 assert.equal(pending.length,3);
 panel.$set(timeInputs(''));await flush();
 pending[2].reject(Error('Old scan failed'));await flush();
 assert.equal(state()[field],null);
 assert.equal(state().error,'',name+': an old failure must not appear under the unselected column.');
 assert.equal(state().loading,false);
 panel.$destroy();
}
`));

test('analysis panels wait for current results and refresh only on relevant changes', () => runSvelteTest(String.raw`
const {mock}=await import('node:test');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const {DEFAULT_TIME_ANALYSIS_INPUTS}=await import('./src/lib/analysis/analysisInputs.ts');
const workspace=createWorkspaceController();
mock.timers.enable({apis:['setTimeout']});
const flush=async()=>{for(let i=0;i<6;i++)await tick();};
const runTimers=async(ms=300)=>{mock.timers.tick(ms);await flush();};
const reads=[],canceled=[];
const read=(kind,args)=>new Promise(resolve=>reads.push({kind,args,resolve}));
workspace.backend.set({
 timeAnalysis:args=>read('time',args), columnStats:args=>read('stats',args),
 histogram:args=>read(args.asDatetime?'timeline':'histogram',args), groupTree:args=>read('groups',args),
 cancelRequest:async id=>{canceled.push(id);return 1;},
});
workspace.projectDetail.set({project:{meta:{id:'case'}},columns:['timestamp','other'],
 column_kinds:{timestamp:'datetime',other:'string'}});
const condition={column:'other',op:'ge',values:['2026-11-19T00:00:00Z'],negated:false};
workspace.appliedFilters.set({search:'keep',searchColumns:['other'],flagFilter:'all',bookmarkedOnly:false,condition});
workspace.currentProjectId.set('case');
workspace.sortKey.set('other');workspace.sortDirection.set('desc');workspace.resultToken.set('displayed');
globalThis.__workspace=workspace;
const {annotationVersions,markAnnotationsChanged}=await import('./src/lib/annotations/annotationVersions.ts');
globalThis.__annotations=annotationVersions;
const {createWorkspaceAnnotationObserver}=await import('./src/lib/workspace/annotations.ts');
createWorkspaceAnnotationObserver(workspace,()=>{}).initialize();

const names=['TimePanel','StatsPanel','TimelinePanel','GroupingPanel'];
const timeInputs={...DEFAULT_TIME_ANALYSIS_INPUTS,column:'timestamp',gapSeconds:3};
const viewport={scope:JSON.stringify(['case','timestamp']),range:null};
const props=[{inputs:timeInputs},{column:'timestamp',rareMax:2,bucketCount:3},
 {column:'timestamp',view:'tags',viewport},
 {groupColumns:['timestamp'],granularities:{timestamp:'day'},timeColumn:'timestamp'}];
const panels=[];
const result=(kind,missing)=>{
 if(kind==='time')return {column:'timestamp',gaps:[],sessions:[],bursts:[],missing,invalid:0};
 if(kind==='stats')return {column:'timestamp',kind:'datetime',missing,top:[],rare:[]};
 if(kind==='groups')return {columns:['timestamp'],nodes:[],total:missing};
 return {column:'timestamp',kind:'datetime',buckets:[],missing,invalid:0,outside:0,full_range:null};
};
try {
 for(const [index,name] of names.entries())panels.push(await mountHeadless(await compileHeadless('analysis/'+name),{resultReady:true,...props[index]}));
 await flush();await runTimers();
 assert.equal(reads.length,5);
 for(const {args} of reads){
  assert.equal(args.sortKey,'other');assert.equal(args.sortDirection,'desc');
  assert.equal(args.expectedResultToken,'displayed');
 }
 const stale=reads.slice();
 workspace.projectDetail.update(detail=>({...detail,project:{meta:{id:'case',datetime_formats:{other:'%d/%m/%Y'}}}}));
 await flush();
 for(const request of stale){
  assert.ok(canceled.includes(request.args.requestId),request.kind);
  request.resolve(result(request.kind,99));
 }
 await flush();
 const [time,stats,timeline,groups]=panels;
 assert.equal(time.$capture_state().analysis,null);
 assert.equal(stats.$capture_state().stats,null);
 assert.equal(stats.$capture_state().histogram,null);
 assert.equal(timeline.$capture_state().histogram,null);
 assert.equal(groups.$capture_state().tree,null);
 await runTimers();
 assert.equal(reads.length,10);
 for(const request of reads.slice(5)){
  const previous=stale.find(item=>item.kind===request.kind);
  const {requestId,...args}=request.args;
  const {requestId:oldRequestId,...oldArgs}=previous.args;
  assert.notEqual(requestId,oldRequestId);
  assert.deepEqual(args,oldArgs,request.kind+' keeps the same inputs and query');
  request.resolve(result(request.kind,1));
 }
 await flush();
 assert.equal(time.$capture_state().analysis.missing,1);
 assert.equal(stats.$capture_state().stats.missing,1);
 assert.equal(stats.$capture_state().histogram.missing,1);
 assert.equal(timeline.$capture_state().histogram.missing,1);
 assert.equal(groups.$capture_state().tree.total,1);
 workspace.projectDetail.update(detail=>({...detail,project:{meta:{...detail.project.meta,flagged_records:4}}}));
 await flush();await runTimers();
 assert.equal(reads.length,10,'unrelated metadata notification must not re-run analysis');
 const finishReads=async()=>{
  for(const request of reads.splice(0))request.resolve(result(request.kind,1));
  await flush();
 };
 reads.length=0;
 const bookmark={flag:'',previousFlag:'',bookmarked:true,bookmarkChanged:true,tagsChanged:false};
 const note={...bookmark,bookmarkChanged:false};
 markAnnotationsChanged('case',bookmark, { revision: 1 });
 markAnnotationsChanged('case',note, { revision: 2 });
 markAnnotationsChanged('case',{...note,flag:'safe'}, { revision: 3 });
 await flush();await runTimers();
 assert.equal(reads.length,0,'notes, bookmarks and flags leave tag counts unchanged');
 markAnnotationsChanged('case',{...note,tagsChanged:true}, { revision: 4 });
 await flush();await runTimers();
 assert.deepEqual(reads.map(read=>read.kind),['timeline']);
 await finishReads();
 timeline.$set({view:'flags'});
 await flush();await runTimers();
 assert.equal(reads.length,0,'a tag histogram already counts flags');
 markAnnotationsChanged('case',{...note,tagsChanged:true}, { revision: 5 });
 await flush();await runTimers();
 assert.equal(reads.length,0,'tag edits leave the flag timeline unchanged');
 timeline.$set({view:'tags'});
 await flush();await runTimers();
 assert.deepEqual(reads.map(read=>read.args.tagBreakdown),[true],'the old tags cannot be reused');
 markAnnotationsChanged('case',{...note,flag:'safe'}, { revision: 6 });
 await finishReads();
 timeline.$set({view:'flags'});
 await flush();await runTimers();
 assert.deepEqual(reads.map(read=>read.args.tagBreakdown),[false],'a flag changed during the tag scan');
 assert.equal(timeline.$capture_state().breakdown,null,'old flag counts stay hidden during refresh');
 await finishReads();
 markAnnotationsChanged('case',{...note,previousFlag:'safe',flag:'critical'}, { revision: 7 });
 await flush();await runTimers();
 assert.deepEqual(reads.map(read=>read.kind),['timeline']);
 await finishReads();
 for(const panel of panels)panel.$set({resultReady:false});
 await flush();
 assert.equal(time.$capture_state().analysis,null);
 assert.equal(stats.$capture_state().stats,null);
 assert.equal(stats.$capture_state().histogram,null);
 assert.equal(timeline.$capture_state().histogram,null);
 assert.equal(groups.$capture_state().treeReady,false);
 workspace.resultToken.set(undefined);await flush();
 workspace.resultToken.set('displayed');
 for(const panel of panels)panel.$set({resultReady:true});
 await flush();await runTimers();
 assert.equal(reads.length,0,'a transient pending state preserves completed analysis for the same result');
 assert.equal(stats.$capture_state().stats.missing,1);
 assert.equal(stats.$capture_state().histogram.missing,1);
 assert.equal(time.$capture_state().analysis.missing,1);
 assert.equal(timeline.$capture_state().histogram.missing,1);
 assert.equal(groups.$capture_state().treeReady,true);
 workspace.resultToken.set('different');
 await flush();
 assert.equal(timeline.$capture_state().histogram,null,'a replacement result retires the old graph before a queued scan');
 await runTimers();
 assert.deepEqual(reads.map(read=>read.kind).sort(),['groups','histogram','stats','time','timeline']);
 assert.ok(reads.every(read=>read.args.expectedResultToken==='different'));
 await finishReads();
 for(const panel of panels)panel.$set({resultReady:false});
 workspace.appliedFilters.update(filters=>({...filters,bookmarkedOnly:true}));
 await flush();await runTimers();
 assert.equal(reads.length,0,'a pending or failed query cannot feed analysis');
 for(const panel of panels)panel.$set({resultReady:true});
 await flush();await runTimers();
 assert.deepEqual(reads.map(read=>read.kind).sort(),['groups','histogram','stats','time','timeline']);
 assert.ok(reads.every(read=>read.args.bookmarkedOnly));
 await finishReads();
 const edit=async value=>{
  time.$set({inputs:{...timeInputs,gapSeconds:value}});
  stats.$set({rareMax:value,bucketCount:value});
  await flush();
 };
 for(const value of [1,12,123,1234]){await edit(value);await runTimers(45);}
 assert.equal(reads.length,0,'intermediate numeric inputs must not start scans');
 assert.equal(time.$capture_state().analysis,null);
 assert.ok(stats.$capture_state().stats,'frequency and bucket edits keep the loaded value counts');
 assert.equal(stats.$capture_state().histogram,null);
 await runTimers();
 assert.deepEqual(reads.map(({kind,args})=>[kind,args.gapSeconds??args.buckets]).sort(),
  [['histogram',1234],['time',1234]]);
 await edit(5);
 assert.ok(reads.every(({args})=>canceled.includes(args.requestId)));
 await finishReads();
 for(const panel of [time,stats])panel.$set({resultReady:false});
 await flush();await runTimers();
 assert.equal(reads.length,0,'retiring the result cancels queued scans');
 for(const panel of [time,stats])panel.$set({resultReady:true});
 await flush();
 assert.equal(reads.length,2,'retired scans restart immediately');
 await finishReads();
 const unbookmark={...bookmark,bookmarked:false};
 markAnnotationsChanged('case',unbookmark, { revision: 7 });
 await flush();await runTimers();
 assert.deepEqual(reads.map(read=>read.kind).sort(),['groups','histogram','stats','time','timeline']);
} finally { for(const panel of panels)panel.$destroy();workspace.dispose();mock.timers.reset(); }
`));

test('Analyze inputs survive tool and project tab transitions without sharing settings', () => runSvelteTest(String.raw`
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const {initialAnalysisInputs}=await import('./src/lib/analysis/analysisInputs.ts');
document.addEventListener=()=>{};document.removeEventListener=()=>{};
const workspace=createWorkspaceController();
const detail=id=>({project:{meta:{id,name:id,total_records:2}},columns:['recorded','received'],
 column_kinds:{recorded:'datetime',received:'datetime'},column_max_chars:{},iocs:[]});
const edited={
 time:{column:'received',gapSeconds:5,sessionMinutes:0,burstWindowSeconds:10,burstMin:2},
 stats:{column:'recorded',histogramMode:'datetime',rareMax:2,bucketCount:3},
 timeline:{column:'',view:'tags',viewport:null},
};
workspace.projectDetail.set(detail('source'));
globalThis.__workspace=workspace;
globalThis.__annotations=writable({});
const Controls=await compileHeadless('filters/FilterControls');
const source=await mountHeadless(Controls);
const {selectTool}=source.$capture_state();
selectTool('iocs');
const drawer={scrollTop:84};
source.$inject_state({drawerContentEl:drawer,iocPanel:{blocksProjectNavigation:()=>true}});
assert.equal(selectTool('tags'),false);
assert.equal(drawer.scrollTop,84,'a blocked switch keeps its position');
source.$inject_state({iocPanel:undefined});
selectTool('iocs');
assert.equal(drawer.scrollTop,84,'reselecting a tool keeps its position');
await selectTool('time');
assert.equal(drawer.scrollTop,0,'a different tool starts at the top');
source.$inject_state({analysisInputs:structuredClone(edited)});
await selectTool('timeline');
await selectTool('stats');
await selectTool('time');
assert.deepEqual(source.snapshotAnalysisInputs(),edited);
await source.openBulkEditor();
drawer.scrollTop=84;
await source.openBulkEditor();
assert.equal(drawer.scrollTop,0,'explicitly reopening the editor reveals its target');
const retained=source.snapshotAnalysisInputs();
source.$destroy();

workspace.projectDetail.set(detail('other'));
const other=await mountHeadless(Controls);
assert.deepEqual(other.snapshotAnalysisInputs(),initialAnalysisInputs());
other.$destroy();

workspace.projectDetail.set(detail('source'));
const restored=await mountHeadless(Controls,{analysisSession:retained});
retained.time.gapSeconds=99;
retained.stats.rareMax=99;
retained.timeline.column='recorded';
assert.deepEqual(restored.snapshotAnalysisInputs(),edited,'restored inputs are detached from the session snapshot');
const requests=[];
workspace.backend.set({timeAnalysis:async args=>{requests.push(args);return {column:args.column,gaps:[],sessions:[],bursts:[],missing:0,invalid:0};}});
const Panel=await compileHeadless('analysis/TimePanel');
const panel=await mountHeadless(Panel,{resultReady:true,inputs:restored.snapshotAnalysisInputs().time});
for(let i=0;i<6;i++){await Promise.resolve();await tick();}
const {column,gapSeconds,sessionMinutes,burstWindowSeconds,burstMin}=requests.at(-1);
assert.deepEqual({column,gapSeconds,sessionMinutes,burstWindowSeconds,burstMin},edited.time);
panel.$destroy();restored.$destroy();workspace.dispose();
`));

test('a datetime selector only infers a column for an uninitialized or removed selection', () => runSvelteTest(String.raw`
const {createConditionState}=await import('./src/lib/stores/condition.ts');
globalThis.__workspace={...createConditionState(),projectDetail:writable({project:{meta:{id:'case'}},columns:['timestamp','other'],
 column_kinds:{timestamp:'datetime',other:'string'}}),columnLabels:writable(new Map())};
const Select=await compileHeadless('analysis/TimeColumnSelect');
for(const [selection,expected] of [[null,'timestamp'],['',''],['other','other'],['removed','timestamp']]){
 const control=await mountHeadless(Select,{column:selection,source:'timeline'});
 assert.equal(control.$capture_state().column,expected);
 control.$destroy();
}
`));

test('column stats reloads a numeric histogram after visiting a text column', () => runSvelteTest(String.raw`
const flush=async()=>{for(let i=0;i<5;i++){await Promise.resolve();await tick();}};
for(const settled of [true,false]){
 const pending=[];const columns=[];let cancelled=0;
 const api={
  columnStats:async({column})=>{columns.push(column);return {column,kind:column==='amount'?'int':'string',top:[],rare:[]};},
  histogram:({column,buckets})=>new Promise((resolve,reject)=>pending.push({column,buckets,resolve,reject})),
 };
 globalThis.__annotations=writable({});
 globalThis.__workspace={backend:writable(api),
  projectDetail:writable({project:{meta:{id:'case'}},columns:['amount','message'],column_kinds:{amount:'int',message:'string'}}),
  columnLabels:writable(new Map()),
  analysisQuery:writable({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null}),
  beginPanelRead: () => () => false,
  createReadScope:()=>({run:(_key,_api,work)=>work('request'),cancel(){cancelled++;},cancelAll(){cancelled++;},dispose(){}})};
 const Panel=await compileHeadless('analysis/StatsPanel');
 const panel=await mountHeadless(Panel,{resultReady:true,column:'amount',rareMax:2,bucketCount:3});
 const state=()=>panel.$capture_state();
 const result=count=>({column:'amount',buckets:[{start:'1',end:'2',count}],missing:0,invalid:0,outside:0});
 await flush();
 assert.equal(pending.length,1);
 assert.equal(pending[0].buckets,3);
 assert.deepEqual(columns,['amount']);
 if(settled){pending[0].resolve(result(1));await flush();assert.deepEqual(state().histogram,result(1));}
 const cancelledBefore=cancelled;
 panel.$set({column:'message'});await flush();
 assert.equal(state().histogram,null,'A text column retires the numeric histogram.');
 assert.equal(state().histogramLoading,false,'Retired numeric work must not leave a loading state.');
 assert.ok(cancelled>cancelledBefore);
 panel.$set({column:'amount'});await flush();
 assert.equal(pending.length,2,'Returning to the numeric column must request a fresh histogram.');
 assert.equal(pending[1].column,'amount');
 assert.equal(pending[1].buckets,3);
 assert.deepEqual(columns,['amount','message','amount']);
 if(!settled){
  pending[0].resolve(result(99));await flush();
  assert.equal(state().histogram,null,'A retired response must not populate the reselected column.');
  assert.equal(state().histogramLoading,true,'The replacement histogram remains pending.');
 }
 pending[1].reject(Error('Temporary failure'));await flush();
 assert.equal(state().histogramError,'Temporary failure');
 const statsCalls=columns.length;
 state().histogramRead.retry();await flush();
 assert.equal(columns.length,statsCalls,'Retrying a histogram must not repeat column stats.');
 assert.equal(pending.length,3);
 pending[2].resolve(result(2));await flush();
 assert.deepEqual(state().histogram,result(2));
 assert.equal(state().histogramLoading,false);
 panel.$destroy();
}
`));

test('column stats explains whitespace in numeric histograms and keeps the histogram when only missing values remain', () => runSvelteTest(String.raw`
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=globalThis.__workspace=createWorkspaceController();
const histogramRequests = [];
const result = (search) => ({column:'score', kind:'int', missing:search ? 1 : 2, invalid:0, outside:0,
  buckets:[search ? {start:'',end:'',count:0} : {start:'10',end:'20',count:2}]});
const api = {
  columnStats: async ({column, search}) => ({column, kind: search ? 'null' : 'int', missing:1,
    top:search ? [] : [{value:'  ',count:1},{value:'10',count:1},{value:'20',count:1}], rare:[]}),
  histogram: async ({search}) => { histogramRequests.push(search); return result(search); },
};
workspace.backend.set(api);
workspace.projectDetail.set({project:{meta:{id:'case'}}, columns:['score'], column_kinds:{score:'int'}});
const panel = await mountHeadless(await compileHeadless('analysis/StatsPanel'), {resultReady:true,column:'score'});
await tick();
assert.deepEqual(panel.$capture_state().histogram, result(''));
assert.equal(panel.$capture_state().stats.top[0].value,'  ');
assert.match(panel.$capture_state().missingNote,/empty and whitespace-only strings as missing/);
workspace.appliedFilters.update(filters=>({...filters, search:'keep'}));
for (let i=0; i<4; i++) await tick();
const state = panel.$capture_state();
assert.equal(state.stats.kind, 'null');
assert.equal(state.numeric, true);
assert.deepEqual(state.histogram, result('keep'));
assert.equal(state.histogramTotal, 0);
assert.equal(state.missingNote, '');
assert.deepEqual(histogramRequests, ['', 'keep']);
panel.$destroy();workspace.dispose();
`));

test('clearing a datetime format does not request a histogram for stale column stats', () => runSvelteTest(String.raw`
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();
globalThis.__workspace=workspace;
globalThis.__annotations=writable({});
const stats=[],histograms=[];
workspace.backend.set({
 columnStats:()=>new Promise(resolve=>stats.push(resolve)),
 histogram:()=>new Promise(resolve=>histograms.push(resolve)),
});
const detail={project:{meta:{id:'case',datetime_formats:{stamp:'%d/%m/%Y'}}},
 columns:['stamp'],column_kinds:{stamp:'datetime'}};
workspace.projectDetail.set(detail);
const panel=await mountHeadless(await compileHeadless('analysis/StatsPanel'),{resultReady:true,column:'stamp'});
try {
 await tick();
 assert.equal(histograms.length,1);
 stats[0]({column:'stamp',kind:'datetime',top:[],rare:[]});await tick();await tick();
 workspace.projectDetail.set({...detail,project:{meta:{id:'case'}},column_kinds:{stamp:'string'}});
 await tick();
 assert.equal(stats.length,2);
 assert.equal(histograms.length,1,'the previously displayed datetime stats do not describe the new column');
 stats[1]({column:'stamp',kind:'string',top:[],rare:[]});
 histograms[0]({column:'stamp',kind:'datetime',buckets:[],missing:0,invalid:0,outside:0,full_range:null});
 await tick();await tick();
 assert.equal(panel.$capture_state().histogram,null);
 assert.equal(panel.$capture_state().kind,'string');
} finally { panel.$destroy();workspace.dispose(); }
`));

test('column stats and histogram enforce the generated analysis boundaries', () => runSvelteTest(String.raw`
const {MAX_HISTOGRAM_BUCKETS, MIN_HISTOGRAM_BUCKETS, MIN_RARE_MAX}=await import('./src/lib/generated/engine.ts');
const flush=async()=>{for(let i=0;i<6;i++){await Promise.resolve();await tick();}};
const {mock}=await import('node:test');
mock.timers.enable({apis:['setTimeout']});
const statsCalls=[],histogramCalls=[];
const rare=[{value:'6',count:1},{value:'7',count:2},{value:'8',count:3}];
const api={
 columnStats:async args=>{statsCalls.push(args);return {column:'amount',kind:'int',missing:0,unique:3,top:rare.toReversed(),...(args.rareMax<3?{rare:rare.slice(0,2),rareMoreAt:3}:{rare})};},
 histogram:async args=>{histogramCalls.push(args);return {column:'amount',kind:'int',buckets:Array(args.buckets).fill({count:0}),missing:0,invalid:0,outside:0,full_range:null,auto_focused:false};},
};
globalThis.__annotations=writable({});
globalThis.__workspace={backend:writable(api),
 projectDetail:writable({project:{meta:{id:'case',total_records:6}},columns:['amount'],column_kinds:{amount:'string'}}),
 columnLabels:writable(new Map()),
 analysisQuery:writable({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null}),
 beginPanelRead: () => () => false,
 createReadScope:()=>({run:(_key,_api,work)=>work('request'),cancel(){},cancelAll(){},dispose(){}})};
const panel=await mountHeadless(await compileHeadless('analysis/StatsPanel'),{
 resultReady:true,column:'amount',rareMax:MIN_RARE_MAX,bucketCount:MAX_HISTOGRAM_BUCKETS});
await flush();
const state=()=>panel.$capture_state();
assert.deepEqual(state().visibleRare,[]);
const top=state().stats.top;
assert.equal(histogramCalls.at(-1).buckets,MAX_HISTOGRAM_BUCKETS);
assert.ok(state().barWidth > 0 && state().barWidth <= state().slotWidth,'bars stay inside their buckets');
assert.equal(state().error,'');
assert.equal(state().histogramError,'');

panel.$set({rareMax:2});await flush();
assert.deepEqual(state().visibleRare,rare.slice(0,2));
assert.ok(state().histogram,'the filtered numeric kind survives edits to the rare threshold');
panel.$set({rareMax:-1,bucketCount:MAX_HISTOGRAM_BUCKETS+1});
await flush();
assert.equal(state().visibleRare,null);
assert.equal(state().stats.top,top,'invalid thresholds only affect rare values');
assert.match(state().histogramError,new RegExp(String(MIN_HISTOGRAM_BUCKETS)+'.*'+String(MAX_HISTOGRAM_BUCKETS)));
const requested=histogramCalls.length;
panel.$set({rareMax:1,bucketCount:MAX_HISTOGRAM_BUCKETS+1});
await flush();
assert.deepEqual(state().visibleRare,rare.slice(0,1));
assert.equal(statsCalls.length,1,'rare thresholds filter the existing list without rescanning the column');
assert.equal(histogramCalls.length,requested,'an over-limit bucket count must not request a histogram');
assert.match(state().histogramError,new RegExp(String(MAX_HISTOGRAM_BUCKETS)));
panel.$set({bucketCount:0});
await flush();
assert.equal(histogramCalls.length,requested,'an explicit zero bucket count must not request a histogram');
assert.match(state().histogramError,new RegExp(String(MIN_HISTOGRAM_BUCKETS)));
panel.$set({rareMax:3});await flush();
assert.equal(state().visibleRare,null,'an incomplete list is never displayed');
assert.equal(state().stats.top,top);
panel.$set({rareMax:1});await flush();
mock.timers.tick(200);await flush();
assert.equal(statsCalls.length,1,'returning to a cached threshold cancels the pending scan');
assert.deepEqual(state().visibleRare,rare.slice(0,1));
panel.$set({rareMax:3});await flush();
mock.timers.tick(200);await flush();
assert.deepEqual(statsCalls.map(call=>call.rareMax),[0,3]);
assert.deepEqual(state().visibleRare,rare);
panel.$set({rareMax:10});await flush();
mock.timers.tick(200);await flush();
assert.equal(statsCalls.length,2,'a complete list covers higher thresholds');
mock.timers.reset();
panel.$destroy();
`));

test('a panel reading a restored copy refreshes the table without repeating its own scan', () => runSvelteTest(String.raw`
const {mock}=await import('node:test');
const {get}=await import('svelte/store');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
globalThis.__annotations=(await import('./src/lib/annotations/annotationVersions.ts')).annotationVersions;
mock.timers.enable({apis:['setTimeout']});
const flush=()=>new Promise(resolve=>setImmediate(resolve));
for(const name of ['analysis/TimelinePanel','analysis/StatsPanel','annotations/TagsPanel']){
 const w=globalThis.__workspace=createWorkspaceController();
 w.currentProjectId.set(name);
 w.projectDetail.set({project:{meta:{id:name}},columns:['time'],column_kinds:{time:'datetime'}});
 w.appliedFilters.update(filters=>({...filters,flagFilter:'safe|critical'}));
 w.resultToken.set('unchanged');
 w.observeAnnotations({revision:1,generation:'old'});
 const snapshot={revision:1,generation:'restored'};
 let scans=0;
 w.backend.set({
  cancelRequest:async()=>0,
  columnStats:async()=>({column:'time',kind:'datetime',missing:0,top:[],rare:[]}),
  histogram:async({expectedResultToken})=>{
   assert.equal(expectedResultToken,'unchanged');
   scans++;
   return {column:'time',kind:'datetime',buckets:[],missing:0,invalid:0,outside:0,full_range:null,annotation_snapshot:snapshot};
  },
  listProjectTags:async()=>{
   scans++;
   return {tags:[],total:0,offset:0,pageSize:100,annotation_snapshot:snapshot};
  },
 });
 const panel=await mountHeadless(await compileHeadless(name),name.startsWith('analysis')?{column:'time',resultReady:true}:{});
 await flush();
 for(let i=0;i<2;i++){mock.timers.tick(200);await flush();}
 assert.deepEqual(w.annotationSnapshot(),snapshot,name);
 assert.equal(get(w.annotationRefreshRequested),1,name);
 assert.equal(scans,1,name);
 panel.$destroy();
 w.dispose();
}
mock.timers.reset();
`));
