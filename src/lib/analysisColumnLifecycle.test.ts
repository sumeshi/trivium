import { test } from 'node:test';
import { runSvelteTest } from '../../tests/ui/headlessSvelte.ts';

test('clearing a datetime column retires results, pending responses and queued timeline scans', () => runSvelteTest(String.raw`
const {DEFAULT_TIME_ANALYSIS_INPUTS}=await import('./src/lib/analysisInputs.ts');
const flush=async()=>{for(let i=0;i<5;i++){await Promise.resolve();await tick();}};
const delay=()=>new Promise(done=>setTimeout(done,150));
for(const name of ['TimePanel','TimelinePanel']){
 const pending=[];let cancelled=0;
 const read=()=>new Promise((resolve,reject)=>pending.push({resolve,reject}));
 const api={timeAnalysis:read,histogram:read};
 globalThis.__annotations=writable({});
 globalThis.__workspace={backend:writable(api),
  projectDetail:writable({project:{meta:{id:'case'}},columns:['timestamp']}),
  columnLabels:writable(new Map()),
  appliedFilters:writable({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null}),
  filterByRange(){throw Error('Retiring analysis must not change filters.');},
  createReadScope:()=>({run:(_key,_api,work)=>work('request'),cancel(){cancelled++;},cancelAll(){cancelled++;},dispose(){}})};
 const Panel=await compileHeadless(name);
 const timeInputs=column=>name==='TimePanel'?{inputs:{...DEFAULT_TIME_ANALYSIS_INPUTS,column}}:{column};
 const panel=await mountHeadless(Panel,{open:true,...timeInputs('timestamp')});
 const state=()=>panel.$capture_state();
 const field=name==='TimePanel'?'analysis':'histogram';
 const result=name==='TimePanel'
  ? {column:'timestamp',gaps:[],sessions:[],bursts:[],missing:0,invalid:0}
  : {column:'timestamp',buckets:[{start:'2026-11-18T00:00:00Z',end:'2026-11-19T00:00:00Z',count:1}],full_range:null,outside:0,missing:0,invalid:0};
 if(name==='TimelinePanel'){
  panel.$set(timeInputs(''));await flush();await delay();
  assert.equal(pending.length,0,'A cleared selection must not start the previously queued scan.');
  panel.$set(timeInputs('timestamp'));await flush();await delay();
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
 panel.$set(timeInputs('timestamp'));await flush();if(name==='TimelinePanel')await delay();
 assert.equal(pending.length,2);
 pending[1].resolve(result);await flush();
 assert.deepEqual(state()[field],result);
 panel.$set(timeInputs(''));await flush();
 assert.equal(state()[field],null,'Already displayed results must also clear.');
 panel.$set(timeInputs('timestamp'));await flush();if(name==='TimelinePanel')await delay();
 assert.equal(pending.length,3);
 panel.$set(timeInputs(''));await flush();
 pending[2].reject(Error('Old scan failed'));await flush();
 assert.equal(state()[field],null);
 assert.equal(state().error,'',name+': an old failure must not appear under the unselected column.');
 assert.equal(state().loading,false);
 panel.$destroy();
}
`, 15_000));

test('Analyze inputs survive tool and project tab transitions without sharing settings', () => runSvelteTest(String.raw`
const {createWorkspaceController}=await import('./src/lib/workspaceController.ts');
const {initialAnalysisInputs}=await import('./src/lib/analysisInputs.ts');
document.addEventListener=()=>{};document.removeEventListener=()=>{};
const workspace=createWorkspaceController();
const detail=id=>({project:{meta:{id,name:id,total_records:2}},columns:['recorded','received'],
 columns_meta:[],column_kinds:{recorded:'datetime',received:'datetime'},column_max_chars:{},color_rules:[],iocs:[]});
const edited={
 time:{column:'received',gapSeconds:5,sessionMinutes:0,burstWindowSeconds:10,burstMin:2},
 stats:{column:'recorded',histogramMode:'datetime',rareMax:2,bucketCount:3},
 timeline:{column:'',view:'tags',fullPeriodScope:null},
};
workspace.projectDetail.set(detail('source'));
globalThis.__workspace=workspace;
globalThis.__annotations=writable({});
const Controls=await compileHeadless('FilterControls');
const source=await mountHeadless(Controls);
await source.$capture_state().selectTool('time');
source.$inject_state({analysisInputs:structuredClone(edited)});
await source.$capture_state().selectTool('timeline');
await source.$capture_state().selectTool('stats');
await source.$capture_state().selectTool('time');
assert.deepEqual(source.snapshotAnalysisInputs(),edited);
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
const Panel=await compileHeadless('TimePanel');
const panel=await mountHeadless(Panel,{open:true,inputs:restored.snapshotAnalysisInputs().time});
for(let i=0;i<6;i++){await Promise.resolve();await tick();}
const {column,gapSeconds,sessionMinutes,burstWindowSeconds,burstMin}=requests.at(-1);
assert.deepEqual({column,gapSeconds,sessionMinutes,burstWindowSeconds,burstMin},edited.time);
panel.$destroy();restored.$destroy();workspace.dispose();
`));

test('a datetime selector only infers a column for an uninitialized or removed selection', () => runSvelteTest(String.raw`
globalThis.__workspace={projectDetail:writable({project:{meta:{id:'case'}},columns:['timestamp','other'],
 column_kinds:{timestamp:'datetime',other:'string'}}),columnLabels:writable(new Map())};
const Select=await compileHeadless('TimeColumnSelect');
for(const [selection,expected] of [[null,'timestamp'],['',''],['other','other'],['removed','timestamp']]){
 const control=await mountHeadless(Select,{column:selection});
 assert.equal(control.$capture_state().column,expected);
 control.$destroy();
}
`));

test('column stats reloads a numeric histogram after visiting a text column', () => runSvelteTest(String.raw`
const flush=async()=>{for(let i=0;i<5;i++){await Promise.resolve();await tick();}};
for(const settled of [true,false]){
 const pending=[];const frequencies=[];let cancelled=0;
 const api={
  columnStats:async({column,rareMax})=>{frequencies.push(rareMax);return {column,kind:column==='amount'?'int':'string',top:[],rare:[]};},
  histogram:({column,buckets})=>new Promise(resolve=>pending.push({column,buckets,resolve})),
 };
 globalThis.__annotations=writable({});
 globalThis.__workspace={backend:writable(api),
  projectDetail:writable({project:{meta:{id:'case'}},columns:['amount','message'],column_kinds:{amount:'int',message:'string'}}),
  columnLabels:writable(new Map()),
  appliedFilters:writable({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null}),
  createReadScope:()=>({run:(_key,_api,work)=>work('request'),cancel(){cancelled++;},cancelAll(){cancelled++;},dispose(){}})};
 const Panel=await compileHeadless('StatsPanel');
 const panel=await mountHeadless(Panel,{open:true,column:'amount',rareMax:2,bucketCount:3});
 const state=()=>panel.$capture_state();
 const result=count=>({column:'amount',buckets:[{start:'1',end:'2',count}],missing:0,invalid:0,outside:0});
 await flush();
 assert.equal(pending.length,1);
 assert.equal(pending[0].buckets,3);
 assert.equal(frequencies.at(-1),2);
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
 assert.equal(frequencies.at(-1),2);
 if(!settled){
  pending[0].resolve(result(99));await flush();
  assert.equal(state().histogram,null,'A retired response must not populate the reselected column.');
  assert.equal(state().histogramLoading,true,'The replacement histogram remains pending.');
 }
 pending[1].resolve(result(2));await flush();
 assert.deepEqual(state().histogram,result(2));
 assert.equal(state().histogramLoading,false);
 panel.$destroy();
}
`));

test('column stats keeps the histogram when the filtered numeric column contains only missing values', () => runSvelteTest(String.raw`
const filters = {search:'', searchColumns:[], flagFilter:'all', bookmarkedOnly:false, condition:null};
const appliedFilters = writable(filters);
const histogramRequests = [];
const result = (search) => ({column:'score', kind:'int', missing:1, invalid:0, outside:0,
  buckets:[search ? {start:'',end:'',count:0} : {start:'10',end:'20',count:2}]});
const api = {
  columnStats: async ({column, search}) => ({column, kind: search ? 'null' : 'int', missing:1, top:[], rare:[]}),
  histogram: async ({search}) => { histogramRequests.push(search); return result(search); },
};
globalThis.__annotations = writable({});
globalThis.__workspace = {backend:writable(api), appliedFilters, columnLabels:writable(new Map()),
  projectDetail:writable({project:{meta:{id:'case'}}, columns:['score'], column_kinds:{score:'int'}}),
  createReadScope: () => ({run: (_key, _api, work) => work('request'),cancel(){},cancelAll(){},dispose(){}})};
const panel = await mountHeadless(await compileHeadless('StatsPanel'), {open:true,column:'score'});
await tick();
assert.deepEqual(panel.$capture_state().histogram, result(''));
appliedFilters.set({...filters, search:'keep'});
for (let i=0; i<4; i++) await tick();
const state = panel.$capture_state();
assert.equal(state.stats.kind, 'null');
assert.equal(state.numeric, true);
assert.deepEqual(state.histogram, result('keep'));
assert.equal(state.histogramTotal, 0);
assert.deepEqual(histogramRequests, [undefined, 'keep']);
panel.$destroy();
`));
