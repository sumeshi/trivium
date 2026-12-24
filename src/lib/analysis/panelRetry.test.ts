import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('stats and time panels retry unchanged inputs after a transient failure', () => runSvelteTest(String.raw`
const flush=async()=>{for(let i=0;i<6;i++){await Promise.resolve();await tick();}};
globalThis.__annotations=writable({});
const queries=writable({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null});
const scope=()=>({run:(_key,_api,work)=>work('request'),cancel(){},cancelAll(){},dispose(){}});

const statsCalls=[],histogramCalls=[];
const statsApi={
 columnStats:async args=>{statsCalls.push(args);if(statsCalls.length===1)throw Error('Temporary stats failure');
  return {column:'score',kind:'int',missing:0,top:[],rare:[]};},
 histogram:async args=>{histogramCalls.push(args);if(histogramCalls.length===1)throw Error('Temporary histogram failure');
  return {column:'score',kind:'int',buckets:[],missing:0,invalid:0,outside:0,full_range:null,auto_focused:false};},
};
globalThis.__workspace={backend:writable(statsApi),
 projectDetail:writable({project:{meta:{id:'case'}},columns:['score'],column_kinds:{score:'int'}}),
 columnLabels:writable(new Map()),analysisQuery:queries,createReadScope:scope};
const stats=await mountHeadless(await compileHeadless('analysis/StatsPanel'),{resultReady:true,column:'score'});
await flush();
assert.equal(statsCalls.length,1);
assert.equal(stats.$capture_state().error,'Temporary stats failure');
stats.$capture_state().retryStats();
await flush();
assert.equal(statsCalls.length,2);
assert.equal(stats.$capture_state().error,'');
assert.equal(stats.$capture_state().stats?.column,'score');
assert.equal(histogramCalls.length,1);
assert.equal(stats.$capture_state().histogramError,'Temporary histogram failure');
stats.$capture_state().retryHistogram();
await flush();
assert.equal(statsCalls.length,2);
assert.equal(histogramCalls.length,2);
assert.equal(stats.$capture_state().histogramError,'');
assert.equal(stats.$capture_state().histogram?.column,'score');
stats.$destroy();

let failTime=true;
const timeCalls=[];
const timeApi={timeAnalysis:async args=>{timeCalls.push(args);if(failTime){failTime=false;throw Error('Temporary time failure');}
 return {column:'timestamp',gaps:[],sessions:[],bursts:[],missing:0,invalid:0};}};
globalThis.__workspace={...globalThis.__workspace,backend:writable(timeApi),
 projectDetail:writable({project:{meta:{id:'case'}},columns:['timestamp'],column_kinds:{timestamp:'datetime'}})};
const {DEFAULT_TIME_ANALYSIS_INPUTS}=await import('./src/lib/analysis/analysisInputs.ts');
const time=await mountHeadless(await compileHeadless('analysis/TimePanel'),{
 resultReady:true,inputs:{...DEFAULT_TIME_ANALYSIS_INPUTS,column:'timestamp'}});
await flush();
assert.equal(timeCalls.length,1);
assert.equal(time.$capture_state().error,'Temporary time failure');
time.$capture_state().retryAnalysis();
await flush();
assert.equal(timeCalls.length,2);
assert.equal(time.$capture_state().error,'');
assert.equal(time.$capture_state().analysis?.column,'timestamp');
time.$destroy();
`));

test('timeline panel retries unchanged inputs after a transient failure', () => runSvelteTest(String.raw`
const timers=new Map();let nextTimer=0;
globalThis.setTimeout=(callback,delay=0)=>{const id=++nextTimer;timers.set(id,{callback,delay});return id;};
globalThis.clearTimeout=id=>timers.delete(id);
const flush=async()=>{for(let i=0;i<6;i++){await Promise.resolve();await tick();}};
const runTimers=async()=>{const scheduled=[...timers.values()];timers.clear();for(const timer of scheduled)timer.callback();await flush();};
globalThis.__annotations=writable({});
let failHistogram=true;
const calls=[];
const api={histogram:async args=>{calls.push(args);if(failHistogram){failHistogram=false;throw Error('Temporary timeline failure');}
 return {column:'timestamp',kind:'datetime',buckets:[],missing:0,invalid:0,outside:0,full_range:null,auto_focused:false};}};
globalThis.__workspace={backend:writable(api),
 appliedFilters:writable({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null}),
 analysisQuery:writable({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null}),
 resultAnnotationVersion:writable(0),
 projectDetail:writable({project:{meta:{id:'case'}},columns:['timestamp'],column_kinds:{timestamp:'datetime'}}),
 columnLabels:writable(new Map()),filterByRange(){},clearTimelineRange(){},
 createReadScope:()=>({run:(_key,_api,work)=>work('request'),cancel(){},cancelAll(){},dispose(){}})};
const panel=await mountHeadless(await compileHeadless('analysis/TimelinePanel'),{resultReady:true,column:'timestamp'});
await flush();await runTimers();
assert.equal(calls.length,1);
assert.equal(panel.$capture_state().error,'Temporary timeline failure');
panel.$capture_state().retryTimeline();
await flush();await runTimers();
assert.equal(calls.length,2);
assert.equal(panel.$capture_state().error,'');
assert.equal(panel.$capture_state().histogram?.column,'timestamp');
panel.$destroy();
`));
