import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('Timeline keeps Show all through a filter reset and restores manual bounds only for the same results', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const {presetCondition}=await import('./src/lib/stores/condition.ts');
const {parseTimelineNanos}=await import('./src/lib/analysis/timelineRange.ts');
const flush=async()=>{for(let i=0;i<6;i++){await Promise.resolve();await tick();}};
const timers=new Map();let nextTimer=0;
globalThis.setTimeout=(callback,delay=0)=>{const id=++nextTimer;timers.set(id,{callback,delay});return id;};
globalThis.clearTimeout=id=>timers.delete(id);
const runTimers=async()=>{const scheduled=[...timers.values()];timers.clear();for(const timer of scheduled)timer.callback();await flush();};
const workspace=createWorkspaceController();
const oldStart='1970-01-01T00:00:00.000000001Z';
const oldEnd='1970-01-01T00:00:00.000000003Z';
const start='2026-11-19T00:00:00.000000001Z';
const end='2026-11-19T00:00:00.000000009Z';
const bucket=(min,max,count)=>({start:min,end:max,count,end_inclusive:true,
 flags:{safe:0,suspicious:count,critical:0,unflagged:0}});
const manual={kind:'or',children:[
 {column:'Host',op:'eq',values:['WS01'],negated:false},
 {column:'EventID',op:'eq',values:['4624'],negated:false}]};
const scope={search:'review',searchColumns:['Host'],flagFilter:'suspicious',bookmarkedOnly:true,condition:manual};
const requests=[];
let emptyNext=false,onHold,remainingRange;
const holdRequest=()=>new Promise(started=>{onHold=started;});
const hasRange=node=>!!node&&('column'in node?node.column==='Timestamp'&&node.op==='ge':node.children.some(hasRange));
const resultFor=args=>({column:args.column,kind:'datetime',missing:0,invalid:0,
 buckets:hasRange(args.condition)?[bucket(start,end,2)]:args.focus?[bucket(start,end,2)]:[bucket(oldStart,oldEnd,1),bucket(start,end,2)],
 full_range:hasRange(args.condition)?{min:start,max:end}:{min:oldStart,max:end},
 outside:!hasRange(args.condition)&&args.focus?1:0,auto_focused:!hasRange(args.condition)&&args.focus});
workspace.backend.set({histogram:args=>{
 requests.push(structuredClone(args));
 if(onHold){const started=onHold;onHold=undefined;return new Promise(resolve=>started(()=>resolve(resultFor(args))));}
 if(emptyNext){emptyNext=false;return Promise.resolve({...resultFor(args),buckets:[],full_range:null,outside:0,auto_focused:false});}
 if(remainingRange)return Promise.resolve({...resultFor(args),full_range:remainingRange,
  buckets:args.range?[]:[bucket(remainingRange.min,remainingRange.max,1)],outside:args.range?1:0});
 return Promise.resolve(resultFor(args));
}});
workspace.projectDetail.set({project:{meta:{id:'case-a'}},columns:['Timestamp','OtherTime','Host','EventID'],
 column_kinds:{Timestamp:'datetime',OtherTime:'datetime'},column_max_chars:{},iocs:[],});
workspace.currentProjectId.set('case-a');
workspace.conditionTree.set(presetCondition(manual));
workspace.appliedFilters.set(structuredClone(scope));
globalThis.__workspace=workspace;
globalThis.__annotations=writable({});
const Panel=await compileHeadless('analysis/TimelinePanel');
let panel=await mountHeadless(Panel,{resultReady:true,column:'Timestamp'});
const state=()=>panel.$capture_state();
const wheel=deltaY=>{
 let consumed=false;
 state().handleWheel({deltaY,preventDefault(){consumed=true;}});
 return consumed;
};
const settle=async()=>{
 await flush();
 for(let round=0;round<50;round++){
  if(timers.size){await runTimers();continue;}
  if(!state().loading&&!state().inFlight)return;
  await flush();
 }
 assert.fail('timeline request did not settle');
};
const publish=()=>workspace.appliedFilters.update(current=>({...current,condition:structuredClone(get(workspace.conditionPayload))}));
const reopen=async()=>{
 const {column,view,viewport}=state();
 panel.$destroy();
 panel=await mountHeadless(Panel,{resultReady:true,column,view,viewport});
 await settle();
};
try{
 await settle();
 assert.equal(requests.length,1);
 assert.equal(state().histogram.outside,1,'initial focus may omit an old outlier');
 state().selectBuckets(0,0);await flush();
 assert.ok(hasRange(get(workspace.conditionPayload)));
 publish();await settle();
 assert.deepEqual(state().currentRange,state().fullRange,'the graph can already cover the entire filtered range');
 assert.equal(wheel(120),false,'the full period leaves scrolling to the drawer');
 await settle();
 assert.equal(requests.length,2);
 assert.equal(state().autoFocus,true);
 assert.equal(state().histogram.outside,0);
 state().showAll();await flush();
 assert.deepEqual(get(workspace.conditionPayload),manual,'Show all preserves the complete manual OR expression');
 assert.ok(hasRange(get(workspace.appliedFilters).condition),'the table has not published its next applied query yet');
 publish();await settle();
 const full=requests.at(-1);
 assert.equal(full.focus,false,'the asynchronous filter reset must not re-enable dense-period focus');
 assert.equal(full.range,null);
 assert.deepEqual(full.condition,manual);
 assert.equal(full.search,scope.search);assert.deepEqual(full.searchColumns,scope.searchColumns);
 assert.equal(full.flagFilter,scope.flagFilter);assert.equal(full.bookmarkedOnly,scope.bookmarkedOnly);
 assert.equal(state().histogram.outside,0);
 assert.deepEqual(state().histogram.full_range,{min:oldStart,max:end});
 assert.equal(state().histogram.buckets[0].start,oldStart);
 assert.equal(state().autoFocus,false);

 await reopen();
 assert.equal(requests.at(-1).focus,false,'revisiting Timeline keeps Show all for the same project and datetime column');
 assert.equal(state().histogram.outside,0);

 // A second selection creates a new range even after Show all.
 state().selectBuckets(1,1);await flush();
 assert.ok(hasRange(get(workspace.conditionPayload)));
 const timeGroup=get(workspace.conditionPayload).children.at(-1);
 const limits=timeGroup.children.map(part=>parseTimelineNanos(part.values[0]));
 assert.deepEqual(limits,[parseTimelineNanos(start),parseTimelineNanos(end)],'nanosecond bounds remain exact');
 assert.equal(limits[1]-limits[0],8n);
 emptyNext=true;publish();await settle();
 assert.equal(state().histogram.buckets.length,0,'a zero-event result can still be reset');
 state().showAll();publish();await settle();
 assert.deepEqual(get(workspace.conditionPayload),manual);
 assert.equal(requests.at(-1).focus,false);
 assert.equal(state().histogram.buckets[0].start,oldStart);
 const beforeZoom=requests.length;
 assert.equal(wheel(-120),true);await flush();
 assert.equal(wheel(-120),true);await settle();
 assert.equal(requests.length,beforeZoom+1);
 const zoomed=requests.at(-1).range;
 assert.ok(zoomed);
 workspace.resultToken.set('refreshed');await settle();
 assert.equal(requests.at(-1).expectedResultToken,'refreshed');
 assert.deepEqual(requests.at(-1).range,zoomed);
 workspace.sortKey.set('Host');workspace.resultToken.set('sorted');await settle();
 assert.equal(requests.at(-1).expectedResultToken,'sorted');
 assert.deepEqual(requests.at(-1).range,zoomed,'sorting the table preserves the timeline zoom');
 await state().setRange(state().navigation.panRight);await settle();
 const panned=requests.at(-1).range;
 assert.notDeepEqual(panned,zoomed);
 await reopen();
 assert.deepEqual(requests.at(-1).range,panned,'the same results restore the zoomed and panned period');
 assert.equal(requests.at(-1).focus,false);
 workspace.appliedFilters.update(filters=>({...filters,search:'changed'}));
 await reopen();
 assert.equal(requests.at(-1).range,null,'a different filter scope cannot inherit a manual period');
 assert.equal(requests.at(-1).focus,true);
 assert.equal(wheel(-120),true);await settle();
 remainingRange={min:oldStart,max:oldEnd};
 const count=requests.length;
 await reopen();
 assert.equal(requests.length,count+2,'bookmarks moved outside the saved range, so refocus once');
 assert.equal(requests.at(-1).focus,true);
 assert.deepEqual(state().currentRange,remainingRange);
 remainingRange=null;
 // Changing columns retires a pending older request and resets its view intent.
 const heldZoom=holdRequest();assert.equal(wheel(-120),true);
 await flush();await runTimers();
 const releaseZoom=await heldZoom;
 assert.ok(requests.at(-1).range,'the zoom request is held');
 state().showAll();await flush();
 panel.$set({column:'OtherTime'});await flush();
 assert.equal(state().histogram,null);
 releaseZoom();await settle();
 assert.equal(requests.at(-1).column,'OtherTime');
 assert.equal(requests.at(-1).focus,true,'full-period preference belongs to its selected datetime column');
 assert.equal(requests.at(-1).range,null);
 assert.equal(state().histogram.column,'OtherTime');
 state().showAll();await settle();
 workspace.projectDetail.update(detail=>({...detail,project:{meta:{id:'case-b'}}}));await settle();
 assert.equal(requests.at(-1).projectId,'case-b');
 assert.equal(requests.at(-1).focus,true,'another investigation starts with its own initial view');
 assert.equal(state().error,'');
 // A pending Show all can replace a 2026 interval with a 1970 interval at the
 // same screen position while the mouse is still down.
 const before=get(workspace.conditionPayload);
 panel.$inject_state({svgEl:{getScreenCTM:()=>({inverse:()=>({})}),
  createSVGPoint:()=>({x:0,y:0,matrixTransform(){return this;}})}});
 const pointer={button:0,clientX:1,clientY:20,preventDefault(){}};
 state().startDrag(pointer);await flush();
 assert.equal(state().selection.start,0);
 const heldReset=holdRequest();state().showAll();
 await flush();await runTimers();
 const releaseReset=await heldReset;
 assert.equal(state().histogram.buckets[0].start,start);
 assert.equal(state().selection,null,'refresh retires a gesture on the old graph');
 state().inspectWithKeyboard({key:'Enter',preventDefault(){}});await flush();
 assert.deepEqual(get(workspace.conditionPayload),before,'the previous histogram cannot filter during refresh');
 state().startDrag(pointer);await flush();
 assert.equal(state().selection,null,'a graph still updating cannot preview an unusable selection');
 releaseReset();await settle();
 assert.equal(state().histogram.buckets[0].start,oldStart);
 const release=()=>window.dispatchEvent({type:'mouseup',button:0});
 release();await flush();
 assert.deepEqual(get(workspace.conditionPayload),before,'a stale drag must not filter the replacement interval');
 state().startDrag(pointer);
 window.dispatchEvent({type:'blur'});release();await flush();
 assert.deepEqual(get(workspace.conditionPayload),before,'losing window focus cancels selection');
 state().startDrag(pointer);
 window.dispatchEvent({type:'mouseup',button:2});await flush();
 assert.deepEqual(get(workspace.conditionPayload),before,'releasing a different button keeps the drag active');
 release();await flush();
 const selected=get(workspace.conditionPayload).children.at(-1).children.find(term=>term.op==='ge');
 assert.equal(selected.column,'OtherTime');
 assert.equal(selected.values[0],oldStart,'a fresh gesture filters the interval now on screen');
}finally{panel.$destroy();workspace.dispose();}
`));

test('a constant timestamp has one centered interval with exact hover, keyboard, flag, tag and filter results', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const {parseTimelineNanos}=await import('./src/lib/analysis/timelineRange.ts');
const flush=async()=>{for(let i=0;i<6;i++){await Promise.resolve();await tick();}};
const timers=new Map();let nextTimer=0;
globalThis.setTimeout=(callback,delay=0)=>{const id=++nextTimer;timers.set(id,{callback,delay});return id;};
globalThis.clearTimeout=id=>timers.delete(id);
const runTimers=async()=>{const scheduled=[...timers.values()];timers.clear();for(const timer of scheduled)timer.callback();await flush();};
const workspace=createWorkspaceController();
const timestamp='2026-11-19T00:00:00.000000001';
// The engine puts all rows in the first inclusive bucket and pads its response
// with empty half-open intervals at the same timestamp.
const buckets=Array.from({length:60},(_,index)=>({
 start:timestamp,end:timestamp,count:index===0?3:0,end_inclusive:index===0,
 flags:{safe:0,suspicious:0,critical:index===0?1:0,unflagged:index===0?2:0},
}));
const tags={series:[{tag:'review',counts:[2,...Array(59).fill(0)]}],untagged:[1,...Array(59).fill(0)],omittedTags:0};
const requests=[];
workspace.backend.set({histogram:async({tagBreakdown,focus})=>{
 requests.push(focus);
 return {column:'Timestamp',kind:'datetime',buckets,missing:1,invalid:1,outside:0,
  full_range:{min:timestamp,max:timestamp},auto_focused:false,...(tagBreakdown?{tags}:{})};
}});
workspace.projectDetail.set({project:{meta:{id:'constant-case'}},columns:['Timestamp'],
 column_kinds:{Timestamp:'string'},column_max_chars:{},iocs:[],});
workspace.currentProjectId.set('constant-case');
globalThis.__workspace=workspace;
globalThis.__annotations=writable({});
const Panel=await compileHeadless('analysis/TimelinePanel');
const panel=await mountHeadless(Panel,{resultReady:true,column:'Timestamp'});
const state=()=>panel.$capture_state();
const settle=async()=>{
 await flush();
 for(let round=0;round<50;round++){
  if(timers.size){await runTimers();continue;}
  if(!state().loading&&!state().inFlight)return;
  await flush();
 }
 assert.fail('timeline request did not settle');
};
try{
 await settle();
 const {axisTicks,barInset,barWidth,bucketTotal,plotLeft,slotWidth,viewWidth}=state();
 assert.equal(bucketTotal,3);
 state().showAll();await settle();
 assert.deepEqual(requests,[true],'Show all can reuse an automatic scan that covered the full period');
 assert.equal(state().autoFocus,false);
 assert.equal(state().buckets.length,1);
 assert.equal(state().histogram.buckets.length,60);
 assert.deepEqual(state().navigation,{zoomIn:null,zoomOut:null,panLeft:null,panRight:null});
 assert.equal(axisTicks.length,1);
 assert.equal(plotLeft+slotWidth/2,axisTicks[0].position*viewWidth);
 assert.equal(plotLeft+barInset+barWidth/2,axisTicks[0].position*viewWidth);
 assert.equal(get(workspace.conditionPayload),null);
 panel.$inject_state({svgEl:{
  getScreenCTM:()=>({inverse:()=>({})}),
  createSVGPoint:()=>({x:0,y:0,matrixTransform(){return {x:this.x,y:this.y};}}),
 }});
 const pointer=x=>({button:0,clientX:x,clientY:20,preventDefault(){}});
 state().inspectBucket(pointer(viewWidth/2));await flush();
 assert.equal(state().inspectedIndex,0);
 assert.equal(state().inspectedBucket.count,3);
 assert.equal(state().inspectedBucket.flags.critical,1);
 for (const key of ['ArrowRight','End','Home','ArrowLeft']) {
  state().inspectWithKeyboard({key,preventDefault(){}});await flush();
  assert.equal(state().inspectedIndex,0);
 }
 panel.$set({view:'tags'});await settle();
 assert.deepEqual(requests,[true,false],'a fresh tag breakdown respects the explicit full period');
 assert.deepEqual(state().inspectedTags,[{tag:'review',count:2},{tag:null,count:1}]);
 state().inspectWithKeyboard({key:'Enter',preventDefault(){}});await settle();
 const checkExactBounds=condition=>{
  assert.ok(condition,'the selection applies the one instant as a range');
  const terms=condition.children;
  assert.deepEqual(terms.map(term=>term.op),['ge','le']);
  assert.deepEqual(terms.map(term=>parseTimelineNanos(term.values[0])),[
   parseTimelineNanos(timestamp),parseTimelineNanos(timestamp),
  ]);
 };
 checkExactBounds(get(workspace.conditionPayload));
 state().startDrag(pointer(1));await flush();
 assert.equal(state().selection.start,0);
 state().moveDrag(pointer(viewWidth-1));await flush();
 assert.equal(state().selection.end,0);
 const preview=state().inspectedBucket;
 assert.deepEqual([preview.start,preview.end,preview.end_inclusive,preview.count],
  [timestamp,timestamp,true,3],'the selection preview includes the same exact point as the filter');
 state().endDrag();await flush();
 checkExactBounds(get(workspace.conditionPayload));
}finally{panel.$destroy();workspace.dispose();}
`));

test('reopening a project lets a new timeline selection replace its saved range on another column', () => runSvelteTest(String.raw`
globalThis.window={dispatchEvent(){}};
globalThis.document={dispatchEvent(){},activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.Element=class {};globalThis.HTMLElement=class {};
const {get}=await import('svelte/store');
const Project=await compileHeadless('ProjectView');
const detail={project:{meta:{id:'saved-range',name:'two-times.csv',total_records:2,flagged_records:0}},
 columns:['Created','Modified'],column_kinds:{Created:'datetime',Modified:'datetime'},column_max_chars:{},iocs:[]};
let disk=null;
const backend={loadViewState:async()=>({status:disk?'ok':'missing',state:disk}),
 saveViewState:async({state})=>{disk=JSON.parse(JSON.stringify(state));},cancelRequest:async()=>0,
 queryProjectRows:async()=>({offset:0,rows:[],total_rows:2,total_filtered_rows:0,annotated_total:0,annotated_filtered:0,annotation_revision:0})};
const open=async()=>{
 const project=await mountHeadless(Project,{projectDetail:detail,backend});
 for(let i=0;i<25;i++){await Promise.resolve();await tick();}
 assert.equal(project.$capture_state().initialized,true);
 return project;
};
const first=await open();
const original=first.$capture_state().workspace;
original.filterByRange('Created','2026-01-01','2026-01-02');
await first.$capture_state().view.flushPersist('saved-range');
first.$destroy();
const reopened=await open();
try{
 const workspace=reopened.$capture_state().workspace;
 const filteredColumns=()=>get(workspace.conditionTree).children.map(node=>node.period?.column);
 assert.deepEqual(filteredColumns(),['Created']);
 workspace.filterByRange('Modified','2026-02-01','2026-02-02');
 assert.deepEqual(filteredColumns(),['Modified'],'the previously selected Created period must not silently restrict the new results');
}finally{reopened.$destroy();}
`));

test('switching a time column publishes the next drilldown scope and preserves independent rules', () => runSvelteTest(String.raw`
globalThis.window={dispatchEvent(){}};
globalThis.document={dispatchEvent(){},activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.Element=class {};globalThis.HTMLElement=class {};
const {get}=await import('svelte/store');
const Project=await compileHeadless('ProjectView');
const Controls=await compileHeadless('filters/FilterControls');
const Select=await compileHeadless('analysis/TimeColumnSelect');
const detail={project:{meta:{id:'switch-range',name:'dates.csv',total_records:3,flagged_records:0}},
 columns:['Modified','Created'],column_kinds:{Modified:'datetime',Created:'datetime'},column_max_chars:{},iocs:[]};
const backend={loadViewState:async()=>({status:'missing'}),saveViewState:async()=>{},cancelRequest:async()=>0,
 queryProjectRows:async()=>({offset:0,rows:[],total_rows:3,total_filtered_rows:0,annotated_total:0,annotated_filtered:0,annotation_revision:0})};
for(const source of ['timeline','time-analysis']){
 const project=await mountHeadless(Project,{projectDetail:detail,backend});
 for(let i=0;i<25;i++)await tick();
 const {workspace,submitSearch}=project.$capture_state();
 globalThis.__workspace=workspace;
 const other=source==='timeline'?'time-analysis':'timeline';
 workspace.filterByRange('Created','2026-01-01','2026-01-31',other);
 workspace.addFilterCondition('Modified','ne','');
 const independent=get(workspace.conditionPayload);
 workspace.filterByRange('Created','2026-01-01','2026-01-01',source);
 workspace.restoreViewConditions(structuredClone(get(workspace.conditionTree)));
 await submitSearch();
 const before=get(workspace.appliedFilters);
 const tool=source==='timeline'?'timeline':'time';
 const controls=await mountHeadless(Controls);
 controls.$capture_state().selectTool(tool);await tick();
 const column=()=>controls.snapshotAnalysisInputs()[tool].column;
 const selector=await mountHeadless(Select,{source,column:column()});
 selector.$on('submit',submitSearch);
 const choose=async next=>{
  await selector.$capture_state().selectColumn(next);
  const inputs=controls.snapshotAnalysisInputs();
  inputs[tool].column=selector.$capture_state().column;
  controls.$inject_state({analysisInputs:inputs});await tick();
 };
 assert.equal(column(),'Created','opening follows the saved range without clearing it');
 await choose('Created');
 assert.equal(get(workspace.appliedFilters),before);
 await choose('');
 assert.deepEqual(get(workspace.appliedFilters).condition,independent,'clearing removes only the selected interval');
 assert.equal(column(),'');
 workspace.goBack();await submitSearch();
 assert.deepEqual(get(workspace.appliedFilters),before);
 assert.equal(column(),'Created','Back restores a cleared column with its interval');
 await choose('Modified');
 assert.equal(column(),'Modified');
 assert.deepEqual(get(workspace.appliedFilters).condition,independent,'the new scan cannot use the old range during debounce');
 assert.equal(get(workspace.pendingFilters),null);
 workspace.goBack();await submitSearch();
 assert.deepEqual(get(workspace.appliedFilters),before);
 assert.equal(column(),'Created','Back follows the restored interval');
 await choose('Modified');
 assert.deepEqual(get(workspace.conditionPayload),independent,'switching replaces only this panel’s restored interval');
 workspace.filterByRange('Modified','2026-02-01','2026-02-02',source);
 workspace.patchCondition(get(workspace.conditionTree).children.at(-1).children[0].id,{value:'2026-02-02'});
 const edited=get(workspace.conditionPayload);
 await choose('Created');
 assert.deepEqual(get(workspace.conditionPayload),edited,'a manually edited period remains a rule');
 selector.$destroy();controls.$destroy();project.$destroy();
}
`));
