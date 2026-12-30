import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const fixture = String.raw`
const focused=[];
globalThis.HTMLElement=class {
 constructor(name){this.name=name;this.isConnected=true;this.disabled=false;this.hidden=false;this.tabIndex=0;}
 focus(options){document.activeElement=this;focused.push({name:this.name,options});}
 matches(selector){return selector===":disabled" && this.disabled;}
 getClientRects(){return this.hidden?[]:[{}];}
};
const trigger=new HTMLElement('trigger');
document.activeElement=trigger;
const close=new HTMLElement('close'),all=new HTMLElement('all'),current=new HTMLElement('current'),
 selected=new HTMLElement('selected'),cancel=new HTMLElement('cancel'),submit=new HTMLElement('export');
const controls=[close,all,current,selected,cancel,submit];
selected.disabled=true;
const element=new HTMLElement('dialog');
element.contains=target=>controls.includes(target);
element.querySelectorAll=()=>controls;
const snapshot={query:{search:'evidence',searchColumns:['c1'],condition:null,flagFilter:'all',bookmarkedOnly:false,
 sortKey:null,sortDirection:'asc'},selection:{ids:new Set([4,9])},totalRows:100,totalFilteredRows:10,selectedCount:2,
 allColumns:['c1','c2','c3'],visibleColumns:['c1'],annotationSourceLabels:new Map([['c2','trivium-memo_2']])};
const original=structuredClone(snapshot);
const Dialog=await compileHeadless('exports/ExportDialog');
const dialog=await mountHeadless(Dialog,{snapshot});
const events=[];
dialog.$on('close',()=>events.push(['close']));
dialog.$on('export',event=>events.push(['export',event.detail]));
const key=(value,extra={})=>({key:value,code:value,prevented:0,stopped:0,
 preventDefault(){this.prevented++;},stopPropagation(){this.stopped++;},...extra});
`;

test('export modal starts on a safe control and restores only a connected trigger', () => runSvelteTest(fixture + String.raw`
dialog.$inject_state({dialogEl:element,closeButton:close});await tick();
assert.equal(typeof dialog.$capture_state().mountDialog,'function','the modal owns initial focus');
dialog.$capture_state().mountDialog();
assert.equal(document.activeElement,close);
assert.deepEqual(focused.at(-1),{name:'close',options:{preventScroll:true}});
dialog.$destroy();
assert.equal(document.activeElement,trigger);
assert.deepEqual(focused.at(-1),{name:'trigger',options:{preventScroll:true}});
const count=focused.length;dialog.$capture_state().mountDialog();
assert.equal(focused.length,count,'a destroyed modal must not steal focus');

const second=await mountHeadless(Dialog,{snapshot});
second.$inject_state({dialogEl:element,closeButton:close});await tick();
second.$capture_state().mountDialog();trigger.isConnected=false;
const before=focused.length;second.$destroy();
assert.equal(focused.length,before,'a removed tab or trigger must not receive focus');
`));

test('export Tab boundaries stay inside while radio navigation remains native', () => runSvelteTest(fixture + String.raw`
dialog.$inject_state({dialogEl:element,closeButton:close});await tick();
const keyboard=dialog.$capture_state().keyboard;
assert.equal(typeof keyboard,'function','the modal owns its keyboard focus loop');
document.activeElement=close;
const reverse=key('Unidentified',{code:'Tab',keyCode:9,shiftKey:true});keyboard(reverse);
assert.equal(document.activeElement,submit);assert.equal(reverse.prevented,1);assert.equal(reverse.stopped,1);
const forward=key('Tab');keyboard(forward);
assert.equal(document.activeElement,close);assert.equal(forward.prevented,1);
const legacyReverse=key('Unidentified',{code:'',keyCode:9,shiftKey:true});keyboard(legacyReverse);
assert.equal(document.activeElement,submit);assert.equal(legacyReverse.prevented,1);
document.activeElement=current;
const tab=key('Tab');keyboard(tab);
assert.equal(tab.prevented,0,'normal Tab inside the radio groups uses the browser tab order');
const arrow=key('ArrowRight');keyboard(arrow);
assert.equal(arrow.prevented,0,'native radio arrow-key changes must not be suppressed');
assert.equal(arrow.stopped,1,'background shortcuts cannot receive dialog keys');
submit.disabled=true;cancel.hidden=true;document.activeElement=current;
const skip=key('Tab');keyboard(skip);
assert.equal(document.activeElement,close,'disabled and hidden trailing controls are excluded');
assert.equal(skip.prevented,1);
document.activeElement=trigger;
const outside=key('Tab');keyboard(outside);
assert.equal(document.activeElement,close,'a stray outside focus returns to the modal');
assert.equal(outside.prevented,1);
for(const control of controls)control.disabled=true;
const empty=key('Tab');keyboard(empty);
assert.equal(document.activeElement,element,'the dialog itself is the fallback when no controls can focus');
assert.equal(empty.prevented,1);
dialog.$destroy();
`));

test('export Escape cancels without bubbling and a stray Enter never exports', () => runSvelteTest(fixture + String.raw`
dialog.$inject_state({dialogEl:element,closeButton:close});await tick();
const keyboard=dialog.$capture_state().keyboard;
assert.equal(typeof keyboard,'function');
const enter=key('Enter');keyboard(enter);
assert.deepEqual(events,[]);assert.equal(enter.prevented,0);assert.equal(enter.stopped,1);
const escape=key('Escape');keyboard(escape);
assert.deepEqual(events,[['close']]);assert.equal(escape.prevented,1);assert.equal(escape.stopped,1);
dialog.$destroy();
`));

test('export keeps the captured scope, column and annotation options when submitted', () => runSvelteTest(fixture + String.raw`
dialog.$capture_state().submit();
assert.deepEqual(events.pop(),['export',{scope:'filtered',includeAnnotations:true}]);
dialog.$inject_state({scope:'selected',columnMode:'visible',includeAnnotations:false});await tick();
dialog.$capture_state().submit();
assert.deepEqual(events.pop(),['export',{scope:'selected',columns:['c1'],includeAnnotations:false}]);
const hidden={...snapshot,visibleColumns:[]};
const render=await renderTemplate('exports/ExportDialog',source=>source.replace(/import PanelHeader from [^;]+;/,'const PanelHeader=()=>{};'));
const visible=render({snapshot:hidden}).match(/<input[^>]*value="visible"[^>]*>/)?.[0];
assert.ok(visible&&!visible.includes('disabled'),'zero visible columns can be selected');
dialog.$set({snapshot:hidden});await tick();
dialog.$capture_state().submit();
assert.equal(events.length,0,'an empty export is blocked');
dialog.$inject_state({includeAnnotations:true});await tick();
dialog.$capture_state().submit();
assert.deepEqual(events.pop(),['export',{scope:'selected',columns:[],includeAnnotations:true}]);
dialog.$inject_state({scope:'all',columnMode:'all',includeAnnotations:true});await tick();
dialog.$capture_state().submit();
assert.deepEqual(events.pop(),['export',{scope:'all',includeAnnotations:true}]);
assert.deepEqual(snapshot,original,'focus and option changes must not mutate the applied-query snapshot');
dialog.$destroy();
`));

test('visible JSON columns disclose hidden descendants only inside selected parents', () => runSvelteTest(fixture + String.raw`
const detail={...snapshot,annotationSourceLabels:new Map(),
 jsonParents:[{id:'c0',label:'user',children:['c1','c3'],partial:false}],
 allColumns:['c0','c1','c2','c3','c4'],visibleColumns:['c0','c2']};
const parents=()=>dialog.$capture_state().jsonParentLabels;
dialog.$set({snapshot:detail});await tick();
assert.deepEqual(parents(),[]);
dialog.$inject_state({columnMode:'visible'});await tick();
assert.deepEqual(parents(),['user']);
dialog.$capture_state().submit();
assert.deepEqual(events.pop(),['export',{scope:'filtered',columns:['c0','c2'],includeAnnotations:true}]);
dialog.$set({snapshot:{...detail,visibleColumns:['c0','c1','c3']}});await tick();
assert.deepEqual(parents(),[],'unrelated hidden columns do not trigger a warning');
dialog.$set({snapshot:{...detail,visibleColumns:['c1']}});await tick();
assert.deepEqual(parents(),[],'children do not contain parent values');
const grouped={...detail,jsonParents:[
 {id:'c1',label:'user/details',children:['c2'],partial:true},
 {id:'c0',label:'user',children:['c1','c3'],partial:false}
]};
dialog.$set({snapshot:grouped});dialog.$inject_state({columnMode:'all'});await tick();
assert.deepEqual(parents(),['user/details','user'],'an omitted group field remains in both ancestors');
dialog.$set({snapshot:{...grouped,visibleColumns:['c3']}});dialog.$inject_state({columnMode:'visible'});await tick();
assert.deepEqual(parents(),[]);
dialog.$destroy();
`));

test('original annotation columns are only excluded on request and cannot leave an empty CSV', () => runSvelteTest(fixture + String.raw`
dialog.$set({snapshot:{...snapshot,possibleAnnotationLabels:new Map([['c3','trivium-memo']])}});
dialog.$inject_state({includeAnnotations:false});await tick();
assert.deepEqual(dialog.$capture_state().originalLabels,['trivium-memo_2']);
assert.deepEqual(dialog.$capture_state().possibleLabels,['trivium-memo']);
dialog.$capture_state().submit();
assert.deepEqual(events.pop(),['export',{scope:'filtered',includeAnnotations:false}]);
dialog.$inject_state({excludeOriginalAnnotations:true});await tick();
dialog.$capture_state().submit();
assert.deepEqual(events.pop(),['export',{scope:'filtered',columns:['c1','c3'],includeAnnotations:false}]);
dialog.$inject_state({excludePossibleAnnotations:true});await tick();
dialog.$capture_state().submit();
assert.deepEqual(events.pop(),['export',{scope:'filtered',columns:['c1'],includeAnnotations:false}]);
dialog.$inject_state({columnMode:'visible'});await tick();
assert.deepEqual(dialog.$capture_state().originalLabels,[]);
assert.deepEqual(dialog.$capture_state().possibleLabels,[]);
dialog.$set({snapshot:{...snapshot,visibleColumns:['c2']}});await tick();
assert.equal(dialog.$capture_state().canExport,false);
dialog.$capture_state().submit();
assert.equal(events.length,0);
dialog.$inject_state({includeAnnotations:true});await tick();
dialog.$capture_state().submit();
assert.deepEqual(events.pop(),['export',{scope:'filtered',columns:[],includeAnnotations:true}]);
dialog.$destroy();
`));

test('export and bulk Apply wait for annotation-dependent results to settle', () => runSvelteTest(String.raw`
import { queueAnnotationWrite } from './src/lib/annotations/annotationWrites.ts';
import { markAnnotationsChanged } from './src/lib/annotations/annotationVersions.ts';
globalThis.window={dispatchEvent(){}};
document.documentElement={style:{setProperty(){}}};
globalThis.Element=class {};globalThis.HTMLElement=class {};
const View=await compileHeadless('ProjectView');
const Panel=await compileHeadless('annotations/BulkControls');
const turn=()=>new Promise(resolve=>setImmediate(resolve));
for(const selected of [false,true]){
 const id='export-'+selected;
 const detail={project:{meta:{id,name:id,total_records:2,flagged_records:0}},
  columns:['c1'],column_kinds:{c1:'string'},column_max_chars:{},iocs:[]};
 let revision=0;
 const write=Promise.withResolvers(),refresh=Promise.withResolvers();
 const applied=[];
 const backend={loadViewState:async()=>({status:'missing'}),saveViewState:async()=>{},cancelRequest:async()=>0,
  bulkApply:async args=>{applied.push([args.target,args.expectedResultToken]);return {updated:0};},
  queryProjectRows:async args=>{
   const remaining=args.flagFilter==='none' && revision ? [1] : [0,1];
   if(revision)await refresh.promise;
   return {offset:0,total_rows:2,total_filtered_rows:remaining.length,result_token:"rows-"+revision,rows:remaining.map(row_index=>({
    row_index,cells:{},flag:'',memo:'',tags:[],bookmarked:false
   })),annotated_total:revision,annotated_filtered:0,annotation_revision:revision,matching_selected_row_ids:[]};
  }};
 const view=await mountHeadless(View,{projectDetail:detail,backend});
 const state=()=>view.$capture_state();
 await turn();
 state().workspace.flagFilter.set('none');
 await state().submitSearch();await turn();
 if(selected)state().workspace.toggleRowSelection(0);
 globalThis.__workspace=state().workspace;
 const panel=await mountHeadless(Panel);
 const apply=async(target='filtered')=>{
  state().workspace.bulkEditor.edit({target,memo:'reviewed'});await tick();
  await panel.$capture_state().run('apply');
 };
 const saving=queueAnnotationWrite(id,async()=>{
  await write.promise;
  revision++;
  markAnnotationsChanged(id,{previousFlag:'',flag:'critical',bookmarked:false,bookmarkChanged:false,tagsChanged:false});
 });
 state().openExportDialog();
 assert.equal(state().exportSnapshot,null,'save still pending');
 await apply();
 assert.match(panel.$capture_state().error,/Wait for annotation changes/);
 if(selected){
  await apply('selection');
  assert.match(panel.$capture_state().error,/Wait for annotation changes/);
 }
 await apply('all');
 assert.deepEqual(applied,[['all',undefined]],'only All rows is independent of the pending result');
 applied.length=0;
 write.resolve();await saving;
 assert.match(state().workspace.captureRows('filtered'),/Wait for annotation changes/);
 state().openExportDialog();
 assert.equal(state().exportSnapshot,null,'refresh has not returned');
 await apply();
 assert.equal(panel.$capture_state().cannotApply,true);
 assert.deepEqual(applied,[]);
 refresh.resolve();await turn();
 const {promise:pendingNote,resolve:finishNote}=Promise.withResolvers();
 const note=queueAnnotationWrite(id,()=>pendingNote,{affectsFilters:false});
 await apply();
 assert.deepEqual(applied,[['filtered','rows-1']]);
 state().openExportDialog();
 assert.equal(state().exportSnapshot.query.expectedResultToken,'rows-1');
 assert.equal(state().exportSnapshot.totalFilteredRows,1);
 assert.deepEqual(state().exportSnapshot.selection.ids,new Set());
 finishNote();await note;
 panel.$destroy();view.$destroy();
}
`));

test('CSV destination selection protects its source and hands approved exports to the background job', () => runSvelteTest(String.raw`
globalThis.window={dispatchEvent(){}};
document.documentElement={style:{setProperty(){}}};
globalThis.Element=class {};globalThis.HTMLElement=class {};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
let choose, rejectChoice, finish, start;
const started=new Promise(resolve=>{start=resolve;});
const exports=[],forgotten=[];
mockIPC((command,args)=>{
 if(command==='forget_save_destination'){forgotten.push(args);return;}
 assert.equal(command,'choose_save_destination');
 assert.equal(args.projectId,'source-case');
 return new Promise((resolve,reject)=>{choose=resolve;rejectChoice=reject;});
});
const detail={project:{meta:{id:'source-case',name:'Original case',total_records:3,flagged_records:0}},
 columns:['c1'],column_kinds:{c1:'string'},column_max_chars:{},iocs:[]};
const api={loadViewState:async()=>({status:'missing'}),saveViewState:async()=>{},cancelRequest:async()=>0,
 queryProjectRows:async()=>({offset:0,rows:[],total_rows:3,total_filtered_rows:3,
  annotated_total:0,annotated_filtered:0,annotation_revision:0})};
const runProjectExport=(args,name)=>{exports.push({args,name});start();return new Promise(resolve=>{finish=resolve;});};
const View=await compileHeadless('ProjectView');
const view=await mountHeadless(View,{projectDetail:detail,backend:api,runProjectExport,tabName:()=> 'source.csv [12345678]'});
const notifications=[];
view.$on('notify',event=>notifications.push(event.detail));
await new Promise(resolve=>setImmediate(resolve));await tick();
const state=view.$capture_state();
const options={scope:'filtered',columns:['c1'],includeAnnotations:false};
assert.equal(view.canAutoNavigate(),true);
state.openExportDialog();await tick();
assert.equal(view.canAutoNavigate(),false,'keep the source while export options are visible');
const cancelled=state.runExport(options);
assert.equal(view.canAutoNavigate(),false,'keep the source until the picker resolves');
choose(null);await cancelled;
assert.deepEqual(exports,[]);
assert.equal(view.canAutoNavigate(),true,'cancelling returns navigation to normal');

state.openExportDialog();await tick();
const rejected=state.runExport(options);
const message='Choose a filename with a .csv extension to export these rows.';
rejectChoice(message);await rejected;
assert.deepEqual(notifications,[{message,tone:'error'}]);
assert.deepEqual(exports,[]);
assert.equal(view.canAutoNavigate(),true,'a rejected filename leaves the export ready to retry');

const {queueAnnotationWrite}=await import('./src/lib/annotations/annotationWrites.ts');
const hold=Promise.withResolvers();
const edit=queueAnnotationWrite('source-case',()=>hold.promise,{optimistic:true});
state.openExportDialog();await tick();
const waiting=state.runExport({...options,includeAnnotations:true});
const refused=assert.rejects(edit,{rejection:'Flag changed.'});
hold.reject({rejection:'Flag changed.'});
await refused;
choose('/chosen/existing.csv');
await Promise.race([waiting,started]);
assert.deepEqual(exports,[],'the rejected edit invalidated the export while the picker was open');
assert.match(notifications.at(-1).message,/Export stopped/);
assert.deepEqual(forgotten.pop(),{kind:'project',projectId:'source-case',destination:'/chosen/existing.csv'});

state.openExportDialog();await tick();
const exporting=state.runExport(options);
assert.equal(view.canAutoNavigate(),false);
choose('/chosen/source.csv');await started;
assert.deepEqual(exports,[{args:{projectId:'source-case',destination:'/chosen/source.csv',scope:'filtered',
  search:'',searchColumns:[],condition:null,flagFilter:'all',bookmarkedOnly:false,sortKey:null,sortDirection:'asc',
  tableFormats:{},columns:['c1'],includeAnnotations:false,allowOverwrite:true},name:'source.csv [12345678]'}]);
assert.equal(view.canAutoNavigate(),true,'a running background export no longer holds tab navigation');
finish();await exporting;
state.openExportDialog();await tick();
const stale=state.runExport(options);
view.$destroy();
choose('/chosen/stale.csv');await stale;
assert.deepEqual(forgotten,[{kind:'project',projectId:'source-case',destination:'/chosen/stale.csv'}]);
clearMocks();
`));

test('export modal focuses its close control and restores its trigger from onMount', () => runSvelteTest(String.raw`
const focused=[];
globalThis.HTMLElement=class {
 constructor(name){this.name=name;this.isConnected=true;}
 focus(options){document.activeElement=this;focused.push({name:this.name,options});}
};
const trigger=new HTMLElement('trigger');
document.activeElement=trigger;
const close=new HTMLElement('close');
const snapshot={query:{search:'',searchColumns:[],condition:null,flagFilter:'all',bookmarkedOnly:false,sortKey:null,sortDirection:'asc'},
 selection:{ids:new Set()},totalRows:0,totalFilteredRows:0,selectedCount:0,allColumns:[],visibleColumns:[]};
const Dialog=await compileHeadless('exports/ExportDialog');
const dialog=await mountHeadless(Dialog,{snapshot},{inject:{closeButton:close,dialogEl:{}}});
assert.equal(document.activeElement,close,'mount focuses the close control without a manual call');
assert.deepEqual(focused,[{name:'close',options:{preventScroll:true}}]);
dialog.$destroy();
assert.equal(document.activeElement,trigger,'destroy restores the trigger captured at mount');
`));
