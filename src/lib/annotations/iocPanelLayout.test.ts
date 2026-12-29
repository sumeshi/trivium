import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('clean IOC import and export pickers hold navigation until their case-owned work finishes', () => runSvelteTest(String.raw`
import { mockIPC, clearMocks } from '@tauri-apps/api/mocks';
import { get } from 'svelte/store';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
import { createBackend } from './src/lib/backend.ts';
globalThis.window={};
globalThis.document={dispatchEvent(){},removeEventListener(){}};
const workspace=createWorkspaceController();globalThis.__workspace=workspace;
const owner='original-case';
const rules=[{flag:'safe',tag:'original-rule',query:'beacon'}];
workspace.currentProjectId.set(owner);
workspace.projectDetail.set({project:{meta:{id:owner,name:'Original case',source_file_name:'original.csv'}},columns:['c1']});
workspace.backend.set(createBackend());workspace.iocEditor.initialize(owner,rules);
const Panel=await compileHeadless('annotations/IocRulesPanel');
const Filters=await compileHeadless('filters/FilterControls');
const panel=await mountHeadless(Panel);
const controls=await mountHeadless(Filters);
controls.$inject_state({iocPanel:panel});
for(const [action,chooser,command,path] of [
 ['export','choose_save_destination','export_iocs','/approved/export.csv'],
 ['import','choose_import_files','import_iocs','/approved/import.csv'],
]){
 let resolvePicker, enterPicker, finishWork, enterWork;
 const pickerStarted=new Promise(resolve=>{enterPicker=resolve;});
 const workStarted=new Promise(resolve=>{enterWork=resolve;});
 const commands=[];
 mockIPC((name,args)=>{
  commands.push(name);
  if(name===chooser)return new Promise(resolve=>{resolvePicker=resolve;enterPicker();});
  if(name==='plugin:dialog|message'){
   assert.equal(args.title,'Replace IOC rules?');
   return 'Replace rules';
  }
  if(name==='forget_import_file') return;
  assert.equal(name,command);assert.equal(args.payload.projectId,owner);
  assert.equal(action==='export' ? args.payload.destination : args.payload.path,path);
  return new Promise(resolve=>{finishWork=()=>resolve(action==='import'?rules:undefined);enterWork();});
 });
 assert.equal(controls.blocksToolNavigation(),false);
 const button={isConnected:true,matches(){return false;},focus(){document.activeElement=this;}};
 document.activeElement=document.body;
 const {run,pick}=panel.$capture_state();
 const choosing=run({currentTarget:button},()=>pick(action));
 await pickerStarted;
 assert.equal(workspace.iocEditor.isBusy(),false,'the picker precedes the case write');
 assert.equal(controls.blocksToolNavigation(),true,'navigation ownership includes the clean picker');
 resolvePicker(path);await workStarted;
 assert.equal(controls.blocksToolNavigation(),true);
 finishWork();await choosing;
 assert.equal(document.activeElement,button);
 assert.equal(controls.blocksToolNavigation(),false);
 assert.deepEqual(commands,action==='import'?[chooser,'plugin:dialog|message',command]:[chooser,command]);
}
const editor=workspace.iocEditor;
const before=get(editor.state).entries;
const declined=[];
mockIPC((name,args)=>{
 declined.push(name);
 if(name==='choose_import_files'){assert.equal(args.kind,'iocs');return '/approved/import.csv';}
 if(name==='plugin:dialog|message')return 'Keep rules';
 if(name==='forget_import_file')return;
 throw new Error('Unexpected IPC '+name);
});
await panel.$capture_state().pick('import');
assert.deepEqual(declined,['choose_import_files','plugin:dialog|message','forget_import_file']);
assert.deepEqual(get(editor.state).entries,before);
const failedConfirm=[];
mockIPC(name=>{
 failedConfirm.push(name);
 if(name==='choose_import_files') return '/approved/import.csv';
 if(name==='plugin:dialog|message') throw new Error('Dialog closed');
 if(name==='forget_import_file') return;
 throw new Error('Unexpected IPC '+name);
});
await panel.$capture_state().pick('import');
assert.deepEqual(failedConfirm,['choose_import_files','plugin:dialog|message','forget_import_file']);
assert.deepEqual(get(editor.state).entries,before);
mockIPC(name=>{
 if(name==='choose_import_files')throw new Error('Picker failed');
 assert.equal(name,'save_iocs');
});
await panel.$capture_state().pick('import');
assert.equal(get(editor.state).error,'Picker failed');
assert.equal(get(editor.state).notice,'');
editor.update(get(editor.state).entries[0].id,'query','updated');
assert.equal(await editor.save(),true);
assert.equal(get(editor.state).error,'');
assert.equal(get(editor.state).notice,'Rules saved.');
panel.$destroy();controls.$destroy();workspace.dispose();clearMocks();
`));

test('an IOC apply failure after saving reports once even when its panel closes', () => runSvelteTest(String.raw`
import {get} from 'svelte/store';
import {createWorkspaceController} from './src/lib/workspace/controller.ts';
import {persistAndApplyIocRule} from './src/lib/annotations/iocRules.ts';
import {toast,clearToasts} from './src/lib/utils/toast.ts';
const workspace=globalThis.__workspace=createWorkspaceController();
const editor=workspace.iocEditor;
workspace.projectDetail.set({project:{meta:{id:'case',source_file_name:'source.csv'}},columns:['c1']});
let rejectApply;
const api={saveIocs:async()=>{},bulkApply:()=>new Promise((_,reject)=>{rejectApply=reject;}),
 applyIocRule:(args,progress)=>persistAndApplyIocRule(api,args,progress)};
workspace.backend.set(api);
const Panel=await compileHeadless('annotations/IocRulesPanel');
for(const hidden of [false,true]){
 editor.initialize('case',[]);
 const panel=await mountHeadless(Panel);
 editor.update(editor.add(),'query','Alice');
 const saving=editor.save();
 await tick();
 if(hidden)panel.$destroy();
 rejectApply(new Error('Target changed; preview again.'));
 assert.equal(await saving,false);
 assert.equal(editor.hasUnsavedChanges(),false);
 const {error,entries}=get(editor.state);
 assert.match(error,/Rules saved\. Apply failed/);
 assert.equal(entries[0].pendingApply,true);
 assert.deepEqual(get(toast),hidden?{message:'IOC rules for source.csv. '+error,tone:'error'}:null);
 if(!hidden)panel.$destroy();
}
clearToasts();
workspace.dispose();
`));

test('deleting IOC rules moves focus to a neighbor row or Add rule', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const {createIocEditor}=await import('./src/lib/annotations/iocEditor.ts');
const detail=writable({project:{meta:{id:'case'}},columns:['c1'],iocs:[]});
const editor=createIocEditor({backend:()=>null,project:()=>get(detail),saved(){}});
editor.initialize('case',[{flag:'safe',tag:'a',query:'alpha'},{flag:'safe',tag:'b',query:'beta'}]);
globalThis.__workspace={iocEditor:editor,projectDetail:detail,currentProjectId:writable('case'),columnLabels:writable(new Map([['c1','Host']]))};
const Panel=await compileHeadless('annotations/IocRulesPanel');
const panel=await mountHeadless(Panel);
const flush=async()=>{for(let i=0;i<4;i++){await Promise.resolve();await tick();}};
const entries=()=>get(editor.state).entries;
const [a,b]=entries();
const focused=[];
panel.$inject_state({
 focusedId:b.id,
 panel:{querySelector(selector){
  assert.equal(selector,'[data-rule-id="'+a.id+'"]');
  return {querySelector:()=>({focus(){focused.push('row');}})};
 }},
 addButton:{focus(){focused.push('add');}},
});
const state=()=>panel.$capture_state();
state().remove(b.id);
await flush();
assert.deepEqual(entries().map(entry=>entry.tag),['a']);
assert.equal(focused.at(-1),'row','deleting a focused non-active row focuses its neighbor');
state().remove(a.id);
await flush();
assert.equal(entries().length,0);
assert.equal(focused.at(-1),'add','deleting the last rule focuses Add rule');
panel.$destroy();editor.dispose();
`));

test('the compact IOC panel selects among many rules without losing drafts or changing accepted operations', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const {createIocEditor}=await import('./src/lib/annotations/iocEditor.ts');
const {persistAndApplyIocRule}=await import('./src/lib/annotations/iocRules.ts');
const raw='  "quoted" | -value:\\path\n'+'z'.repeat(400);
const entries=Array.from({length:120},(_,index)=>({flag:index%2?'suspicious':'critical',tag:'tag-'+index,query:'host:ws'+index}));
entries[58]={flag:'critical',tag:'literal',query:'',cell:{column:'c2',value:raw},pendingApply:true};
const detail=writable({project:{meta:{id:'case-a'}},columns:['c1','c2'],iocs:entries});
const calls=[];let release,hold=true;
const api={saveIocs:async args=>calls.push(['save',structuredClone(args)]),
 importIocs:async()=>[{flag:'safe',tag:'imported',query:'host:imported',pendingApply:true}],
 bulkApply:async args=>{calls.push(['apply',structuredClone(args)]);return hold ? new Promise(resolve=>{release=()=>resolve({updated:2});}) : {updated:2};},
 applyIocRule:(args,progress)=>persistAndApplyIocRule(api,args,progress),
 bulkUndo:async args=>{calls.push(['undo',args]);return {updated:2};}};
const editor=createIocEditor({backend:()=>api,project:()=>get(detail),saved(){}});
editor.initialize('case-a',entries);
globalThis.__workspace={iocEditor:editor,projectDetail:detail,currentProjectId:writable('case-a'),columnLabels:writable(new Map([['c1','Host'],['c2','Message']]))};
const Panel=await compileHeadless('annotations/IocRulesPanel');
let panel=await mountHeadless(Panel);const state=()=>panel.$capture_state();
const flush=async()=>{for(let i=0;i<5;i++){await Promise.resolve();await tick();}};
try{
 const list={scrollTop:0,clientHeight:4*state().rowHeight};
 panel.$inject_state({list,listHeight:list.clientHeight});
 await flush();assert.equal(state().activeIndex,0);assert.equal(state().activeEntry.query,'host:ws0');
 assert.ok(!state().rendered.includes(58),'distant rules stay outside the initial window');
 await panel.focusRule(get(editor.state).entries[45].id);
 assert.equal(state().activeIndex,45);
 editor.update(state().activeEntry.id,'query','host:edited');editor.update(state().activeEntry.id,'tag','unsaved');await flush();
 await panel.focusRule(get(editor.state).entries[5].id);
 assert.equal(get(editor.state).entries[45].query,'host:edited');assert.equal(calls.length,0,'selection never saves or applies');
 await panel.focusRule(get(editor.state).entries[58].id);
 assert.equal(state().activeEntry.cell.value,raw);
 assert.ok(state().rendered.includes(58) && list.scrollTop>0);
 const {ruleText,summary}=state();
 assert.equal(summary('a  b\r\nc\nd'), 'a  b c d');
 assert.deepEqual(['','Empty string','a ','a  b','null','—'].map(value=>ruleText({cell:{value}})),
  ['Empty string','"Empty string"','"a "','"a  b"','"null"','"—"']);
 assert.equal(ruleText({cell:{kind:'string',value:''}}),'""');
 const value='["a\u200bb"]';
 assert.equal(ruleText({cell:{kind:'array',value}}),'["a\\u200bb"]');
 assert.equal(ruleText({cell:{kind:'string',value}}),'"[\\"a\\u200bb\\"]"');
 assert.ok(summary(ruleText(state().activeEntry)).length<190,'the list preview stays bounded while the editor retains full text');
 editor.selectForApply(state().activeEntry.id,true);await flush();
 assert.equal(state().applying,state().activeEntry.id);
 const applying=editor.save();await flush();assert.equal(state().busy,true);
 await panel.focusRule(get(editor.state).entries[45].id);
 editor.update(state().activeEntry.id,'tag','blocked');assert.equal(get(editor.state).entries[45].tag,'unsaved');
 hold=false;release();await applying;await flush();
 assert.deepEqual(calls.find(([name])=>name==='apply')[1].condition,{column:'c2',op:'eq',values:[raw],negated:false});
 state().add();await flush();assert.equal(state().activeIndex,120);
 assert.equal(state().rendered.at(-1),120);
 assert.ok(!state().rendered.includes(0),'the draft scrolls into view');
 panel.$inject_state({focusedId:get(editor.state).entries[119].id,scrollTop:0});
 await flush();
 assert.equal(state().tabStop,119);
 assert.equal(state().rendered.at(-1),119,'only the focused rule needs to stay mounted beyond the render window');
 assert.equal(state().rendered.filter(index=>index>=state().end).length,1);
 panel.$inject_state({focusedId:undefined});await flush();
 assert.equal(state().tabStop,0,'return to a visible rule when the editor points outside the window');
 assert.ok(!state().rendered.includes(120) && state().pendingProblem,'an offscreen empty draft still blocks save');
 editor.selectForApply(get(editor.state).entries[45].id,true);
 panel.$destroy();panel=await mountHeadless(Panel);
 assert.equal(state().activeIndex,120,'reopening reveals the incomplete draft');
 assert.equal(state().applyIndex,45,'editing the draft does not change the rule to apply');
 assert.ok(state().activeProblem);
 editor.update(state().activeEntry.id,'query','host:new');await flush();
 assert.equal(await editor.save(),true);await flush();
 assert.equal(state().activeIndex,120,'saving regenerates IDs without jumping to the first rule');assert.equal(state().activeEntry.query,'host:new');
 editor.update(state().activeEntry.id,'query','discarded');editor.discard();await flush();
 assert.equal(state().activeIndex,120);assert.equal(state().activeEntry.query,'host:new');
 state().remove(state().activeEntry.id);await flush();assert.equal(state().activeIndex,119);
 state().remove(get(editor.state).entries[0].id);await flush();assert.equal(state().activeIndex,118);assert.equal(state().activeEntry.query,'host:ws119');
 assert.equal(await editor.save(),true);await flush();assert.equal(state().activeEntry.query,'host:ws119');
 assert.equal(await editor.undo(),true);
 assert.equal(await editor.importFile('/rules.csv'),true);await flush();
 assert.equal(state().activeIndex,0);assert.equal(state().activeEntry.query,'host:imported');
 await panel.focusRule('no-longer-present');assert.equal(state().activeEntry.query,'host:imported');
 editor.selectForApply(state().activeEntry.id,true);
 editor.update(state().activeEntry.id,'query','|');await flush();assert.ok(state().activeProblem);
 assert.equal(state().pendingProblem,state().activeProblem);
 assert.equal(await editor.save(),false,'invalid selected rules cannot apply');
}finally{panel.$destroy();editor.dispose();}
`));
