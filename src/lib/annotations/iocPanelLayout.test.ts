import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('clean IOC import and export pickers hold navigation until their case-owned work finishes', () => runSvelteTest(String.raw`
import { mockIPC, clearMocks } from '@tauri-apps/api/mocks';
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
 ['import','plugin:dialog|open','import_iocs','/approved/import.csv'],
]){
 let resolvePicker, enterPicker, finishWork, enterWork;
 const pickerStarted=new Promise(resolve=>{enterPicker=resolve;});
 const workStarted=new Promise(resolve=>{enterWork=resolve;});
 const commands=[];
 mockIPC((name,args)=>{
  commands.push(name);
  if(name===chooser)return new Promise(resolve=>{resolvePicker=resolve;enterPicker();});
  assert.equal(name,command);assert.equal(args.payload.projectId,owner);
  assert.equal(action==='export' ? args.payload.destination : args.payload.path,path);
  return new Promise(resolve=>{finishWork=()=>resolve(action==='import'?rules:undefined);enterWork();});
 });
 assert.equal(controls.blocksToolNavigation(),false);
 const choosing=panel.$capture_state().pick(action);
 await pickerStarted;
 assert.equal(workspace.iocEditor.isBusy(),false,'the picker precedes the case write');
 assert.equal(controls.blocksToolNavigation(),true,'navigation ownership includes the clean picker');
 resolvePicker(path);await workStarted;
 assert.equal(controls.blocksToolNavigation(),true);
 finishWork();await choosing;
 assert.equal(controls.blocksToolNavigation(),false);
 assert.deepEqual(commands,[chooser,command]);
}
panel.$destroy();controls.$destroy();workspace.dispose();clearMocks();
`));

test('the compact IOC panel selects among many rules without losing drafts or changing accepted operations', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const {createIocEditor}=await import('./src/lib/annotations/iocEditor.ts');
const {persistAndApplyIocRule}=await import('./src/lib/annotations/iocRules.ts');
const raw='  "quoted" | -value:\\path\n'+'z'.repeat(400);
const entries=Array.from({length:60},(_,index)=>({flag:index%2?'suspicious':'critical',tag:'tag-'+index,query:'host:ws'+index}));
entries[58]={flag:'critical',tag:'literal',query:'',cell:{column:'c2',value:raw},pendingApply:true};
const detail=writable({project:{meta:{id:'case-a'}},columns:['c1','c2'],iocs:entries});
const calls=[];let changed=0,release,hold=true;
const api={saveIocs:async args=>calls.push(['save',structuredClone(args)]),
 importIocs:async()=>[{flag:'safe',tag:'imported',query:'host:imported',pendingApply:true}],
 bulkApply:async args=>{calls.push(['apply',structuredClone(args)]);return hold ? new Promise(resolve=>{release=()=>resolve({updated:2});}) : {updated:2};},
 applyIocRule:(args,progress)=>persistAndApplyIocRule(api,args,progress),
 bulkUndo:async args=>{calls.push(['undo',args]);return {updated:2};}};
const editor=createIocEditor({backend:()=>api,project:()=>get(detail),annotationsChanged:()=>changed++,saved(){}});
editor.initialize('case-a',entries);
globalThis.__workspace={iocEditor:editor,projectDetail:detail,currentProjectId:writable('case-a'),columnLabels:writable(new Map([['c1','Host'],['c2','Message']]))};
const Panel=await compileHeadless('annotations/IocRulesPanel');
const panel=await mountHeadless(Panel);const state=()=>panel.$capture_state();
const flush=async()=>{for(let i=0;i<5;i++){await Promise.resolve();await tick();}};
try{
 await flush();assert.equal(state().activeIndex,0);assert.equal(state().activeEntry.query,'host:ws0');
 await panel.focusRule(get(editor.state).entries[45].id);
 assert.equal(state().activeIndex,45);
 editor.update(state().activeEntry.id,'query','host:edited');editor.update(state().activeEntry.id,'tag','unsaved');await flush();
 await panel.focusRule(get(editor.state).entries[5].id);
 assert.equal(get(editor.state).entries[45].query,'host:edited');assert.equal(calls.length,0,'selection never saves or applies');
 await panel.focusRule(get(editor.state).entries[58].id);
 assert.equal(state().activeEntry.cell.value,raw);
 assert.ok(state().summary(state().activeEntry).length<190,'the list preview stays bounded while the editor retains full text');
 editor.selectForApply(state().activeEntry.id,true);await flush();
 assert.equal(state().applying,state().activeEntry.id);
 const applying=editor.save();await flush();assert.equal(state().busy,true);
 await panel.focusRule(get(editor.state).entries[45].id);
 editor.update(state().activeEntry.id,'tag','blocked');assert.equal(get(editor.state).entries[45].tag,'unsaved');
 hold=false;release();await applying;await flush();
 assert.deepEqual(calls.find(([name])=>name==='apply')[1].condition,{column:'c2',op:'eq',values:[raw],negated:false});assert.equal(changed,1);
 state().add();await flush();assert.equal(state().activeIndex,60);
 editor.update(state().activeEntry.id,'query','host:new');await flush();
 assert.equal(await editor.save(),true);await flush();
 assert.equal(state().activeIndex,60,'saving regenerates IDs without jumping to the first rule');assert.equal(state().activeEntry.query,'host:new');
 editor.update(state().activeEntry.id,'query','discarded');editor.discard();await flush();
 assert.equal(state().activeIndex,60);assert.equal(state().activeEntry.query,'host:new');
 state().remove(state().activeEntry.id);await flush();assert.equal(state().activeIndex,59);
 state().remove(get(editor.state).entries[0].id);await flush();assert.equal(state().activeIndex,58);assert.equal(state().activeEntry.query,'host:ws59');
 assert.equal(await editor.save(),true);await flush();assert.equal(state().activeEntry.query,'host:ws59');
 await editor.undo();assert.equal(changed,3);
 assert.equal(await editor.importFile('/rules.csv'),true);await flush();
 assert.equal(state().activeIndex,0);assert.equal(state().activeEntry.query,'host:imported');
 await panel.focusRule('no-longer-present');assert.equal(state().activeEntry.query,'host:imported');
 editor.selectForApply(state().activeEntry.id,true);
 editor.update(state().activeEntry.id,'query','|');await flush();assert.ok(state().activeProblem);
 assert.equal(state().pendingProblem,state().activeProblem);
 assert.equal(await editor.save(),false,'invalid selected rules cannot apply');
}finally{panel.$destroy();editor.dispose();}
`));

test('editing an exact IOC value preserves untouched and explicitly pasted line endings', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const {createIocEditor}=await import('./src/lib/annotations/iocEditor.ts');
const {persistAndApplyIocRule}=await import('./src/lib/annotations/iocRules.ts');
const original='first\r\nsecond';
const rules=[{flag:'critical',tag:'review',query:'',cell:{column:'message',value:original},pendingApply:true}];
const detail={project:{meta:{id:'case-a'}},columns:['message'],iocs:rules};
const calls=[];
const api={saveIocs:async args=>calls.push(['save',structuredClone(args)]),
 bulkApply:async args=>{calls.push(['apply',structuredClone(args)]);return {updated:1};},
 applyIocRule:(args,progress)=>persistAndApplyIocRule(api,args,progress)};
const editor=createIocEditor({backend:()=>api,project:()=>detail,annotationsChanged(){},saved(){}});
editor.initialize('case-a',rules);
globalThis.__workspace={iocEditor:editor,projectDetail:writable(detail),currentProjectId:writable('case-a'),columnLabels:writable(new Map())};
const Panel=await compileHeadless('annotations/IocRulesPanel');
const panel=await mountHeadless(Panel);
try{
 const id=get(editor.state).entries[0].id;
 const {editText,pasteText}=panel.$capture_state();
 editText(id,'value',get(editor.state).entries[0].cell.value,{value:'first\nsecondx',selectionStart:13});
 assert.equal(get(editor.state).entries[0].cell.value,'first\r\nsecondx');
 let prevented=false;
 const ranges=[];
 pasteText(id,'value',get(editor.state).entries[0].cell.value,{
  clipboardData:{getData:()=> '\rthird'},preventDefault:()=>{prevented=true;},
  currentTarget:{selectionStart:13,selectionEnd:13,setRangeText:(...range)=>ranges.push(range)},
 });
 assert.equal(prevented,true);
 assert.deepEqual(ranges,[['\nthird',13,13,'end']]);
 editor.selectForApply(id,true);
 assert.equal(await editor.save(),true);
 const expected='first\r\nsecondx\rthird';
 assert.equal(calls[0][1].entries[0].cell.value,expected);
 assert.deepEqual(calls[1][1].condition,{column:'message',op:'eq',values:[expected],negated:false});
}finally{panel.$destroy();editor.dispose();}
`));

test('editing imported IOC tags and queries preserves their line endings and phrase boundaries', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const {createIocEditor}=await import('./src/lib/annotations/iocEditor.ts');
const {persistAndApplyIocRule}=await import('./src/lib/annotations/iocRules.ts');
const raw='host:alpha\nmessage:"first\r\nsecond"';
const rules=[{flag:'critical',tag:'first\r\nsecond',query:raw,pendingApply:true}];
const detail={project:{meta:{id:'case-a'}},columns:['host','message'],iocs:rules};
const calls=[];
const api={saveIocs:async args=>calls.push(['save',structuredClone(args)]),
 bulkApply:async args=>{calls.push(['apply',structuredClone(args)]);return {updated:1};},
 applyIocRule:(args,progress)=>persistAndApplyIocRule(api,args,progress)};
const editor=createIocEditor({backend:()=>api,project:()=>detail,annotationsChanged(){},saved(){}});
editor.initialize('case-a',rules);
globalThis.__workspace={iocEditor:editor,projectDetail:writable(detail),currentProjectId:writable('case-a'),columnLabels:writable(new Map())};
const Panel=await compileHeadless('annotations/IocRulesPanel');
const panel=await mountHeadless(Panel);
try {
 const id=get(editor.state).entries[0].id;
 const {ruleText,editText,pasteText}=panel.$capture_state();
 editText(id,'tag',rules[0].tag,{value:'first\nsecondx',selectionStart:13});
 const displayed='host:alpha\nmessage:"first\nsecond"';
 const at=displayed.lastIndexOf('\n');
 const input={value:displayed,selectionStart:at,selectionEnd:at};
 ruleText.beforeInput({inputType:'insertLineBreak',currentTarget:input});
 const edited=displayed.slice(0,at)+'\n'+displayed.slice(at);
 input.value=edited;
 input.selectionStart=input.selectionEnd=at+1;
 editText(id,'query',raw,input);
 const current=get(editor.state).entries[0].query;
 assert.equal(current,'host:alpha\nmessage:"first\n\r\nsecond"');
 const ranges=[];
 pasteText(id,'query',current,{
  clipboardData:{getData:()=> '\r\nrefinement'},preventDefault(){},
  currentTarget:{selectionStart:edited.length,selectionEnd:edited.length,setRangeText:(...range)=>ranges.push(range)},
 });
 assert.deepEqual(ranges,[['\nrefinement',edited.length,edited.length,'end']]);
 editor.selectForApply(id,true);
 assert.equal(await editor.save(),true);
 const expected=current+'\r\nrefinement';
 assert.equal(calls[0][1].entries[0].query,expected);
 assert.equal(calls[1][1].search,expected);
 assert.equal(calls[0][1].entries[0].tag,'first\r\nsecondx');
 assert.deepEqual(calls[1][1].add_tags,['first\r\nsecondx']);
}finally{panel.$destroy();editor.dispose();}
`));
