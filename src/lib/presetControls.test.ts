import { test } from 'node:test';
import { runSvelteTest } from '../../tests/ui/headlessSvelte.ts';

test('GUI preset save captures filters and explicit default layout before the file picker resolves', () => runSvelteTest(String.raw`
globalThis.window={};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {get}=await import('svelte/store');
const {createBackend}=await import('./src/lib/backend.ts');
const {createWorkspaceController}=await import('./src/lib/workspaceController.ts');
let finishPicker, saved, finishSave, startSave;
const saveStarted=new Promise(resolve=>{startSave=resolve;});
const {toast}=await import('./src/lib/utils/toast.ts');
mockIPC((command,args)=>{
 if(command==='choose_save_destination') return new Promise(resolve=>{finishPicker=resolve;});
 assert.equal(command,'save_preset'); saved=args.payload;
 return new Promise(resolve=>{finishSave=resolve;startSave();});
});
const workspace=createWorkspaceController();
workspace.backend.set(createBackend());
workspace.currentProjectId.set('case');
workspace.projectDetail.set({project:{meta:{id:'case',name:'case',source_file_name:'case.csv'}},columns:['a','b']});
workspace.search.set('beacon'); workspace.searchColumns.set(['b']);
workspace.flagFilter.set('safe|critical'); workspace.bookmarkedOnly.set(true);
globalThis.__workspace=workspace;
const Presets=await compileHeadless('PresetControls');
const widths=new Map([['a',100],['b',200]]);
const panel=await mountHeadless(Presets,{columnWidths:widths,defaultColumnWidths:new Map(widths)});
const pending=panel.$capture_state().savePreset();
assert.equal(typeof finishPicker,'function');
assert.equal(panel.blocksProjectNavigation(),true);
assert.equal(panel.blocksDrawerNavigation(),true);
workspace.search.set('later edit'); workspace.searchColumns.set(['a']);
workspace.flagFilter.set('none'); workspace.bookmarkedOnly.set(false);
workspace.columnOrder.set(['b','a']); widths.set('a',400);
finishPicker('/chosen/preset.json'); await saveStarted;
assert.equal(panel.blocksProjectNavigation(),false,'the origin only owns navigation during the picker');
assert.equal(panel.blocksDrawerNavigation(),false);
assert.deepEqual(saved.filters,{search:'beacon',searchColumns:['b'],flagFilter:'safe|critical',bookmarkedOnly:true});
assert.deepEqual(saved.columnOrder,[],'a newly saved default order explicitly restores source order');
assert.deepEqual(saved.columnWidths,{},'default widths explicitly reset a destination with custom widths');
assert.equal(saved.destination,'/chosen/preset.json');
assert.equal(saved.allowOverwrite,true);
assert.equal(get(workspace.search),'later edit','saving never reapplies the captured state');
panel.$destroy(); finishSave(); await pending;
assert.equal(get(toast)?.message,'Preset saved for case.csv.');
workspace.dispose(); clearMocks();
`,20_000));

test('close waits for a preset save picker and reports failures only after a write starts', () => runSvelteTest(String.raw`
globalThis.window={};
console.error=()=>{};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {get}=await import('svelte/store');
const {createBackend}=await import('./src/lib/backend.ts');
const {createAppClose}=await import('./src/lib/appClose.ts');
const {flushAllSaves,reopenSaveAdmission,sealSaveAdmission}=await import('./src/lib/saveDrain.ts');
const {createWorkspaceController}=await import('./src/lib/workspaceController.ts');
const workspace=createWorkspaceController();
workspace.backend.set(createBackend());
workspace.currentProjectId.set('case');
workspace.projectDetail.set({project:{meta:{id:'case',name:'case'}},columns:['a']});
globalThis.__workspace=workspace;
const Presets=await compileHeadless('PresetControls');
const panel=await mountHeadless(Presets);
for (const stage of ['picker','write']) {
 const commands=[];
 let finished=false;
 const close=createAppClose({
  unsavedDraft:()=>null,notifyDraft:()=>{},freeze:()=>{},drain:flushAllSaves,
  flushActive:async()=>{},seal:sealSaveAdmission,finish:async()=>{finished=true;},
  cancelNative:async()=>{},resume:reopenSaveAdmission,
 });
 let completePicker, rejectWrite, startWrite;
 const writeStarted=new Promise(resolve=>{startWrite=resolve;});
 mockIPC(command=>{
  commands.push(command);
  if(command==='choose_save_destination') return new Promise((resolve,reject)=>{
   completePicker=()=>stage==='picker'
    ? reject(new Error('Could not inspect the selected output file'))
    : resolve('/chosen/preset.json');
  });
  if(command==='save_preset') return new Promise((_resolve,reject)=>{rejectWrite=reject;startWrite();});
  throw new Error('Unexpected IPC '+command);
 });
 const saving=panel.$capture_state().savePreset();
 const closing=close.request();
 await tick();
 assert.equal(get(close.state).phase,'waiting','closing waits until the picker settles');
 completePicker();
 if(stage==='write') {
  await writeStarted;
  assert.equal(get(close.state).phase,'waiting','closing also waits for the accepted write');
  rejectWrite(new Error('Disk failure'));
 }
 await saving;
 await closing;
 if(stage==='picker') {
  assert.deepEqual(commands,['choose_save_destination']);
  assert.match(panel.$capture_state().error,/Could not inspect the selected output file/);
  assert.equal(finished,true);
 } else {
  assert.deepEqual(commands,['choose_save_destination','save_preset']);
  assert.match(panel.$capture_state().error,/Disk failure/);
  assert.equal(finished,false);
  assert.equal(get(close.state).phase,'failed');
  assert.match(get(close.state).message,/A save or export failed/);
 }
 reopenSaveAdmission();
}
panel.$destroy();workspace.dispose();clearMocks();
`));

test('closing waits for a pending preset and write failures remain visible after drawer dismissal', () => runSvelteTest(String.raw`
globalThis.window={};
console.error=()=>{};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {get}=await import('svelte/store');
const {createBackend}=await import('./src/lib/backend.ts');
const {flushAllSaves}=await import('./src/lib/saveDrain.ts');
const {createWorkspaceController}=await import('./src/lib/workspaceController.ts');
const {toast}=await import('./src/lib/utils/toast.ts');
const Presets=await compileHeadless('PresetControls');
for (const failure of ['read','write','detached-write']) {
 const workspace=createWorkspaceController();
 workspace.backend.set(createBackend());
 workspace.currentProjectId.set('case');
 workspace.projectDetail.set({project:{meta:{id:'case',name:'case',source_file_name:'case.csv'}},columns:['a']});
 workspace.search.set('original search');
 globalThis.__workspace=workspace;
 let completeLoad, rejectSave, enteredLoad, enteredSave;
 const loadStarted=new Promise(resolve=>{enteredLoad=resolve;});
 const saveStarted=new Promise(resolve=>{enteredSave=resolve;});
 const commands=[];
 mockIPC(command=>{
  commands.push(command);
  if(command==='plugin:dialog|open') return '/chosen/preset.json';
  if(command==='load_preset') return new Promise((resolve,reject)=>{
   completeLoad=()=>failure==='read'
    ? reject(new Error('Invalid preset JSON'))
    : resolve({condition:null,hiddenColumns:['a'],sortKey:null,sortDirection:'asc',unknown_columns:[],
       filters:{search:'preset search',searchColumns:[],flagFilter:'all',bookmarkedOnly:false}});
   enteredLoad();
  });
  if(command==='set_hidden_columns') return new Promise((_resolve,reject)=>{rejectSave=reject;enteredSave();});
  throw new Error('Unexpected IPC '+command);
 });
 const panel=await mountHeadless(Presets);
 const applying=panel.$capture_state().applyPreset();
 await loadStarted;
 let drained=false;
 const closing=flushAllSaves().then(()=>{drained=true;return null;},error=>{drained=true;return error;});
 await tick();
 assert.equal(drained,false,'closing must wait for the accepted preset operation');
 completeLoad();
 if(failure!=='read') {
  await saveStarted;
  assert.equal(drained,false,'closing must also wait for the follow-up write');
  if(failure==='detached-write') panel.$destroy();
  rejectSave(new Error('Could not save visible columns.'));
 }
 await applying;
 const closeError=await closing;
 if(failure==='read') {
  assert.deepEqual(commands,['plugin:dialog|open','load_preset']);
  assert.equal(panel.$capture_state().error,'Invalid preset JSON');
  assert.equal(get(workspace.search),'original search');
  assert.equal(closeError,null);
 } else {
  assert.deepEqual(commands,['plugin:dialog|open','load_preset','set_hidden_columns']);
  if(failure==='write') {
   assert.equal(panel.$capture_state().error,'Preset applied. Could not save visible columns.');
  } else {
   assert.deepEqual(get(toast),{message:'Preset applied for case.csv. Could not save visible columns.',tone:'error'});
  }
  assert.equal(get(workspace.search),'preset search');
  assert.match(closeError?.message??'',/A save or export failed/);
 }
 if(failure!=='detached-write') panel.$destroy();
 workspace.dispose();clearMocks();
}
`,20_000));

test('presets wait for saved-view restoration and retain the source through Load', () => runSvelteTest(String.raw`
globalThis.window={dispatchEvent(){},getSelection(){return null;}};
globalThis.document={dispatchEvent(){},removeEventListener(){},activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.Element=class {};globalThis.HTMLElement=class {};
const fs=(await import('node:fs/promises')).default;
const read=fs.readFile;
fs.readFile=async(...args)=>{
 let source=await read(...args);
 if(String(args[0]).replaceAll('\\','/').endsWith('/ProjectView.svelte')&&typeof source==='string') source=source.replace("import './project-view.css';",'');
 return source;
};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {get}=await import('svelte/store');
let release,pickers=0,loads=0,saved=[];
const restoring=new Promise(resolve=>{release=resolve;});
let choosePreset, startPicker, readPreset, startRead, finishApplication, startApplication;
const pickerStarted=new Promise(resolve=>{startPicker=resolve;});
const reading=new Promise(resolve=>{readPreset=resolve;});
const readStarted=new Promise(resolve=>{startRead=resolve;});
const applying=new Promise(resolve=>{finishApplication=resolve;});
const applicationStarted=new Promise(resolve=>{startApplication=resolve;});
const api={loadViewState:()=>restoring,saveViewState:async()=>{},cancelRequest:async()=>0,
 savePreset:async payload=>{saved.push(payload);},setHiddenColumns:async()=>{startApplication();await applying;},
 loadPreset:async()=>{loads++;startRead();await reading;
  return {condition:null,hiddenColumns:[],sortKey:null,sortDirection:'asc',unknown_columns:[],
    filters:{search:'loaded-preset',searchColumns:['c1'],flagFilter:'critical',bookmarkedOnly:true}};},
 queryProjectRows:async()=>({offset:0,rows:[],total_rows:1,total_filtered_rows:0,annotated_total:0,annotated_filtered:0,annotation_revision:0})};
const detail={project:{meta:{id:'case',name:'case',source_file_name:'case.csv',total_records:1,flagged_records:0}},
 columns:['c1'],columns_meta:[{id:'c1',label:'Message',source:'Message',order:0}],column_kinds:{c1:'string'},
 column_max_chars:{c1:20},hidden_columns:[],iocs:[],color_rules:[]};
const Project=await compileHeadless('../ProjectView');
const project=await mountHeadless(Project,{projectDetail:detail,backend:api});
const settle=async()=>{for(let i=0;i<20;i++){await Promise.resolve();await tick();}};
await settle();
const state=project.$capture_state(),workspace=state.workspace;
assert.equal(project.$capture_state().initialized,false);
const original={...state.view.buildViewState(),search:'saved-original'};
globalThis.__workspace=workspace;
mockIPC(command=>{
 assert.ok(['choose_save_destination','plugin:dialog|open'].includes(command));pickers++;
 if(command==='plugin:dialog|open') return new Promise(resolve=>{choosePreset=resolve;startPicker();});
 return '/chosen/preset.json';
});
const Presets=await compileHeadless('PresetControls');
const panel=await mountHeadless(Presets,{ready:project.$capture_state().initialized});
const Filters=await compileHeadless('FilterControls');
const controls=await mountHeadless(Filters);
controls.$inject_state({presetControls:panel,activeTool:'presets'});project.$inject_state({filterControls:controls});
await panel.$capture_state().savePreset();
await panel.$capture_state().applyPreset();
assert.equal(pickers,0,'an uninitialized view cannot open a preset picker');
assert.equal(loads,0);assert.deepEqual(saved,[],'temporary defaults cannot escape into a saved file');
assert.equal(get(workspace.search),'');
release({status:'ok',state:original});await settle();
assert.equal(project.$capture_state().initialized,true);
assert.equal(get(workspace.search),'saved-original');
panel.$set({ready:project.$capture_state().initialized});await tick();
const loadingPreset=panel.$capture_state().applyPreset();
await pickerStarted;
assert.equal(project.canAutoNavigate(),false,'an automatic result must not displace the pending Open dialog');
assert.equal(controls.$capture_state().closeTool(false),false,'the owning tool stays mounted while its picker is active');
choosePreset('/chosen/preset.json');await readStarted;
assert.equal(project.canAutoNavigate(),false,'the original view owns the pending preset read');
const outside=new Element();
outside.closest=()=>null;
controls.$capture_state().handleClickOutside({button:0,detail:1,target:outside,defaultPrevented:false});
assert.equal(controls.$capture_state().activeTool,'presets','outside click cannot discard the approved preset');
assert.equal(await controls.$capture_state().selectTool('conditions'),false);
let escapeConsumed=false;
controls.$capture_state().handleEscape({key:'Escape',defaultPrevented:false,
 preventDefault(){escapeConsumed=true;},stopPropagation(){}});
assert.equal(escapeConsumed,true);
assert.equal(controls.$capture_state().activeTool,'presets');
readPreset();await applicationStarted;
assert.equal(project.canAutoNavigate(),false,'the original view owns the ongoing application');
assert.equal(controls.$capture_state().closeTool(false),true,'the active write outlives its drawer');
finishApplication();await loadingPreset;await settle();
assert.equal(project.canAutoNavigate(),true);
assert.equal(pickers,1);assert.equal(loads,1);
assert.equal(get(workspace.search),'loaded-preset');
assert.deepEqual(get(workspace.searchColumns),['c1']);
assert.equal(get(workspace.flagFilter),'critical');assert.equal(get(workspace.bookmarkedOnly),true);
await panel.$capture_state().savePreset();
assert.equal(pickers,2);assert.equal(saved.length,1);
assert.deepEqual(saved[0].filters,{search:'loaded-preset',searchColumns:['c1'],flagFilter:'critical',bookmarkedOnly:true});
panel.$destroy();project.$destroy();controls.$destroy();clearMocks();
`,20_000));
