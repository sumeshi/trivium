import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('GUI preset save captures filters and explicit default layout before the file picker resolves', () => runSvelteTest(String.raw`
globalThis.window={};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {get}=await import('svelte/store');
const {createBackend}=await import('./src/lib/backend.ts');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
let finishPicker, saved, finishSave, startSave;
const saveStarted=new Promise(resolve=>{startSave=resolve;});
const {toast}=await import('./src/lib/utils/toast.ts');
mockIPC((command,args)=>{
 if(command==='choose_save_destination') return new Promise(resolve=>{finishPicker=resolve;});
 if(command==='forget_save_destination') return;
 assert.equal(command,'save_preset'); saved=args.payload;
 return new Promise(resolve=>{finishSave=resolve;startSave();});
});
const workspace=createWorkspaceController();
workspace.backend.set(createBackend());
workspace.currentProjectId.set('case');
workspace.projectDetail.set({project:{meta:{id:'case',name:'case',source_file_name:'case.csv'}},columns:['a','b']});
const login={id:'login',name:'Login',pattern:'login'};
workspace.addPatternSnippet(login);
workspace.filterByFormat(['a'],login,'alice');
workspace.search.set('\uFEFFb:" beacon "\u0085'); workspace.searchColumns.set(['b']);
workspace.flagFilter.set('safe|critical'); workspace.bookmarkedOnly.set(true);
globalThis.__workspace=workspace;
const Presets=await compileHeadless('filters/PresetControls');
workspace.columnWidths.initialize(get(workspace.projectDetail));
const panel=await mountHeadless(Presets);
const pending=panel.$capture_state().savePreset();
assert.equal(typeof finishPicker,'function');
assert.equal(panel.blocksDrawerNavigation(),true);
workspace.conditionTree.update(root=>({...root,snippets:[]}));
workspace.search.set('later edit'); workspace.searchColumns.set(['a']);
workspace.flagFilter.set('none'); workspace.bookmarkedOnly.set(false);
workspace.columnOrder.set(['b','a']); workspace.columnWidths.apply({a:400});
finishPicker('/chosen/preset.json'); await saveStarted;
assert.equal(panel.blocksDrawerNavigation(),false,'the origin only owns navigation during the picker');
assert.deepEqual(saved.filters,{search:'b:" beacon "',searchColumns:['b'],flagFilter:'safe|critical',bookmarkedOnly:true});
assert.equal(Object.hasOwn(saved,'columnOrder'),false,'an omitted layout order is not sent as an empty reset');
assert.equal(Object.hasOwn(saved,'columnWidths'),false,'omitted layout widths are not sent as an empty reset');
assert.ok(!JSON.stringify(saved).includes('columnOrder'),'saved JSON omits unchanged column order');
assert.ok(!JSON.stringify(saved).includes('columnWidths'),'saved JSON omits unchanged column widths');
assert.deepEqual(saved.patterns,[login]);
assert.deepEqual(saved.condition,{kind:'and',children:[{columns:['a'],format:login,negated:false,equals:'alice'}]});
assert.equal(saved.destination,'/chosen/preset.json');
assert.equal(saved.allowOverwrite,true);
assert.equal(get(workspace.search),'later edit','saving never reapplies the captured state');
panel.$destroy(); finishSave(); await pending;
assert.equal(get(toast)?.message,'Preset saved for case.csv [case].');
workspace.dispose(); clearMocks();
`));

test('applying a preset without layout fields leaves destination order and widths unchanged', () => runSvelteTest(String.raw`
import { version } from './tests/ui/projectFixture.ts';
globalThis.window={};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {get}=await import('svelte/store');
const {createBackend}=await import('./src/lib/backend.ts');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();
workspace.backend.set(createBackend());
workspace.currentProjectId.set('case');
workspace.projectDetail.set({project:{meta:{id:'case',name:'case'}},columns:['a','b']});
workspace.columnOrder.set(['b','a']);
workspace.search.set('original');
globalThis.__workspace=workspace;
const login={id:'login',name:'Login',pattern:'login'};
const fixed={columns:['a'],format:login,negated:false,equals:'alice'};
const preset={version,condition:fixed,patterns:[login],hiddenColumns:[],sortKey:null,sortDirection:'asc',unknown_columns:[],
 filters:{search:'loaded',searchColumns:[],flagFilter:'all',bookmarkedOnly:false}};
mockIPC((command,args)=>{
 if(command==='choose_import_files') return ['/chosen/preset.json'];
 if(command==='load_preset') return preset;
 throw new Error('Unexpected IPC '+command);
});
const Presets=await compileHeadless('filters/PresetControls');
const panel=await mountHeadless(Presets);
workspace.columnWidths.initialize(get(workspace.projectDetail));
workspace.columnWidths.apply({a:400});
await panel.$capture_state().loadPreset();
assert.equal(panel.$capture_state().preview?.data.columnOrder,undefined);
assert.equal(panel.$capture_state().preview?.data.columnWidths,undefined);
panel.$capture_state().applyPreset();
assert.equal(get(workspace.columnWidths).get('a'),400,'omitting widths preserves the destination layout');
assert.deepEqual(get(workspace.columnOrder),['b','a'],'an omitted column order leaves the destination order');
assert.equal(get(workspace.search),'loaded');
assert.deepEqual(get(workspace.conditionPayload).children.map(c=>c.columns),[['a'],['a','b']]);
workspace.searchColumns.set(['b']);
assert.deepEqual(get(workspace.conditionPayload).children,[fixed,{columns:['b'],format:login,negated:false}]);
workspace.removePatternSnippet(get(workspace.patternSnippets)[0].id);
assert.deepEqual(get(workspace.conditionPayload),fixed);
assert.equal(panel.$capture_state().error,'');
panel.$destroy();workspace.dispose();clearMocks();
`));

test('close waits for a preset save picker and reports failures only after a write starts', () => runSvelteTest(String.raw`
globalThis.window={};
console.error=()=>{};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {get}=await import('svelte/store');
const {createBackend}=await import('./src/lib/backend.ts');
const {createAppClose}=await import('./src/lib/workspace/appClose.ts');
const {flushAllSaves,reopenSaveAdmission,sealSaveAdmission}=await import('./src/lib/workspace/saveDrain.ts');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();
workspace.backend.set(createBackend());
workspace.currentProjectId.set('case');
workspace.projectDetail.set({project:{meta:{id:'case',name:'case'}},columns:['a']});
globalThis.__workspace=workspace;
const Presets=await compileHeadless('filters/PresetControls');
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
  if(command==='forget_save_destination') return;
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
  assert.deepEqual(commands,['choose_save_destination','save_preset','forget_save_destination']);
  assert.match(panel.$capture_state().error,/Disk failure/);
  assert.equal(finished,false);
  assert.equal(get(close.state).phase,'failed');
  assert.match(get(close.state).message,/A save or export failed/);
 }
 reopenSaveAdmission();
}
panel.$destroy();workspace.dispose();clearMocks();
`));

test('closing awaits a pending preset read without reporting invalid input as a failed save', () => runSvelteTest(String.raw`
globalThis.window={};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {get}=await import('svelte/store');
const {createBackend}=await import('./src/lib/backend.ts');
const {flushAllSaves}=await import('./src/lib/workspace/saveDrain.ts');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();
workspace.backend.set(createBackend());
workspace.currentProjectId.set('case');
workspace.projectDetail.set({project:{meta:{id:'case',name:'case'}},columns:['a']});
workspace.search.set('original search');
globalThis.__workspace=workspace;
let rejectRead,started;
const entered=new Promise(resolve=>{started=resolve;});
const commands=[];
mockIPC((command,args)=>{
 commands.push(command);
 if(command==='choose_import_files'){
  assert.equal(args.kind,'preset');
  return ['/chosen/preset.json'];
 }
 if(command==='forget_import_file'){
  assert.equal(args.kind,'preset');
  assert.equal(args.path,'/chosen/preset.json');
  return;
 }
 assert.equal(command,'load_preset');
 return new Promise((_,reject)=>{rejectRead=reject;started();});
});
const panel=await mountHeadless(await compileHeadless('filters/PresetControls'));
const applying=panel.$capture_state().loadPreset();
await entered;
let drained=false;
const closing=flushAllSaves().then(()=>{drained=true;});
await tick();
assert.equal(drained,false);
rejectRead(Error('Invalid preset JSON'));
await applying;
await closing;
assert.deepEqual(commands,['choose_import_files','load_preset','forget_import_file']);
assert.equal(panel.$capture_state().error,'Invalid preset JSON');
assert.equal(get(workspace.search),'original search');
panel.$destroy();workspace.dispose();clearMocks();
`));

test('preset pickers and previews restore focus unless the user moved elsewhere', () => runSvelteTest(String.raw`
import { version } from './tests/ui/projectFixture.ts';
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();globalThis.__workspace=workspace;
workspace.currentProjectId.set('case');
workspace.projectDetail.set({project:{meta:{id:'case',name:'case'}},columns:['a']});
const Presets=await compileHeadless('filters/PresetControls');
const panel=await mountHeadless(Presets);
const focused=[];
const loadButton={isConnected:true,matches:()=>false,focus(){focused.push('load');}};
const saveButton={isConnected:true,matches:()=>false,focus(){focused.push('save');}};
const preview={projectId:'case',name:'P',data:{version,condition:null,hiddenColumns:[],
 columnWidths:{},sortKey:null,sortDirection:'asc'}};
workspace.backend.set({});
panel.$inject_state({loadButton,saveButton});
mockIPC(command=>{
 assert.ok(['choose_import_files','choose_save_destination'].includes(command));
 return null;
});
await panel.$capture_state().loadPreset();
await panel.$capture_state().savePreset();
assert.deepEqual(focused,['load','save']);
focused.length=0;
const pending=panel.$capture_state().loadPreset();
document.activeElement={isConnected:true,matches:()=>false};
await pending;
assert.deepEqual(focused,[]);
document.activeElement=document.body;
clearMocks();
panel.$inject_state({preview:structuredClone(preview)});
const settle=async()=>{for(let i=0;i<3;i++){await tick();await Promise.resolve();}};
panel.$capture_state().applyPreset();await settle();
assert.equal(panel.$capture_state().preview,null);
assert.deepEqual(focused,['save']);
panel.$inject_state({preview:structuredClone(preview)});
panel.$capture_state().cancelPreview();await settle();
assert.equal(panel.$capture_state().preview,null);
assert.deepEqual(focused,['save','load']);
panel.$destroy();workspace.dispose();
`));

test('presets wait for saved-view restoration and retain the source through Load', () => runSvelteTest(String.raw`
import { version, workspaceDetail } from './tests/ui/projectFixture.ts';
globalThis.window={dispatchEvent(){},getSelection(){return null;}};
globalThis.document={dispatchEvent(){},removeEventListener(){},activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.Element=class {};globalThis.HTMLElement=class {};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {get}=await import('svelte/store');
let release,pickers=0,loads=0;
const exported=[],viewWrites=[];
const restoring=new Promise(resolve=>{release=resolve;});
let choosePreset, startPicker, readPreset, startRead;
const pickerStarted=new Promise(resolve=>{startPicker=resolve;});
const reading=new Promise(resolve=>{readPreset=resolve;});
const readStarted=new Promise(resolve=>{startRead=resolve;});
const api={loadViewState:()=>restoring,saveViewState:async args=>{viewWrites.push(args.state);},cancelRequest:async()=>0,
 savePreset:async payload=>{exported.push(payload);},
 loadPreset:async()=>{loads++;startRead();await reading;
  return {version,condition:null,hiddenColumns:['c1'],columnWidths:{c1:347},sortKey:null,sortDirection:'asc',unknown_columns:[],
    filters:{search:'loaded-preset',searchColumns:['c1'],flagFilter:'critical',bookmarkedOnly:true}};},
 queryProjectRows:async()=>({offset:0,rows:[],total_rows:1,total_filtered_rows:0,annotated_total:0,annotated_filtered:0,annotation_revision:0})};
const detail={...workspaceDetail('case',1,'case.csv'),columns:['c1','c2'],
 column_kinds:{c1:'string',c2:'string'},column_max_chars:{c1:20}};
detail.project.meta.columns=[{id:'c1',label:'Message',source:'Message',order:0},{id:'c2',label:'Other',source:'Other',order:1}];
const Project=await compileHeadless('ProjectView');
const project=await mountHeadless(Project,{projectDetail:detail,backend:api});
const settle=async()=>{for(let i=0;i<20;i++){await Promise.resolve();await tick();}};
await settle();
const state=project.$capture_state(),workspace=state.workspace;
assert.equal(project.$capture_state().initialized,false);
const original={...state.view.buildViewState(),search:'saved-original'};
globalThis.__workspace=workspace;
mockIPC(command=>{
 assert.ok(['choose_save_destination','choose_import_files'].includes(command));pickers++;
 if(command==='choose_import_files') return new Promise(resolve=>{choosePreset=resolve;startPicker();});
 return '/chosen/preset.json';
});
const Presets=await compileHeadless('filters/PresetControls');
const panel=await mountHeadless(Presets,{ready:project.$capture_state().initialized});
const Filters=await compileHeadless('filters/FilterControls');
const controls=await mountHeadless(Filters);
controls.$inject_state({presetControls:panel,activeTool:'presets'});project.$inject_state({filterControls:controls});
await panel.$capture_state().savePreset();
await panel.$capture_state().loadPreset();
assert.equal(pickers,0,'an uninitialized view cannot open a preset picker');
assert.equal(loads,0);assert.deepEqual(exported,[],'temporary defaults cannot escape into a saved file');
assert.equal(get(workspace.search),'');
release({status:'ok',state:original});await settle();
assert.equal(project.$capture_state().initialized,true);
assert.equal(get(workspace.search),'saved-original');
workspace.columnWidths.apply({c2:420});
panel.$set({ready:project.$capture_state().initialized});await tick();
const loadingPreset=panel.$capture_state().loadPreset();
await pickerStarted;
assert.equal(project.canAutoNavigate(),false,'an automatic result must not displace the pending Open dialog');
assert.equal(controls.$capture_state().closeTool(false),false,'the owning tool stays mounted while its picker is active');
const request=new Event('open',{cancelable:true});
controls.$capture_state().requestPopover(request);
assert.equal(request.defaultPrevented,true);
choosePreset(['/chosen/preset.json']);await readStarted;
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
readPreset();await loadingPreset;await settle();
assert.equal(get(workspace.search),'saved-original');
assert.equal(panel.$capture_state().preview.data.version,version);
panel.$capture_state().applyPreset();await settle();
assert.equal(panel.$capture_state().preview,null);
assert.equal(project.canAutoNavigate(),true);
assert.equal(controls.$capture_state().closeTool(false),true);
assert.equal(pickers,1);assert.equal(loads,1);
assert.equal(get(workspace.search),'loaded-preset');
assert.deepEqual(get(workspace.searchColumns),['c1']);
assert.equal(get(workspace.flagFilter),'critical');assert.equal(get(workspace.bookmarkedOnly),true);
await project.saveBeforeTabClose();
assert.deepEqual(viewWrites.at(-1).hiddenColumns,['c1']);
assert.deepEqual(viewWrites.at(-1).columnWidths,{c1:347,c2:420});
assert.equal(viewWrites.at(-1).search,'loaded-preset');
await panel.$capture_state().savePreset();
assert.equal(pickers,2);assert.equal(exported.length,1);
assert.deepEqual(exported[0].filters,{search:'loaded-preset',searchColumns:['c1'],flagFilter:'critical',bookmarkedOnly:true});
panel.$destroy();project.$destroy();controls.$destroy();clearMocks();
`));
