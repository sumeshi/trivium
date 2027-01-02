import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const fixture = String.raw`
const copied=[];
const textarea={style:{},select(){},remove(){}};
globalThis.document={
  dispatchEvent:()=>true,activeElement:null,createElement:()=>textarea,body:{append(){}},
  execCommand(command){
    assert.equal(command,'copy');
    textarea.oncopy({clipboardData:{setData(type,value){if(type==='text/plain')copied.push(value);}},preventDefault(){}});
    return true;
  },
};
globalThis.HTMLElement=class {};
Object.defineProperty(globalThis,'navigator',{
  configurable:true,value:{clipboard:{writeText:async text=>{copied.push(text);}}}
});
const columns=['focus','hidden','empty','nullable','absent'];
const {createWorkspaceState}=await import('./src/lib/workspace/state.ts');
const workspace=createWorkspaceState(undefined,id=>'access.csv ['+id+']');
const {projectDetail,expandedCell}=workspace;
workspace.hiddenColumns.set(new Set(['hidden']));
workspace.totalFilteredRows.set(2);
workspace.appliedResultStatus.set('ready');
const requests=[];
const pending=[];
const full=(text,kind='string')=>({text,kind,truncated:false,length:text===null?null:text.length});
const makeTarget=(rowIndex,projectId='case-a')=>({
  projectId,rowIndex,columnId:'focus',annotationSnapshot:{revision:0},
  row:{row_index:rowIndex,cells:{focus:full('complete table cell')},tags:[],flag:'',bookmarked:false},
});
const fullRow=(message,hidden='    first\r\nsecond\t日本語  '+'x'.repeat(4096))=>({
  nullable:full(null,'null'), absent:full(null,'missing'), empty:full(''), hidden:full(hidden), focus:full(message),
});
globalThis.__workspace={...workspace,backend:writable({
  getRowCells(args){
    requests.push(args);
    return new Promise((resolve,reject)=>pending.push({resolve,reject}));
  },
  locateProjectRow:async()=>({position:0,annotation_revision:0,total_filtered_rows:2,total_rows:2}),
}),
  columnLabels:writable(new Map([['focus','Message'],['hidden','Hidden'],['empty','Empty'],['nullable','Nullable'],['absent','Absent']])),
  createReadScope:()=>({run:(_key,_api,request)=>request('detail-copy-owner'),cancelAll(){},dispose(){}}),
};
const Dialog=await compileHeadless('table/ExpandedCellDialog');
async function open(rowIndex=91){
  workspace.currentProjectId.set('case-a');
  workspace.observeAnnotations({ revision: 0 });
  workspace.applyFilteredFlagCount(0);
  projectDetail.set({project:{meta:{id:'case-a'}},columns});
  expandedCell.set(makeTarget(rowIndex));
  const dialog=await mountHeadless(Dialog);
  await tick();
  return dialog;
}
`;

test('focused row details consume history shortcuts and keep ordinary keys local', () => runSvelteTest(fixture + String.raw`
const dialog=await open();
try {
 const {handleDialogKey:keyboard,blockHistoryShortcut}=dialog.$capture_state();
 const key=(key,altKey=false)=>({key,altKey,stopped:false,prevented:false,
  stopPropagation(){this.stopped=true;},preventDefault(){this.prevented=true;}});
 for(const action of ['ArrowLeft','ArrowRight']){
  const event=key(action,true);
  keyboard(event);
  assert.equal(event.stopped,true);
  assert.equal(event.prevented,true);
  assert.ok(dialog.$capture_state().$expandedCell,'a history shortcut also keeps row details open');
 }
 const outside=key('ArrowLeft',true);
 assert.equal(blockHistoryShortcut(outside),true);
 assert.ok(outside.stopped&&outside.prevented,'the modal also captures history keys sent outside the dialog');
 const enter=key('Enter');
 keyboard(enter);
 assert.equal(enter.stopped,true);
 assert.equal(enter.prevented,false,'native keyboard activation of modal controls remains available');
 const escape=key('Escape');
 keyboard(escape);await tick();
 assert.equal(escape.stopped,true);assert.equal(escape.prevented,true);
 assert.equal(dialog.$capture_state().$expandedCell,null);
 assert.equal(blockHistoryShortcut(key('ArrowLeft',true)),false);
} finally {dialog.$destroy();}
`));

test('offscreen missing, null and empty fields keep distinct text in a single definition each', () => runSvelteTest(fixture + String.raw`
const render=await renderTemplate('table/ExpandedCellDialog',source=>source
  .replace(/import \{ useWorkspace \} from [^;]+;/,'const useWorkspace=()=>globalThis.__workspace;')
  .replace(/import (Icon|PanelAction|BookmarkIcon|CellObservations) from [^;]+;/g,'const $1=()=>{};'));
projectDetail.set({project:{meta:{id:'case-a'}},columns});
const target=makeTarget(91);
target.row.cells=fullRow('null');
expandedCell.set(target);
const html=render({});
assert.ok(html.includes('access.csv [case-a]'));
const definitions=[...html.matchAll(/<dd [^>]*data-value-kind="([^"]+)"[^>]*>([^<]+)<\/dd>/g)];
assert.deepEqual(definitions.map(match=>match.slice(1)),[
  ['empty','Empty string'],['null','null'],['missing','Missing field'],
]);
assert.match(html,/<pre [^>]*>"null"<\/pre>/);
assert.doesNotMatch(html,/aria-label="Copy (Absent|Nullable|Empty)"/);
for(const [format,text,label] of [['base64','bnVsbA==','null'],['percent','%6E%75%6C%6C','null'],['base64','dHJ1ZQ==','true']]){
  workspace.columnFormatPreferences.set({focus:format});
  const cells=fullRow(text);
  cells.focus.jsonString=true;
  expandedCell.set({...target,row:{...target.row,cells}});
  const detail=render({});
  assert.ok(detail.includes('>"'+label+'"</pre>'));
  assert.ok(detail.includes(text));
}
`));

test('End follows late field values unless the user has already moved away', () => runSvelteTest(fixture + String.raw`
for(const [height,move,expected] of [[400,null,1800],[100,null,1800],[400,'Home',0],[400,'PageUp',210]]){
  const dialog=await open();
  const state=dialog.$capture_state;
  let top=height-100;
  const scrollEl={
    isConnected:true,clientHeight:100,
    get scrollHeight(){return state().fields.has('absent')?1900:height;},
    get scrollTop(){return top;},
    set scrollTop(value){top=Math.min(value,this.scrollHeight-this.clientHeight);},
    focus(){document.activeElement=this;},
  };
  dialog.$inject_state({scrollEl,dialogEl:{contains:()=>true},anchor:{field:{isConnected:true},top}});
  const press=key=>state().handleDialogKey({key,preventDefault(){},stopPropagation(){}});
  try {
    press('End');
    assert.equal(top,height-100);
    state().setVisible(new Set(['absent']));
    if(move)press(move);
    pending.at(-1).resolve({absent:full('x'.repeat(3800))});
    await new Promise(resolve=>setImmediate(resolve));
    assert.equal(top,expected);
  } finally {dialog.$destroy();}
}
`));

test('row navigation keeps focus in the dialog until its buttons are available', () => runSvelteTest(fixture + String.raw`
let release;
globalThis.__workspace.backend.update(api=>({...api,queryProjectRows:({pageColumns})=>{
  assert.deepEqual(pageColumns,columns.filter(id=>id!=='hidden'));
  return new Promise(resolve=>{release=resolve;});
}}));
const makeButton=()=>({isConnected:true,disabled:false,matches(){return this.disabled;},focus(){document.activeElement=this;}});
for(const outcome of ['enabled','boundary','tabbed','missing','disabled']){
 const dialog=await open();
 const next=makeButton(),other=makeButton();
 const fields={...makeButton(),querySelector:()=>null,querySelectorAll:()=>[],getBoundingClientRect:()=>({top:0,bottom:100})};
 dialog.$inject_state({scrollEl:fields});
 next.focus();
 try {
  const moving=dialog.$capture_state().moveRow(1,next);
  assert.equal(document.activeElement,fields,'busy navigation retains modal focus');
  if(outcome==='boundary')next.disabled=true;
  if(['tabbed','missing','disabled'].includes(outcome))other.focus();
  if(outcome==='missing')document.activeElement=document.body;
  if(outcome==='disabled')other.disabled=true;
  release({offset:1,total_filtered_rows:2,annotation_revision:0,rows:[makeTarget(92).row]});
  await moving;
  assert.equal(dialog.$capture_state().$expandedCell.rowIndex,92);
  assert.equal(document.activeElement,outcome==='enabled'?next:outcome==='tabbed'?other:fields,outcome);
 } finally {dialog.$destroy();}
}
`));

test('source jumps recheck the original result row even when filtered and sorted', () => runSvelteTest(fixture + String.raw`
const {createOwnedRequests}=await import('./src/lib/workspace/requests.ts');
globalThis.__workspace.createReadScope=createOwnedRequests;
let check;
globalThis.__workspace.backend.update(api=>({...api,queryProjectRows:args=>{
  requests.push(args);
  check=Promise.withResolvers();
  return check.promise;
},cancelRequest:async()=>{}}));
workspace.appliedFilters.update(filters=>({...filters,search:'filtered'}));
workspace.sortKey.set('focus');
workspace.sortDirection.set('desc');
const dialog=await open();
const jumps=[],notices=[];
dialog.$on('jump',event=>jumps.push(event.detail));
dialog.$on('notify',event=>notices.push(event.detail));
try {
  const {$expandedCell:target,jumpToRow,closeCell}=dialog.$capture_state();
  const origin={projectId:'source',rowIndex:42};
  target.row.origin=origin;
  for(const stale of [undefined,{...origin,projectId:'other'},{...origin,rowIndex:43}]){
    const jump=jumpToRow();
    check.resolve({rows:[{row_index:91,origin:stale}]});
    await jump;
    assert.equal(notices.pop()?.tone,'error');
    assert.equal(dialog.$capture_state().$expandedCell,target);
  }
  const {projectId,offset,limit,pageColumns,search,sortKey}=requests[0];
  assert.deepEqual([projectId,offset,limit,pageColumns,search,sortKey],['case-a',91,1,[],'',null]);
  const late=jumpToRow();
  closeCell();
  check.resolve({rows:[target.row]});
  await late;
  assert.deepEqual(jumps,[]);
  expandedCell.set(target);
  await tick();
  const verified=jumpToRow();
  check.resolve({rows:[target.row]});
  await verified;
  assert.deepEqual(jumps,[origin]);
  assert.equal(dialog.$capture_state().$expandedCell,null);
} finally {dialog.$destroy();}
`));

test('a newer page cannot confirm the annotations of an absent detail row', () => runSvelteTest(fixture + String.raw`
for (const filtered of [true,false]) {
  workspace.invalidateViewRequests();
  workspace.appliedFilters.update(f=>({...f,flagFilter:filtered?'none':'all'}));
  let revision=0;
  const reads=[];
  globalThis.__workspace.backend.update(api=>({...api,
    locateProjectRow:async()=>({position:filtered&&revision?null:0,annotation_revision:revision,total_filtered_rows:1}),
    queryProjectRows:async({offset,flagFilter,pageColumns})=>{
      reads.push([offset,flagFilter,pageColumns]);
      return {offset,annotation_revision:revision,rows:[{...makeTarget(91).row,bookmarked:true,flag:'critical'}]};
    },
  }));
  const dialog=await open();
  try {
    revision++;
    workspace.observeAnnotations({ revision });
    workspace.registerLoadedPage(1,250,[]);
    await new Promise(resolve=>setImmediate(resolve));
    const {navigationState,$expandedCell}=dialog.$capture_state();
    assert.equal(navigationState.position,filtered?null:0);
    assert.equal($expandedCell.row.bookmarked,true);
    assert.deepEqual(reads,[[91,'all',[]]]);
  } finally { dialog.$destroy(); expandedCell.set(null); }
}
`));

test('hiding the focused column keeps the row and moves through visible columns only', () => runSvelteTest(fixture + String.raw`
let locates=0;
globalThis.__workspace.backend.update(api=>({...api,
  locateProjectRow:async args=>{locates++;return api.locateProjectRow(args);},
  queryProjectRows:async({pageColumns})=>{
    assert.deepEqual(pageColumns,columns.filter(id=>id!=='hidden'));
    return {offset:1,total_filtered_rows:2,annotation_revision:0,rows:[makeTarget(92).row]};
  },
}));
const dialog=await open();
try {
  const {toggleHiddenColumns,navigation,fields,navigationScope}=dialog.$capture_state();
  toggleHiddenColumns();
  expandedCell.set({...makeTarget(91),columnId:'hidden'});
  await tick();
  toggleHiddenColumns();
  await tick();
  assert.equal(dialog.$capture_state().$expandedCell.columnId,'empty');
  assert.equal(dialog.$capture_state().fields,fields);
  assert.equal(locates,1);
  await navigation.move(1);
  assert.equal(dialog.$capture_state().navigationScope,navigationScope);
  const next=dialog.$capture_state().$expandedCell;
  assert.deepEqual([next.rowIndex,next.columnId],[92,'empty']);
} finally {dialog.$destroy();}
`));

test('a pending sighting jump follows the visible columns at projection and display time', () => runSvelteTest(fixture + String.raw`
for(const during of ['locate','read']){
  const projections=[];
  const started=Promise.withResolvers(),delayed=Promise.withResolvers();
  globalThis.__workspace.backend.update(api=>({...api,
    async locateProjectRow({rowIndex}){
      if(rowIndex===90&&during==='locate'){started.resolve();await delayed.promise;}
      return {position:rowIndex-90,annotation_revision:0,total_rows:2,total_filtered_rows:2};
    },
    async queryProjectRows({offset,pageColumns}){
      projections.push(pageColumns.includes('hidden'));
      if(offset===0&&during==='read'){started.resolve();await delayed.promise;}
      return {offset,total_filtered_rows:2,annotation_revision:0,rows:[makeTarget(90+offset).row]};
    },
  }));
  const dialog=await open();
  try {
    const {toggleHiddenColumns,navigation}=dialog.$capture_state();
    toggleHiddenColumns();
    const jumping=navigation.move({rowIndex:90,columnId:'hidden',signal:new AbortController().signal});
    await started.promise;
    toggleHiddenColumns();
    delayed.resolve();
    await jumping;
    await tick();
    const next=dialog.$capture_state().$expandedCell;
    assert.deepEqual([next.rowIndex,next.columnId],[90,'empty']);
    await navigation.move(1);
    assert.deepEqual(projections,[during==='read',false]);
  } finally {dialog.$destroy();}
}
`));

test('Copy all fields uses one owned read and copies full values in field order', () => runSvelteTest(fixture + String.raw`
const dialog=await open();
const notices=[];
dialog.$on('notify',event=>notices.push(event.detail));
try {
  const copy=dialog.$capture_state().copyAllFields;
  assert.equal(dialog.isCopyingAllFields(),false);
  const copying=copy();
  const duplicate=copy();
  assert.equal(dialog.isCopyingAllFields(),true);
  assert.deepEqual(requests,[{projectId:'case-a',rowIndex:91,requestId:'detail-copy-owner',tableFormats:{}}]);
  assert.deepEqual(copied,[]);
  const values=fullRow('literal "quotes"');
  pending[0].resolve(values);
  await Promise.all([copying,duplicate]);
  assert.equal(dialog.isCopyingAllFields(),false);
  assert.deepEqual(copied,['Message: literal "quotes"\nHidden: '+values.hidden.text+'\nEmpty: \nNullable: null']);
  assert.equal(dialog.$capture_state().$expandedCell.rowIndex,91);
  assert.deepEqual(notices,[{message:'Copied all fields.',tone:'success'}]);
} finally {dialog.$destroy();}
`));

test('a late row read cannot copy after another copy or a change of target', () => runSvelteTest(fixture + String.raw`
const {cancelPendingCopy}=await import('./src/lib/utils/clipboard.ts');
for(const outcome of ['row','project','closed','destroyed','copied']){
  const dialog=await open();
  const notices=[];
  dialog.$on('notify',event=>notices.push(event.detail));
  const copying=dialog.$capture_state().copyAllFields();
  if(outcome==='row')expandedCell.set(makeTarget(92));
  if(outcome==='project')projectDetail.set({project:{meta:{id:'case-b'}},columns});
  if(outcome==='closed')dialog.$capture_state().closeCell();
  if(outcome==='destroyed')dialog.$destroy();
  if(outcome==='copied')cancelPendingCopy();
  else assert.equal(dialog.isCopyingAllFields(),false,outcome);
  await tick();
  pending.at(-1).resolve(fullRow('obsolete evidence'));
  await copying;
  assert.deepEqual(copied,[],outcome);
  assert.deepEqual(notices,[],outcome);
  if(outcome!=='destroyed')dialog.$destroy();
}
requests.length=0;

const reopened=await open();
try {
  const copy=reopened.$capture_state().copyAllFields;
  const oldCopy=copy();
  reopened.$capture_state().closeCell();
  await tick();
  expandedCell.set(makeTarget(91));
  await tick();
  const newCopy=copy();
  pending.at(-2).resolve(fullRow('before reopening'));
  await oldCopy;
  assert.deepEqual(copied,[],'reopening the same row creates a new owner');
  const duplicate=copy();
  assert.equal(requests.length,2,'an older completion does not unlock the reopened row');
  pending.at(-1).resolve(fullRow('after reopening','fresh'));
  await Promise.all([newCopy,duplicate]);
  assert.deepEqual(copied,['Message: after reopening\nHidden: fresh\nEmpty: \nNullable: null']);
} finally {reopened.$destroy();}
`));

test('a failed or incomplete full-row read never copies partial evidence', () => runSvelteTest(fixture + String.raw`
const dialog=await open();
const notices=[];
dialog.$on('notify',event=>notices.push(event.detail));
try {
  const copy=dialog.$capture_state().copyAllFields;
  for(const outcome of ['failed','truncated','absent']){
    const copying=copy();
    const values=fullRow('previous table preview is insufficient');
    if(outcome==='failed')pending.at(-1).reject(Error('Row read failed.'));
    else {
      if(outcome==='truncated')values.hidden.truncated=true;
      if(outcome==='absent')delete values.hidden;
      pending.at(-1).resolve(values);
    }
    await copying;
    assert.deepEqual(copied,[],outcome);
    assert.equal(notices.at(-1)?.tone,'error',outcome);
    assert.equal(dialog.$capture_state().$expandedCell.rowIndex,91);
  }
  assert.equal(requests.length,3,'the user can retry after every failure');
  assert.equal(notices.length,3);
} finally {dialog.$destroy();}
`));
test('row detail retry and focus containment keep focus inside the dialog', () => runSvelteTest(fixture + String.raw`
workspace.hiddenColumns.set(new Set(columns));
const dialog=await open();
try {
  const {handleDialogKey,keepDialogFocus,retryField}=dialog.$capture_state();
  const retry={isConnected:true,focus(){document.activeElement=this;}};
  const control=()=>({isConnected:true,tabIndex:0,matches:()=>false,checkVisibility:()=>true,focus(){document.activeElement=this;}});
  const first=control(),middle=control(),scrollEl=control();
  const items=[first,middle,scrollEl];
  const field={querySelector(){return retry;}};
  const dialogEl={isConnected:true,
    querySelectorAll(){return items;},
    contains(node){return [...items,scrollEl,retry,field,dialogEl].includes(node);},
    focus(){document.activeElement=this;}};
  dialog.$inject_state({dialogEl,scrollEl});
  const key=(value,shiftKey=false,code=value)=>{
    return {key:value,code,shiftKey,prevented:false,stopPropagation(){},preventDefault(){this.prevented=true;}};
  };
  document.activeElement=document.body;
  let event=key('Tab');
  handleDialogKey(event);
  assert.equal(document.activeElement,first,'Tab from outside the dialog enters at the first stop');
  assert.equal(event.prevented,true);
  document.activeElement=scrollEl;
  event=key('Tab');
  handleDialogKey(event);await tick();
  assert.equal(document.activeElement,first,'Tab wraps from the last stop');
  document.activeElement=first;
  event=key('Unidentified',true,'Tab');
  handleDialogKey(event);await tick();
  assert.equal(document.activeElement,scrollEl,'WebKit Shift+Tab wraps to the scroll region when all fields are hidden');
  document.activeElement=middle;
  event=key('Tab');
  handleDialogKey(event);
  assert.equal(event.prevented,false,'middle Tab keeps native traversal');
  assert.equal(document.activeElement,middle);
  document.activeElement=textarea;
  const transient=keepDialogFocus();
  assert.equal(document.activeElement,textarea,'clipboard selection can finish before focus is restored');
  document.activeElement=middle;
  await transient;
  assert.equal(document.activeElement,middle,'clipboard restoration keeps the original focused button');
  document.activeElement=document.body;
  await keepDialogFocus();
  assert.equal(document.activeElement,scrollEl,'focus outside the modal returns to its scroll region');
  document.activeElement=document.body;
  await retryField('focus',field);
  assert.equal(document.activeElement,retry,'re-rendered Retry receives focus');
  field.querySelector=()=>null;
  document.activeElement=document.body;
  await retryField('focus',field);
  assert.equal(document.activeElement,scrollEl,'missing operation falls back to the dialog scroll region');
} finally {dialog.$destroy();}
`));
