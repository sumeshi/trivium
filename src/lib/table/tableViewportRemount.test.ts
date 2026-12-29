import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('keyboard focus reveals unpinned Note controls and follows source links across recycled rows', () => runSvelteTest(String.raw`
import { get } from 'svelte/store';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
globalThis.document = {activeElement:null, dispatchEvent(){}, documentElement: {style: {setProperty(){}}}};
globalThis.Element = class {};
globalThis.HTMLElement = class extends Element {};
const frames=[];
globalThis.requestAnimationFrame = callback => frames.push(callback);
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
const columns = ['c1', 'c2'];
workspace.projectDetail.set({project: {meta: {id: 'narrow', total_records: 1}},
  columns, column_max_chars: {}, column_kinds: {}, iocs: []});
workspace.tableWidth.set(302);
workspace.scrollLeft.set(1200);
const body = {isConnected: true, clientWidth: 302, clientLeft: 0, clientHeight: 320, scrollTop: 0,
  scrollLeft: 1200, getBoundingClientRect: () => ({left: 9})};
const header = {scrollLeft: 1200};
const footer = {scrollLeft: 1200};
workspace.bodyScrollEl.set(body);
workspace.headerScrollEl.set(header);
const table = await mountHeadless(await compileHeadless('table/DataTable'));
table.$inject_state({horizontalScrollEl: footer});await tick();
const {revealHeaderControl, revealAfterResize, revealRowNoteControl, trackTabPress, clearTabFocus, trackFocus} = table.$capture_state();
const offscreen = {getBoundingClientRect: () => ({left: -782, right: -775})};
revealHeaderControl(offscreen, null);
assert.deepEqual([body.scrollLeft, header.scrollLeft, footer.scrollLeft, get(workspace.scrollLeft)], [193, 193, 193, 193]);

const narrowed = {getBoundingClientRect: () => ({left: 215, right: 222})};
document.activeElement = narrowed;
await revealAfterResize(narrowed, null);
assert.deepEqual([body.scrollLeft, header.scrollLeft, footer.scrollLeft, get(workspace.scrollLeft)], [183, 183, 183, 183]);
const stale = revealAfterResize(narrowed, null);
document.activeElement = null;
await stale;
assert.deepEqual([body.scrollLeft, header.scrollLeft, footer.scrollLeft, get(workspace.scrollLeft)], [183, 183, 183, 183]);

body.scrollLeft = header.scrollLeft = footer.scrollLeft = 0;
workspace.scrollLeft.set(0);
await tick();
revealHeaderControl({getBoundingClientRect: () => ({left: 418, right: 425})}, null);
assert.deepEqual([body.scrollLeft, header.scrollLeft, footer.scrollLeft, get(workspace.scrollLeft)], [114, 114, 114, 114]);

const rowNote = Object.assign(new HTMLElement(), {
  getBoundingClientRect: () => ({left: 237-body.scrollLeft, width: 182}),
  matches: selector => selector.includes('.memo-button'), closest: () => null,
});
body.contains = element => element === rowNote;
body.clientWidth = 242;
workspace.tableWidth.set(242);
body.scrollLeft = header.scrollLeft = footer.scrollLeft = 198;
workspace.scrollLeft.set(198);
await tick();
revealRowNoteControl(rowNote);
assert.deepEqual([body.scrollLeft, header.scrollLeft, footer.scrollLeft, get(workspace.scrollLeft)], [198, 198, 198, 198]);
document.activeElement = rowNote;
trackTabPress({key:'Tab'});
clearTabFocus(); // A pointer gesture can arrive before keyboard focus finishes.
trackFocus({target:rowNote});
for(const callback of frames.splice(0))callback();
assert.deepEqual([body.scrollLeft, header.scrollLeft, footer.scrollLeft, get(workspace.scrollLeft)], [198, 198, 198, 198]);
trackTabPress({key:'Tab'});
trackFocus({target:rowNote});
for(const callback of frames.splice(0))callback();
assert.deepEqual([body.scrollLeft, header.scrollLeft, footer.scrollLeft, get(workspace.scrollLeft)], [12, 12, 12, 12]);

body.clientWidth=900;
workspace.tableWidth.set(body.clientWidth);
await tick();
assert.equal(table.$capture_state().annotationLayout.pinNote, true);
revealHeaderControl(offscreen, null);
revealRowNoteControl(rowNote);
assert.deepEqual([body.scrollLeft, header.scrollLeft, footer.scrollLeft, get(workspace.scrollLeft)], [12, 12, 12, 12]);

const recycled = {isConnected: true, closest: () => ({dataset: {columnId: 'c2'}})};
const target = {dataset: {columnId: 'c2'}, focus() { document.activeElement = this; }};
workspace.totalFilteredRows.set(100);
workspace.viewportHeight.set(320);
await tick();
const row = {dataset: {position: '12', rowIndex: '42'}, querySelectorAll: () => [target]};
body.querySelector = selector => selector.includes('data-row-index="42"') ? row : null;
document.activeElement = document.body = {};
table.focusSourceRow(42, recycled);
assert.equal(document.activeElement, document.body, 'an offscreen row in the buffer cannot take focus');
row.dataset.position = '2';
table.focusSourceRow(42, recycled);
assert.equal(document.activeElement, target, 'a blurred and recycled opener still hands focus to the destination');
document.activeElement = rowNote;
table.focusSourceRow(42, recycled);
assert.equal(document.activeElement, rowNote, 'a later focus change wins');

workspace.appliedResultStatus.set('ready');
await tick();
const replacement = Object.assign(new HTMLElement(), target, {closest: () => row});
body.focus = () => { document.activeElement = body; };
body.contains = element => element === replacement;
const openDetail = () => {
  workspace.openCell('narrow', 'c2', {row_index:42});
  document.activeElement = document.body;
};
openDetail();
workspace.openCell('narrow', 'c1', {row_index:43});
workspace.totalFilteredRows.set(2);
await tick();
body.querySelector = selector => selector.includes('data-position="1"')
  ? {dataset: {position: '1'}, querySelectorAll: () => [replacement]} : null;
workspace.expandedCell.set(null);
assert.equal(document.activeElement, replacement, 'a removed opener returns to the same column of the closest remaining row');
body.querySelector = selector => selector.includes('data-row-index="42"') ? row
  : {dataset:{position:'1'}, querySelectorAll:()=>[replacement]};
openDetail();
workspace.expandedCell.set(null);
assert.equal(document.activeElement, replacement, 'an opener in the offscreen buffer uses the same fallback');
workspace.appliedResultStatus.set('pending');
await tick();
assert.equal(document.activeElement, body, 'a late refresh moves focus off disappearing cells');
workspace.appliedResultStatus.set('ready');
workspace.totalFilteredRows.set(100);
await tick();
table.focusSourceRow(42, recycled);
assert.equal(document.activeElement, target, 'a source jump can take over focus from the viewport');
document.activeElement = body;
body.querySelector = () => null;
openDetail();
workspace.expandedCell.set(null);
assert.equal(document.activeElement, body, 'empty results leave focus on the table');
const tab = Object.assign(new HTMLElement(), {isConnected: true, focus: target.focus});
document.activeElement = tab;
openDetail();
workspace.expandedCell.set(null);
assert.equal(document.activeElement, tab, 'a source outside the result restores the tab that opened it');
openDetail();
document.activeElement = rowNote;
workspace.expandedCell.set(null);
assert.equal(document.activeElement, rowNote, 'closing details does not reclaim focus from another control');
table.$destroy();
workspace.dispose();
`));

const viewportSetup = String.raw`
import { get } from 'svelte/store';
import { flushSync } from 'svelte';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
globalThis.document={dispatchEvent(){},activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.Element=class { closest(){return null;} };
globalThis.HTMLElement=class extends Element {};
const frames=new Map();let frameId=0;
globalThis.requestAnimationFrame=callback=>{frames.set(++frameId,callback);return frameId;};
globalThis.cancelAnimationFrame=id=>frames.delete(id);
const settle=async()=>{for(let step=0;step<6;step++)await tick();};
const flushFrames=()=>{for(const [id,callback] of [...frames]){frames.delete(id);callback();}};
const body=(width,maximum)=>{
 let left=0;
 return new class extends HTMLElement {
  isConnected=true;clientWidth=width;clientHeight=320;scrollTop=0;
  get scrollLeft(){return left;}set scrollLeft(value){left=Math.max(0,Math.min(maximum,value));}
 };
};
const Table=await compileHeadless('table/DataTable');
const fixture=async()=>{
 const workspace=createWorkspaceController();globalThis.__workspace=workspace;
 const columns=Array.from({length:256},(_,index)=>'c'+index);
 workspace.projectDetail.set({project:{meta:{id:'wide',total_records:8}},columns,column_max_chars:{},column_kinds:{},iocs:[]});
 workspace.currentProjectId.set('wide');workspace.totalRows.set(8);workspace.totalFilteredRows.set(8);
 workspace.appliedResultStatus.set('ready');workspace.scrollLeft.set(2000);
 const old=body(1000,20_000);old.scrollLeft=2000;
 workspace.bodyScrollEl.set(old);workspace.headerScrollEl.set({scrollLeft:2000});
 const observed=new Set(),unobserved=[];let resize;
 globalThis.ResizeObserver=class {
  constructor(callback){resize=callback;}
  observe(node){observed.add(node);}
  unobserve(node){observed.delete(node);unobserved.push(node);}
  disconnect(){observed.clear();}
 };
 const table=await mountHeadless(Table);await settle();
 return {workspace,columns,table,old,observed,unobserved,resize};
};`;

test('diagonal scrolling requests rows with their new columns and batches horizontal pans', () => runSvelteTest(viewportSetup + String.raw`
const {workspace,table,old}=await fixture();
workspace.totalFilteredRows.set(3000);
await settle();
const {handleScroll,resizingRows}=table.$capture_state();
const move=(left,top)=>{
 old.scrollLeft=left;old.scrollTop=top;
 handleScroll({currentTarget:old});
};
const positions=[];
const stop=workspace.scrollTop.subscribe(top=>positions.push([get(workspace.scrollLeft),top]));
move(4500,0);
assert.equal(get(workspace.scrollLeft),2000);
assert.equal(get(workspace.headerScrollEl).scrollLeft,4500);
move(7680,40000);await settle();
assert.deepEqual(positions.at(-1),[7680,40000]);
assert.ok(get(workspace.pageColumns).includes('c99'));
flushFrames();await settle();
assert.equal(positions.length,2);
resizingRows.set(true);
move(8000,15000);flushFrames();
assert.equal(get(workspace.scrollTop),40000,'native clamping must not replace the resize anchor');
stop();table.$destroy();workspace.dispose();
`));

test('native Tab reveals the next row without scaling the browser scroll twice', () => runSvelteTest(viewportSetup + String.raw`
const {workspace,table,old}=await fixture();
workspace.totalFilteredRows.set(1_000_000);await settle();
const {trackTabPress,trackFocus,handleScroll}=table.$capture_state();
const cell=new HTMLElement();
const checkbox=Object.assign(new HTMLElement(),{
 closest:selector=>selector==='.data-row'?{dataset:{position:'10',rowIndex:'99'}}:null,
});
old.contains=target=>target===cell||target===checkbox;
trackTabPress({key:'Tab',target:cell});
old.scrollTop=160; // The browser centers the next row before focusin.
trackFocus({target:checkbox});
handleScroll({currentTarget:old});
flushFrames();await settle();
const {focusStart,focusEnd}=table.$capture_state().windowGeometry;
assert.deepEqual([focusStart,focusEnd],[1,11]);
table.$destroy();workspace.dispose();
`));

test('compressed scrolling accumulates fractional moves and pages only the unfrozen area', () => runSvelteTest(viewportSetup + String.raw`
const {workspace,table,old}=await fixture();
let pixel=0,notifications=0;
old.dispatchEvent=event=>{if(event.type==='scroll')notifications++;};
Object.defineProperty(old,'scrollTop',{get:()=>pixel,set:value=>{pixel=Math.round(value);}});
workspace.totalFilteredRows.set(20_000_000);await settle();
const {viewport}=table.$capture_state();
const first=()=>table.$capture_state().windowGeometry.visibleStart;
const key=(key,options={})=>({key,target:old,preventDefault(){this.defaultPrevented=true;},...options});
for(let i=0;i<10;i++) {
 viewport.handleVerticalKey(key('ArrowDown'));
 viewport.handleScroll({currentTarget:old});flushFrames();await settle();
 assert.equal(first(),i+1);
}
viewport.handleVerticalKey(key('PageDown'));await settle();
assert.equal(first(),19);
for(const event of [key(' ',{target:new HTMLElement()}),key('ArrowUp',{isComposing:true}),key('PageDown',{ctrlKey:true})]){
 viewport.handleVerticalKey(event);
 assert.ok(!event.defaultPrevented);
}
for(let i=0;i<32;i++)viewport.forwardWheel({currentTarget:old,deltaY:-1,preventDefault(){}});
flushFrames();await settle();
assert.equal(first(),18);
old.scrollTop=0;viewport.handleScroll({currentTarget:old});await settle();
assert.equal(first(),0);
notifications=0;viewport.handleVerticalKey(key('ArrowDown'));await settle();
assert.equal(pixel,0);
assert.ok(notifications>0,'logical movement must still dismiss anchored menus');
viewport.handleVerticalKey(key('Home'));await settle();
assert.equal(first(),0);
const frozen={pinnedWidth:400,maxPan:499.5,edge:920};
old.scrollLeft=0;
for(const [action,left] of [['PageDown',500],['PageDown',580],['PageUp',500],['PageUp',0]]){
 viewport.handleHorizontalKey(key(action),20_000,frozen);
 old.scrollLeft=Math.round(old.scrollLeft);
 assert.equal(old.scrollLeft,left);
}
table.$destroy();workspace.dispose();
`));

test('only departing row controls release focus and their offscreen column block', () => runSvelteTest(viewportSetup + String.raw`
import {normalizeRow} from './src/lib/table/state.ts';
const {workspace,table,old,resize}=await fixture();
const {trackFocus,handleScroll}=table.$capture_state();
const reads=[];
table.$set({ensureRangeLoaded:start=>{if(start>0)reads.push(get(workspace.pageColumns));}});
const row={dataset:{position:'6',rowIndex:'93'}};
const cell=Object.assign(new HTMLElement(),{dataset:{columnId:'c99'},
 closest:selector=>selector==='.data-row'?row:cell});
get(workspace.headerScrollEl).contains=()=>false;
old.contains=target=>target===cell || target===old;
old.focus=options=>{
 assert.equal(options.preventScroll,true);
 document.activeElement=old;trackFocus({target:old});
};
workspace.totalFilteredRows.set(100);
workspace.registerLoadedPage(0,0,Array.from({length:100},(_,i)=>normalizeRow({row_index:99-i,cells:{},tags:[]})));
workspace.scrollLeft.set(7680);await settle();
document.activeElement=cell;trackFocus({target:cell});
workspace.scrollLeft.set(11000);
workspace.scrollTop.set(128);await settle();
assert.equal(document.activeElement,cell);
assert.ok(get(workspace.pageColumns).includes('c99'),'keep the focused column while its row remains mounted');
workspace.scrollTop.set(224);await settle();
assert.ok(table.$capture_state().virtualRows.some(item=>item.position===6));
assert.equal(document.activeElement,old,'a buffered row must not keep keyboard actions offscreen');
workspace.scrollTop.set(128);await settle();
document.activeElement=cell;trackFocus({target:cell});
reads.length=0;
old.scrollTop=2880;old.scrollLeft=15360;
handleScroll({currentTarget:old});await settle();flushFrames();
assert.equal(document.activeElement,old);
assert.ok(reads.length && reads.every(cols=>cols.includes('c195') && !cols.includes('c99')),
 'request the new window without the departing focus block');
const header=document.activeElement=new HTMLElement();
workspace.scrollTop.set(0);await settle();
assert.equal(document.activeElement,header);
row.dataset={position:'16',rowIndex:'83'};
document.activeElement=cell;
old.clientHeight=128;resize();flushFrames();await settle();
assert.equal(document.activeElement,old,'shrinking the viewport removes the focused slot');
table.$destroy();workspace.dispose();
`));

test('dismissed menus release their column block and respect the current table focus', () => runSvelteTest(viewportSetup + String.raw`
globalThis.MouseEvent=class {};
const {workspace,table}=await fixture();
const {openCellMenu,closeCellMenu,openColumnMenu,closeColumnMenu,trackFocus}=table.$capture_state();
const header=Object.assign(new HTMLElement(),{dataset:{columnId:'c150'},closest(){return this;}});
get(workspace.headerScrollEl).contains=target=>target===header;
const event={preventDefault(){},stopPropagation(){},currentTarget:{getBoundingClientRect:()=>({})}};
const openCell=kind=>openCellMenu(event,{row_index:0,cells:{c99:{kind}}},'c99');
const projected=id=>get(workspace.pageColumns).includes(id);
for(const [open,close] of [[()=>openCell('string'),closeCellMenu],[()=>openColumnMenu(event,'c99'),closeColumnMenu]]){
  workspace.scrollLeft.set(7680);await settle();
  open();
  document.activeElement=new HTMLElement();trackFocus({target:document.activeElement});
  workspace.scrollLeft.set(15360);await settle();
  assert.ok(projected('c99'),'the open menu retains its trigger');
  close(false);await settle();
  assert.ok(!projected('c99'),'a scroll can dismiss the menu without a focus event');
  open();
  document.activeElement=header;
  close(false);await settle();
  assert.ok(projected('c150') && !projected('c99'));
}
openCell('missing');await settle();
assert.equal(table.$capture_state().cellMenu,null);
assert.ok(projected('c150') && !projected('c99'),'an unavailable action must not pin its column');
table.$destroy();workspace.dispose();
`));

test('table resizes preserve the visible rows and remounts restore the horizontal position', () => runSvelteTest(viewportSetup + String.raw`
{
 const {workspace,table,old,resize}=await fixture();
 workspace.totalFilteredRows.set(1_000_000);workspace.scrollTop.set(4_000_000);await settle();
 const anchor=table.$capture_state().windowGeometry.visibleStart;
 const size=height=>{old.clientHeight=height;resize();};
 size(0);flushFrames();await settle();
 size(540);flushFrames();await settle();
 assert.equal(get(workspace.viewportHeight),540);
 assert.equal(table.$capture_state().windowGeometry.visibleStart,anchor,'compressed rows keep their position');
 size(320);workspace.scrollTop.set(2_000_000);flushFrames();await settle();
 assert.equal(old.scrollTop,2_000_000,'a newer navigation wins over a queued resize');
 const bottom=table.$capture_state().totalHeight-540;
 workspace.scrollTop.set(table.$capture_state().totalHeight-320);
 old.scrollTop=bottom; // The browser clamps before ResizeObserver runs.
 size(540);flushFrames();await settle();
 assert.equal(old.scrollTop,bottom,'the browser-clamped bottom is not remapped twice');
 assert.equal(get(workspace.scrollTop),bottom);
 size(320);old.scrollTop=bottom+220;table.$capture_state().handleScroll({currentTarget:old});
 await settle();flushFrames();await settle();
 assert.equal(old.scrollTop,bottom+220,'the previous maximum cannot clamp a shrinking viewport');
 table.$destroy();workspace.dispose();
}
{
 const {workspace,columns,table,old,observed,unobserved}=await fixture();
 old.isConnected=false;workspace.bodyScrollEl.set(null);workspace.headerScrollEl.set(null);
 workspace.totalFilteredRows.set(0);await settle();
 workspace.hiddenColumns.set(new Set(columns.slice(6)));await settle();
 const fresh=body(1254,0),header={scrollLeft:0},footer={scrollLeft:0};
 table.$inject_state({horizontalScrollEl:footer});workspace.headerScrollEl.set(header);
 workspace.bodyScrollEl.set(fresh);workspace.totalFilteredRows.set(8);await settle();
 assert.ok(unobserved.includes(old),'the detached viewport must stop being observed');
 assert.deepEqual([...observed],[fresh],'the replacement viewport must receive resize observations');
 assert.equal(get(workspace.tableWidth),1254,'the replacement viewport owns current geometry');
 assert.equal(get(workspace.scrollLeft),0,'publish browser clamping after restoring the retained position');
 assert.equal(header.scrollLeft,0);assert.equal(footer.scrollLeft,0);
 assert.deepEqual(table.$capture_state().renderedColumns.map(column=>column.id),columns.slice(0,6));
 table.$destroy();workspace.dispose();
}
{
 const {workspace,table,old}=await fixture();
 old.scrollLeft=2300;table.$capture_state().queueScroll(old);
 assert.equal(frames.size,1);
 old.isConnected=false;flushSync(()=>workspace.bodyScrollEl.set(null));
 const fresh=body(1100,20_000),header={scrollLeft:0};workspace.headerScrollEl.set(header);
 flushSync(()=>workspace.bodyScrollEl.set(fresh));await settle();flushFrames();
 assert.equal(fresh.scrollLeft,2000,'a still-valid saved offset returns on the new viewport');
 assert.equal(header.scrollLeft,2000);assert.equal(get(workspace.scrollLeft),2000);
 assert.equal(frames.size,0,'an old viewport cannot publish a delayed scroll frame');
 table.$destroy();workspace.dispose();
}
{
 const {workspace,table}=await fixture();
 const focused=[];
 const header=get(workspace.headerScrollEl);
 header.querySelectorAll=()=>[{dataset:{columnId:'c1'},querySelector:selector=>({focus:()=>focused.push(selector)})}];
 const tab=()=>table.$capture_state().columnTab({key:'Tab',preventDefault(){}},0);
 tab();await settle();
 assert.deepEqual(focused,['.column-sort']);
 tab();workspace.invalidateViewRequests();await settle();
 assert.equal(focused.length,1,'a delayed Tab cannot focus the same column in a replacement view');
 table.$destroy();workspace.dispose();
}
for(const action of ['wheel','newer-restore','replacement']){
 const {workspace,table,old,observed}=await fixture();
 old.isConnected=false;flushSync(()=>workspace.bodyScrollEl.set(null));
 const fresh=body(1100,20_000);flushSync(()=>workspace.bodyScrollEl.set(fresh));
 let current=fresh;
 if(action==='replacement'){
  current=body(900,20_000);flushSync(()=>workspace.bodyScrollEl.set(current));
 }
 current.scrollLeft=350;
 if(action==='newer-restore')workspace.scrollLeft.set(350);
 else table.$capture_state().queueScroll(current);
 await settle();flushFrames();await settle();
 assert.equal(current.scrollLeft,350,action+': an older asynchronous restore cannot undo new movement');
 assert.equal(get(workspace.scrollLeft),350,action+': only the current body publishes its position');
 assert.deepEqual([...observed],[current]);
 if(action==='replacement')assert.equal(fresh.scrollLeft,0,'a replaced body must not receive the stale restore');
 table.$destroy();workspace.dispose();
}
`));
