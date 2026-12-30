import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('cell menu placement keeps keyboard anchors and flipped pointer menus on screen', () => runSvelteTest(String.raw`
globalThis.window={innerWidth:480,innerHeight:320};
globalThis.__workspace={createReadScope:()=>({dispose(){}})};
const Menu=await compileHeadless('table/CellContextMenu');
for(const [x,y,expected] of [[-1258,-80,[8,8]], [12,15,[12,15]], [460,300,[280,100]], [800,600,[292,112]]]) {
 const menu=await mountHeadless(Menu,{projectId:'case',rowIndex:1,columnId:'c1',preview:{text:'value',kind:'string'},x,y});
 menu.$inject_state({menuEl:{getBoundingClientRect:()=>({width:180,height:200})}});
 menu.$capture_state().placeMenu();
 const {left,top}=menu.$capture_state();
 assert.deepEqual([left,top],expected);
 menu.$destroy();
}
`));

test('nearby event options submit the chosen window and cancel without opening a tab', () => runSvelteTest(String.raw`
globalThis.__workspace={projectDetail:writable({columns:['c000003','c000002']}),columnLabels:writable(new Map())};
const Dialog=await compileHeadless('analysis/NearbyEventsDialog');
for (const confirm of [false, true]) {
 const timeColumns=['c000003','c000002'];
 const dialog=await mountHeadless(Dialog,{projectId:'case',rowIndex:42,timeColumns,validTimeColumns:timeColumns});
 const element={open:true,close(){this.open=false;}};
 dialog.$inject_state({dialog:element,columnId:'c000002',minutes:30});
 const events=[];
 dialog.$on('submit',event=>events.push(event.detail));
 dialog.$on('cancel',()=>events.push('cancel'));
 const actions=dialog.$capture_state();
 if (confirm) actions.submit(); else actions.cancel();
 actions.submit();
 assert.equal(element.open,false);
 assert.deepEqual(events,confirm?[{projectId:'case',rowIndex:42,columnId:'c000002',minutes:30}]:['cancel']);
 dialog.$destroy();
}
`));

test('cell menu keyboard navigation stays in the enabled actions and Escape restores the trigger', () => runSvelteTest(String.raw`
globalThis.Node = class {};
globalThis.document = {dispatchEvent: () => true, activeElement: null, body: new Node()};
globalThis.__workspace = {createReadScope: () => ({dispose(){}})};
const Menu = await compileHeadless('table/CellContextMenu');
const props = {projectId: 'case', rowIndex: 1, columnId: 'c1', preview: {text: null, kind: 'null'}, x: 0, y: 0};
const menu = await mountHeadless(Menu, props);
const buttons = ['Copy value', 'Show nearby events…'].map(label => Object.assign(new Node(), {
  label, focus() { document.activeElement = this; },
}));
const outside = new Node();
const menuEl = {contains: target => buttons.includes(target), querySelectorAll(selector) {
  assert.equal(selector, 'button:not(:disabled)');
  return buttons;
}};
menu.$inject_state({menuEl});
const events = [];
menu.$on('close', event => events.push(event.detail));
const press = (panel, key, target = document.activeElement) => {
  let prevented = false, stopped = false;
  panel.$capture_state().handleWindowKeydown({key, target, preventDefault(){ prevented = true; }, stopPropagation(){ stopped = true; }});
  return {prevented, stopped};
};
buttons[0].focus();
assert.deepEqual(press(menu, 'ArrowDown', outside), {prevented: false, stopped: false});
for (const [key, index] of [['ArrowUp', 1], ['ArrowDown', 0], ['End', 1], ['Home', 0]]) {
  assert.deepEqual(press(menu, key), {prevented: true, stopped: false});
  assert.equal(document.activeElement, buttons[index]);
}
assert.deepEqual(press(menu, 'Escape'), {prevented: true, stopped: true});
menu.$capture_state().handleWindowFocus({target: outside});
assert.deepEqual(events, [{restoreFocus: true}]);
menu.$destroy();

const tabbed = await mountHeadless(Menu, props);
tabbed.$inject_state({menuEl});
tabbed.$on('close', event => events.push(event.detail));
tabbed.$capture_state().handleWindowFocus({target: outside});
assert.deepEqual(press(tabbed, 'Escape', outside), {prevented: false, stopped: false});
assert.deepEqual(events, [{restoreFocus: true}, {restoreFocus: false}]);
tabbed.$destroy();

for (const [busy, target, restoreFocus] of [[true, document.body, true], [true, outside, false], [false, document.body, false]]) {
  const pending = await mountHeadless(Menu, props);
  pending.$inject_state({menuEl, busy});
  document.activeElement = target;
  const closes = [];
  pending.$on('close', event => closes.push(event.detail));
  assert.deepEqual(press(pending, 'Escape'), {prevented: restoreFocus, stopped: restoreFocus});
  assert.deepEqual(closes, [{restoreFocus}]);
  pending.$destroy();
}
`));

test('a column menu dismisses when focus leaves without reclaiming focus', () => runSvelteTest(String.raw`
globalThis.Node = class {};
const Menu = await compileHeadless('table/ColumnContextMenu');
const first = new Node(), other = new Node();
const menu = await mountHeadless(Menu, {columnId: 'c1', label: 'Evidence', x: 0, y: 0});
menu.$inject_state({menu: { contains: target => target === first }});
const events = [];
menu.$on('close', event => events.push(event.detail));
const {outside} = menu.$capture_state();
outside({target: first});
assert.deepEqual(events, []);
outside({target: other});
outside({target: other});
assert.deepEqual(events, [{restoreFocus: false}]);
menu.$destroy();
`));

test('decoding releases modal focus before returning to the column header', () => runSvelteTest(String.raw`
const Dialog=await compileHeadless('table/DecodeDialog');
for(const [action,event] of [['dismiss','close'],['apply','format']]){
 const view=await mountHeadless(Dialog,{columnId:'c1',label:'Evidence',samples:[]});
 const dialog={open:true,close(){this.open=false;}};
 view.$inject_state({dialog});
 const states=[];
 view.$on(event,()=>states.push(dialog.open));
 view.$capture_state()[action]();
 assert.deepEqual(states,[false]);
 view.$destroy();
}
`));

test('a completed copy notifies and closes only its still-mounted context menu', () => runSvelteTest(String.raw`
globalThis.document={dispatchEvent:()=>true,activeElement:null,body:{append(){}},execCommand:()=>false,
 createElement:()=>({style:{},select(){},remove(){}})};
globalThis.HTMLElement=class {};
globalThis.__workspace={backend:writable(null),projectDetail:writable({project:{meta:{id:'case'}}}),
 addFilterCondition(){},createReadScope:()=>({dispose(){}})};
const Menu=await compileHeadless('table/CellContextMenu');
const props={projectId:'case',rowIndex:1,columnId:'c1',preview:{text:'exact old value',kind:'string'},x:0,y:0};
console.error=()=>{};let copies=0;
for(const destroyed of [false,true])for(const failed of [false,true]){
 let release,begin;
 const held=new Promise((done,reject)=>{release=()=>failed?reject(Error('Permission denied')):done();});
 const started=new Promise(resolve=>{begin=resolve;});
 Object.defineProperty(globalThis,'navigator',{configurable:true,value:{clipboard:{writeText:text=>{
  assert.equal(text,'exact old value');copies++;begin();return held;
 }}}});
 const menu=await mountHeadless(Menu,props);
 let current='old-menu';const notifications=[];
 menu.$on('close',()=>{current=null;});menu.$on('notify',event=>notifications.push(event.detail.message));
 const copying=menu.$capture_state().copyValue({detail:1});await started;
 if(destroyed){menu.$destroy();current='replacement-menu';}
 release();await copying;
 assert.equal(current,destroyed?'replacement-menu':null);
 assert.deepEqual(notifications,destroyed?[]:[failed?'Failed to copy cell value.':'Copied cell value.']);
 if(!destroyed)menu.$destroy();
}
assert.equal(copies,4);
for(const [kind,preview,expected] of [['missing','',null],['string','',''],['null','null','null']]){
 const written=[];
 Object.defineProperty(globalThis,'navigator',{configurable:true,value:{clipboard:{writeText:async text=>written.push(text)}}});
 const menu=await mountHeadless(Menu,{...props,preview:{kind,text:preview}});
 let closed=false;const notifications=[];
 menu.$on('close',()=>{closed=true;});menu.$on('notify',event=>notifications.push(event.detail.message));
 await menu.$capture_state().copyValue({detail:1});
 assert.deepEqual(written,expected===null?[]:[expected]);
 assert.equal(closed,expected!==null);
 assert.deepEqual(notifications,expected===null?[]:['Copied cell value.']);
 menu.$destroy();
}
`));

test('keyboard copy restores the cell when no other control took focus', () => runSvelteTest(String.raw`
const button={},body={},outside={};
globalThis.document={dispatchEvent:()=>true,activeElement:button,body};
globalThis.__workspace={projectDetail:writable({project:{meta:{id:'case'}}}),createReadScope:()=>({dispose(){}})};
const Menu=await compileHeadless('table/CellContextMenu');
for(const [detail,destination,restoreFocus] of [[0,button,true],[0,body,true],[0,outside,false],[1,body,false]]){
 Object.defineProperty(globalThis,'navigator',{configurable:true,value:{clipboard:{writeText:async()=>{
  document.activeElement=destination;
 }}}});
 const menu=await mountHeadless(Menu,{projectId:'case',rowIndex:1,columnId:'c1',preview:{text:'value',kind:'string'},x:0,y:0});
 menu.$inject_state({menuEl:{contains:element=>element===button}});
 const closings=[];menu.$on('close',event=>closings.push(event.detail));
 document.activeElement=button;
 await menu.$capture_state().copyValue({detail});
 assert.deepEqual(closings,[{restoreFocus}]);
 menu.$destroy();
}
`));

test('cell IOC drafts preserve raw values and require an owned complete response', () => runSvelteTest(String.raw`
globalThis.document={dispatchEvent:()=>true,activeElement:null};globalThis.HTMLElement=class {};
console.error=()=>{};
const projectDetail=writable({project:{meta:{id:'case'}}});let read;
globalThis.__workspace={backend:writable({getCell:args=>read(args)}),projectDetail,
 addFilterCondition(){throw Error('must not filter or annotate');},
 createReadScope:()=>({run:(_key,api,request)=>request('owned-read'),dispose(){}})};
const Menu=await compileHeadless('table/CellContextMenu');
const props={projectId:'case',rowIndex:91,columnId:'c000002',x:0,y:0};
for(const [kind,value] of [['string',''],['string','  -literal:a|b "quoted" C:\\Temp\\  '],
 ['array','["a|b", "C:\\Temp"]'],['object','{"name":"quoted value"}']]){
 read=()=>{throw Error('complete cells must not be fetched');};
 const menu=await mountHeadless(Menu,{...props,preview:{kind,text:value}});const events=[];
 menu.$on('close',()=>{events.push('close');menu.$set({projectId:'',columnId:''});});
 menu.$on('iocRule',event=>events.push(event.detail));
 await menu.$capture_state().createIocRule();
 assert.deepEqual(events,['close',{projectId:'case',columnId:'c000002',value,...(kind==='string'?{}:{kind})}]);
 menu.$destroy();
}
const plain=await mountHeadless(Menu,{...props,preview:{text:'alpha',kind:'string',jsonString:true}});
let rule;
plain.$on('iocRule',event=>rule=event.detail);
await plain.$capture_state().createIocRule();
assert.deepEqual(rule,{projectId:'case',columnId:'c000002',value:'alpha',kind:'string'});
plain.$destroy();
for(const kind of ['null','missing']){
 const menu=await mountHeadless(Menu,{...props,preview:{kind,text:null}});const events=[];
 menu.$on('iocRule',event=>events.push(event.detail));await menu.$capture_state().createIocRule();
 assert.deepEqual(events,[]);menu.$destroy();
}
for(const outcome of ['success','empty','failed','missing','null','truncated','closed','destroyed','other-project','other-row']){
 projectDetail.set({project:{meta:{id:'case'}}});let resolve,reject;
 const pending=new Promise((yes,no)=>{resolve=yes;reject=no;});let requests=0;
 read=args=>{requests++;assert.deepEqual(args,{projectId:'case',rowIndex:91,columnId:'c000002',requestId:'owned-read',tableFormats:{}});return pending;};
 const menu=await mountHeadless(Menu,{...props,preview:{text:'preview only',kind:'string',truncated:true}});const events=[],notices=[];
 menu.$on('iocRule',event=>events.push(event.detail));menu.$on('notify',event=>notices.push(event.detail));
 const creating=menu.$capture_state().createIocRule();assert.equal(requests,1);
 if(outcome==='closed')menu.$capture_state().close();
 if(outcome==='destroyed')menu.$destroy();
 if(outcome==='other-project')projectDetail.set({project:{meta:{id:'other'}}});
 if(outcome==='other-row'){menu.$set({rowIndex:92});await tick();}
 const exact='  full "quoted" value C:\\Temp\\ | -x:y\n'+'z'.repeat(300);
 if(outcome==='failed')reject(Error('read failed'));
 else resolve({text:outcome==='empty'?'':exact,kind:outcome==='null'?'null':outcome==='missing'?'missing':'string',
  truncated:outcome==='truncated',length:exact.length});
 await creating;
 assert.deepEqual(events,['success','empty'].includes(outcome)?[{projectId:'case',columnId:'c000002',value:outcome==='empty'?'':exact}]:[],outcome);
 assert.equal(notices.length,['failed','missing','null','truncated'].includes(outcome)?1:0,outcome);
 if(outcome!=='destroyed')menu.$destroy();
}
`));

test('cell Search adds the full literal to Search in without changing typed queries', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const {createConditionState,rootGroup}=await import('./src/lib/stores/condition.ts');
const conditions=createConditionState();
const search=writable('previous query');
let read;
globalThis.__workspace={backend:writable({getCell:args=>read(args)}),
 projectDetail:writable({project:{meta:{id:'case'}}}),search,...conditions,
 createReadScope:()=>({run:(_key,_api,request)=>request('owned-read'),dispose(){}})};
const Menu=await compileHeadless('table/CellContextMenu');
const props={projectId:'case',rowIndex:91,columnId:'c000002',x:0,y:0};
const cellRead=Promise.withResolvers();
read=()=>cellRead.promise;
const across=await mountHeadless(Menu,{...props,preview:{text:'value',kind:'string',truncated:true}});
const searches=[];
across.$on('investigate',event=>searches.push(event.detail));
const lookup=across.$capture_state().searchValue(true);
across.$set({canSearchLogs:false});await tick();
cellRead.resolve({kind:'string',text:'value',truncated:false,length:5});
await lookup;
assert.deepEqual(searches,[],'the last source tab closed during the cell read');
across.$destroy();
for(const [kind,text] of [['string','["alice"]'],['array','["alice"]'],['object','{"user":"alice"}']]) {
 const menu=await mountHeadless(Menu,{...props,preview:{kind,text}});
 menu.$on('investigate',event=>searches.push(event.detail));
 await menu.$capture_state().searchValue(true);
 assert.deepEqual(searches.pop(),{mode:'search',value:kind==='string'?text:{cell:text}});
 menu.$destroy();
}
const typed=await mountHeadless(Menu,{...props,preview:{text:'1',kind:'string',jsonString:true}});
typed.$on('close',()=>typed.$set({columnId:''}));
await typed.$capture_state().applyFilter('eq');
assert.deepEqual(get(conditions.conditionPayload),{kind:'and',children:[
 {column:'c000002',op:'eq',values:['1'],negated:false},{column:'c000002',op:'kind',values:['string'],negated:false}]});
typed.$destroy();conditions.conditionTree.set(rootGroup());
for(const raw of ['https://example.com/path','-test','alpha|beta','@tag:review','  padded  ',
 'x'.repeat(256)+'evidence:alpha | "keep\r\nvalue"\n-exclude']) {
 read=async args=>{
  assert.deepEqual(args,{projectId:'case',rowIndex:91,columnId:'c000002',requestId:'owned-read',tableFormats:{}});
  return {kind:'string',text:raw,truncated:false,length:raw.length};
 };
 const menu=await mountHeadless(Menu,{...props,preview:{text:raw.slice(0,256),kind:'string',truncated:raw.length>256}});
 await menu.$capture_state().searchValue();
 assert.deepEqual(get(conditions.conditionPayload),{column:'',op:'contains',values:[raw],negated:false});
 assert.equal(get(search),'previous query');
 conditions.conditionTree.set(rootGroup());
 menu.$destroy();
}
const notices=[];
for(const [kind,text] of [['null','null'],['missing',''],['string',' \t\r\n '],['string',' '.repeat(600)],
 ['string','あ'.repeat(24000)],['string',' '.repeat(65536)+'needle']]) {
 read=async ()=>({kind,text,truncated:false,length:text.length});
 const menu=await mountHeadless(Menu,{...props,preview:{kind,text:text.slice(0,256),truncated:text.length>256}});
 menu.$on('notify',event=>notices.push(event.detail.message));
 await menu.$capture_state().searchValue();
 assert.equal(get(conditions.conditionPayload),null);
 assert.equal(get(search),'previous query');
 menu.$destroy();
}
assert.deepEqual(notices,['This cell has no text to search.',...Array(2).fill('This cell exceeds the 64 KiB search query limit.')]);
`));

test('keyboard cell actions restore the cell when focus stayed in the menu', () => runSvelteTest(String.raw`
const body={},button={};
globalThis.document={dispatchEvent:()=>true,activeElement:null,body};
const filters=[],ioc=[];
globalThis.__workspace={backend:writable(null),projectDetail:writable({project:{meta:{id:'case'}}}),
 addFilterCondition(...args){filters.push(args);},createReadScope:()=>({dispose(){}})};
const Menu=await compileHeadless('table/CellContextMenu');
for(const [name,invoke] of [
 ['Search',(state,event)=>state.searchValue(false,event)],
 ['Filter in',(state,event)=>state.applyFilter('eq',event)],
 ['Filter out',(state,event)=>state.applyFilter('ne',event)],
 ['Create IOC rule',(state,event)=>state.createIocRule(event)],
]){
 for(const [detail,focused,restoreFocus] of [
  [0,button,true],[0,body,true],[1,button,false],[1,body,false],
 ]){
  filters.length=0;ioc.length=0;
  document.activeElement=focused;
  const menu=await mountHeadless(Menu,{projectId:'case',rowIndex:1,columnId:'c1',preview:{text:'value',kind:'string'},x:0,y:0});
  menu.$inject_state({menuEl:{contains:element=>element===button}});
  const closes=[];
  menu.$on('close',event=>closes.push(event.detail));
  menu.$on('iocRule',event=>ioc.push(event.detail));
  await invoke(menu.$capture_state(),{detail});
  assert.deepEqual(closes,[{restoreFocus}],name+' detail '+detail+' focus '+(focused===button?'menu':'body'));
  if(name==='Search')assert.deepEqual(filters,[['', 'contains', 'value']]);
  if(name==='Create IOC rule')assert.deepEqual(ioc,[{projectId:'case',columnId:'c1',value:'value'}]);
  menu.$destroy();
 }
}
`));

test('cell action load failures restore keyboard focus to the cell', () => runSvelteTest(String.raw`
globalThis.document={dispatchEvent:()=>true,activeElement:null,body:{}};
globalThis.HTMLElement=class {};
console.error=()=>{};
let reads=0;
globalThis.__workspace={
 backend:writable({getCell:async()=>{reads++;throw Error('read failed');}}),
 projectDetail:writable({project:{meta:{id:'case'}}}),
 addFilterCondition(){throw Error('must not filter');},
 createReadScope:()=>({run:(_key,_api,work)=>work('request'),dispose(){}}),
};
const Menu=await compileHeadless('table/CellContextMenu');
for(const [detail,restoreFocus] of [[0,true],[1,false]]){
 const cell={};
 const menu=await mountHeadless(Menu,{projectId:'case',rowIndex:1,columnId:'c1',preview:{text:'preview',kind:'string',truncated:true},x:0,y:0});
 menu.$inject_state({menuEl:{contains:target=>target===cell}});
 document.activeElement=cell;
 const closes=[],notices=[];
 menu.$on('close',event=>closes.push(event.detail));
 menu.$on('notify',event=>notices.push(event.detail.message));
 await menu.$capture_state().copyValue({detail});
 assert.deepEqual(closes,[{restoreFocus}]);
 assert.deepEqual(notices,['Failed to load the full cell value.']);
 menu.$destroy();
}
assert.equal(reads,2);
`));

test('context menu ArrowUp from the menu container reaches the last enabled item', () => runSvelteTest(String.raw`
globalThis.document={dispatchEvent:()=>true,activeElement:null,body:{}};
globalThis.HTMLElement=class {};
globalThis.Node=class {};
globalThis.window={innerWidth:800,innerHeight:600};
globalThis.__workspace={createReadScope:()=>({dispose(){}})};
const buttons=()=>['first','last'].map(label=>{const button={label,focus(){document.activeElement=button;}};return button;});
const menu=(items)=>({isConnected:true,getBoundingClientRect:()=>({width:180,height:100}),
 querySelector:()=>items[0],querySelectorAll:()=>items,contains:()=>true});
const press=event=>({key:'ArrowUp',preventDefault(){},stopPropagation(){}});
const Column=await compileHeadless('table/ColumnContextMenu');
{
 const items=buttons(),element=menu(items);
 const panel=await mountHeadless(Column,{columnId:'c1',label:'Evidence',x:0,y:0},{inject:{menu:element}});
 await tick();document.activeElement=element;
 panel.$capture_state().keydown(press());
 assert.equal(document.activeElement,items[1]);panel.$destroy();
}
const Tags=await compileHeadless('annotations/RowTagsMenu');
{
 const items=buttons(),element=menu(items);
 const trigger={isConnected:true,contains:()=>false,getBoundingClientRect:()=>({right:300,bottom:100})};
 const menuEl=await mountHeadless(Tags,{projectId:'case',rowIndex:0,tags:['tag'],trigger,menuId:'tag-menu'},{inject:{menu:element}});
 await tick();document.activeElement=element;
 menuEl.$capture_state().keydown(press());
 assert.equal(document.activeElement,items[1]);menuEl.$destroy();
}
const Tabs=await compileHeadless('app/ProjectTabContextMenu');
{
 const items=buttons(),element=menu(items);
 const panel=await mountHeadless(Tabs,{label:'case.csv',x:0,y:0},{inject:{menu:element}});
 await tick();document.activeElement=element;
 panel.$capture_state().keydown(press());
 assert.equal(document.activeElement,items[1]);panel.$destroy();
}
`));
