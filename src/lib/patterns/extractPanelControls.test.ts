import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const fixture = String.raw`
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();
workspace.projectDetail.set({project:{meta:{id:'source',name:'source',source_file_name:'source.csv',total_records:4}},
 columns:['first','second'],columns_meta:[],column_kinds:{},column_max_chars:{},
 color_rules:[],iocs:[]});
workspace.hiddenColumns.set(new Set(['second']));
workspace.queryCountKnown.set(true);
globalThis.__workspace=workspace;
globalThis.innerHeight=900;
const Extract=await compileHeadless('patterns/ExtractPanel');
const panel=await mountHeadless(Extract);
`;

test('Extract column popover dismisses independently and preserves its selected columns', () => runSvelteTest(fixture + String.raw`
let triggerFocus=0,inputFocus=0;
const picker={closest:()=>({getBoundingClientRect:()=>({bottom:800})}),getBoundingClientRect:()=>({bottom:200})};
panel.$inject_state({columnPicker:picker,columnTrigger:{focus:()=>triggerFocus++},columnInput:{focus:()=>inputFocus++}});
await tick();
let state=panel.$capture_state();
assert.deepEqual(state.selected,['first','second'],'default extraction includes hidden data columns');
await state.toggleColumns();
assert.equal(panel.$capture_state().columnMenuOpen,true);
assert.equal(inputFocus,1);
state.toggleColumn('first');
await tick();
assert.deepEqual(panel.$capture_state().selectedColumns,['second']);
state.outside({composedPath:()=>[picker]});
assert.equal(panel.$capture_state().columnMenuOpen,true,'internal checkbox clicks keep the picker open');
let prevented=0,stopped=0;
state.escape({key:'Escape',preventDefault:()=>prevented++,stopPropagation:()=>stopped++});
assert.equal(panel.$capture_state().columnMenuOpen,false);
assert.equal(triggerFocus,1);
assert.equal(prevented,1);
assert.equal(stopped,1,'Escape is consumed before the parent drawer handler');
assert.deepEqual(panel.$capture_state().selectedColumns,['second']);
await state.toggleColumns();
state.outside({composedPath:()=>[]});
assert.equal(panel.$capture_state().columnMenuOpen,false);
panel.$destroy();workspace.dispose();
`));

test('Extract dispatches only selected columns and closes the popover without changing its scope', () => runSvelteTest(fixture + String.raw`
const format={schemaVersion:1,id:'ipv4',name:'IPv4',pattern:'[0-9.]+'};
let request=null;
panel.$on('extract',event=>request=event.detail.request);
panel.$set({selectedColumns:['second'],scope:'all'});
panel.$inject_state({columnMenuOpen:true});
await tick();
panel.$capture_state().run(format);
assert.deepEqual(request.columns,['second']);
assert.equal(request.scope,'all');
assert.equal(request.condition,null);
assert.equal(request.search,'');
assert.equal(panel.$capture_state().columnMenuOpen,false);
panel.$set({pending:{requestId:'pending'}});
await tick();
request=null;
panel.$capture_state().run(format);
assert.equal(request,null,'pending extraction prevents another scan');
panel.$destroy();workspace.dispose();
`));

test('only current results follow the displayed sort and wait for pending annotations', () => runSvelteTest(fixture + String.raw`
const requests=[];
panel.$on('extract',event=>requests.push(event.detail.request));
workspace.currentProjectId.set('source');
workspace.sortKey.set('first');
workspace.sortDirection.set('desc');
workspace.resultToken.set('displayed');
panel.$capture_state().run({});
assert.equal(requests[0].expectedResultToken,'displayed');
assert.equal(requests[0].sortKey,'first');
assert.equal(requests[0].sortDirection,'desc');
const {queueAnnotationWrite}=await import('./src/lib/annotations/annotationWrites.ts');
workspace.appliedFilters.update(f=>({...f,flagFilter:'critical'}));
let release;
const saved=new Promise(resolve=>release=resolve);
const write=queueAnnotationWrite('source',()=>saved);
await tick();
panel.$capture_state().run({});
assert.equal(requests.length,1);
panel.$set({scope:'all'});
await tick();
panel.$capture_state().run({});
assert.equal(requests.length,2);
assert.equal(requests[1].expectedResultToken,undefined);
assert.equal(requests[1].sortKey,undefined);
release();
await write;
panel.$destroy();workspace.dispose();
`));

test('filtered extraction keeps its selected columns during a datetime format refresh', () => runSvelteTest(fixture + String.raw`
const format={schemaVersion:1,id:'ipv4',name:'IPv4',pattern:'[0-9.]+'};
const requests=[];
panel.$on('extract',event=>requests.push(event.detail.request));
panel.$set({selectedColumns:['second'],scope:'filtered'});
workspace.projectDetail.update(detail=>({...detail,
 project:{meta:{...detail.project.meta,datetime_formats:{first:'%d/%m/%Y'}}}}));
workspace.queryCountKnown.set(false);
await tick();
panel.$capture_state().run(format);
assert.deepEqual(requests,[],'filtered extraction waits for the refreshed query');
const condition={column:'first',op:'ge',values:['2026-11-19T00:00:00Z'],negated:false};
workspace.appliedFilters.update(filters=>({...filters,condition}));
workspace.queryCountKnown.set(true);
await tick();
panel.$capture_state().run(format);
assert.deepEqual(requests.map(({columns,scope,condition})=>({columns,scope,condition})),[
 {columns:['second'],scope:'filtered',condition},
]);
panel.$destroy();workspace.dispose();
`));
