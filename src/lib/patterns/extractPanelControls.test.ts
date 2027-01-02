import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const fixture = String.raw`
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController(undefined, undefined, undefined, id => 'source.csv [' + id + ']');
workspace.projectDetail.set({project:{meta:{id:'source',name:'source',source_file_name:'source.csv',total_records:4}},
 columns:['first','second'],column_kinds:{},column_max_chars:{},
 iocs:[]});
workspace.hiddenColumns.set(new Set(['second']));
workspace.appliedResultStatus.set('ready');
globalThis.__workspace=workspace;
globalThis.innerHeight=900;
const Extract=await compileHeadless('patterns/ExtractPanel');
const panel=await mountHeadless(Extract);
`;

test('Extract includes hidden data by default and keeps selections in source order', () => runSvelteTest(fixture + String.raw`
const Picker=await compileHeadless('filters/ColumnPicker');
const {selected,selection}=panel.$capture_state();
assert.deepEqual(selected,['first','second']);
const picker=await mountHeadless(Picker,{columns:selected,labels:new Map(),selection,compact:true});
picker.$on('change',({detail})=>panel.$set({selectedColumns:[...detail]}));
picker.$capture_state().toggleColumn('first');
await tick();
assert.deepEqual(panel.$capture_state().selected,['second']);
panel.$set({selectedColumns:['second','first']});
await tick();
assert.deepEqual(panel.$capture_state().selected,['first','second']);
picker.$destroy();panel.$destroy();workspace.dispose();
`));

test('Extract filters selected columns once across the whole expression without creating a tab', () => runSvelteTest(fixture + String.raw`
const {get}=await import('svelte/store');
const format={id:'ipv4',name:'IPv4',pattern:'[0-9.]+'};
workspace.filterByValue('first','A');
workspace.filterByValue('first','B');
workspace.conditionTree.update(root=>({...root,kind:'or'}));
const before=get(workspace.conditionPayload);
panel.$on('extract',()=>assert.fail('filtering opened a tab'));
panel.$set({selectedColumns:['second'],scope:'all'});
await tick();
panel.$capture_state().filter(format);
panel.$capture_state().filter(format);
assert.deepEqual(get(workspace.conditionPayload),{kind:'and',children:[
  before,{columns:['second'],format,negated:false},
]});
panel.$set({selectedColumns:[]});
await tick();
panel.$capture_state().filter({...format,pattern:'other'});
assert.equal(get(workspace.conditionTree).children.length,2);
panel.$destroy();workspace.dispose();
`));

test('Extract dispatches only selected columns and closes the popover without changing its scope', () => runSvelteTest(fixture + String.raw`
const format={id:'ipv4',name:'IPv4',pattern:'[0-9.]+'};
let request=null;
panel.$on('extract',event=>{
  assert.equal(event.detail.sourceName, 'source.csv [source]');
  request=event.detail.request;
});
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
const format={id:'ipv4',name:'IPv4',pattern:'[0-9.]+'};
const requests=[];
panel.$on('extract',event=>requests.push(event.detail.request));
panel.$set({selectedColumns:['second'],scope:'filtered'});
workspace.projectDetail.update(detail=>({...detail,
 project:{meta:{...detail.project.meta,datetime_formats:{first:'%d/%m/%Y'}}}}));
workspace.appliedResultStatus.set('pending');
await tick();
panel.$capture_state().run(format);
assert.deepEqual(requests,[],'filtered extraction waits for the refreshed query');
const condition={column:'first',op:'ge',values:['2026-11-19T00:00:00Z'],negated:false};
workspace.appliedFilters.update(filters=>({...filters,condition}));
workspace.appliedResultStatus.set('ready');
await tick();
panel.$capture_state().run(format);
assert.deepEqual(requests.map(({columns,scope,condition})=>({columns,scope,condition})),[
 {columns:['second'],scope:'filtered',condition},
]);
panel.$destroy();workspace.dispose();
`));
