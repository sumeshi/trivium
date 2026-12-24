import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('search controls name the current scope and return focus after removing pattern chips', () => runSvelteTest(String.raw`
globalThis.window={dispatchEvent(){}};
globalThis.document={dispatchEvent(){},removeEventListener(){},activeElement:null};
const {get}=await import('svelte/store');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();globalThis.__workspace=workspace;
workspace.projectDetail.set({project:{meta:{id:'case',columns:[
 {id:'c1',label:'Host',source:'host',order:0},{id:'c2',label:'Path',source:'path',order:1},
]}},columns:['c1','c2'],column_kinds:{},column_max_chars:{},iocs:[]});
workspace.searchColumns.set([]);
const Search=await compileHeadless('filters/SearchControls');
const search=await mountHeadless(Search);
const state=()=>search.$capture_state();
assert.equal(state().scopeTriggerLabel,'Choose search columns: All columns');
workspace.searchColumns.set(['c2']);await tick();
assert.equal(state().scopeTriggerLabel,'Choose search columns: Path');
workspace.searchColumns.set(['c1','c2']);await tick();
assert.equal(state().scopeTriggerLabel,'Choose search columns: 2 columns');
workspace.addPatternSnippet({schemaVersion:1,id:'a',name:'Pattern A',pattern:'alpha'});
workspace.addPatternSnippet({schemaVersion:1,id:'b',name:'Pattern B',pattern:'beta'});
await tick();
const ids=get(workspace.patternSnippets).map(snippet=>snippet.id);
assert.equal(ids.length,2);
let currentButtons=[];
let active=null;
const button=label=>({label,focus(){active=this;},contains:()=>false});
const removeA=button('remove-a');
const removeB=button('remove-b');
const removeD=button('remove-d');
const input=button('input');
const other=button('other');
search.$inject_state({
 searchToolsEl:{
  contains:()=>false,getBoundingClientRect:()=>({top:0,bottom:0,right:0,height:0}),closest:()=>null,
  querySelectorAll:selector=>{assert.equal(selector,'.pattern-chip button');return currentButtons;},
 },
 searchInput:input,
});
const settle=async()=>{await tick();await Promise.resolve();await tick();};
currentButtons=[removeA,removeB];document.activeElement=removeA;
state().removePatternChip(ids[0],{currentTarget:removeA});
currentButtons=[removeB];
await settle();
assert.equal(active,removeB,'removing the first chip focuses the next chip');
assert.equal(get(workspace.patternSnippets).length,1);
document.activeElement=other;
state().removePatternChip(ids[1],{currentTarget:removeB});
currentButtons=[];
await settle();
assert.equal(active,removeB,'a removal that did not own focus leaves focus alone');
assert.equal(document.activeElement,other);
assert.equal(get(workspace.patternSnippets).length,0);
workspace.addPatternSnippet({schemaVersion:1,id:'d',name:'Pattern D',pattern:'delta'});
await tick();
const onlyId=get(workspace.patternSnippets)[0].id;
document.activeElement=removeD;
state().removePatternChip(onlyId,{currentTarget:removeD});
await settle();
assert.equal(active,input,'removing the last chip returns focus to search');
search.$destroy();workspace.dispose();
`));
