import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('table row flag helpers and sort header labels describe their current state', () => runSvelteTest(String.raw`
globalThis.document={dispatchEvent:()=>true,activeElement:null,documentElement:{style:{setProperty(){}}}};
globalThis.HTMLElement=class {};
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=createWorkspaceController();globalThis.__workspace=workspace;
workspace.projectDetail.set({project:{meta:{id:'case',total_records:1,columns:[
 {id:'c1',label:'Time',source:'time',order:0},{id:'c2',label:'Message',source:'message',order:1},
]}},columns:['c1','c2'],column_kinds:{c1:'datetime'},column_max_chars:{},iocs:[]});
workspace.currentProjectId.set('case');
workspace.totalRows.set(1);workspace.totalFilteredRows.set(1);workspace.queryCountKnown.set(true);
workspace.columnFormats.set({c1:'+09:00'});
const Row=await compileHeadless('table/TableRow');
const row=await mountHeadless(Row,{
 projectId:'case',position:0,gridTemplate:'',frozenPan:0,lastFrozen:null,columns:[],columnCount:0,
 focusColumn(){},openCellMenu(){},columnTab(){},
 row:{row_index:0,flag:'critical',memo:'',tags:[],bookmarked:false,cells:{},displayCache:{}},
});
let state=row.$capture_state();
assert.equal(state.flagSelected('critical'),true);
assert.equal(state.flagSelected('safe'),false);
row.$set({row:{row_index:0,flag:'safe',memo:'',tags:[],bookmarked:false,cells:{},displayCache:{}}});await tick();
state=row.$capture_state();
assert.equal(state.flagSelected('safe'),true);
assert.equal(state.flagSelected('critical'),false);
row.$set({row:null});await tick();
assert.equal(row.$capture_state().flagSelected('safe'),false);
row.$destroy();

const Table=await compileHeadless('table/DataTable');
const table=await mountHeadless(Table,{saveDateTimeFormat:async()=>{}});await tick();
state=table.$capture_state();
assert.equal(state.columnSortLabel('Message',undefined,undefined),'Message');
assert.equal(state.columnSortLabel('Message',undefined,'asc'),'Message, sorted ascending');
assert.equal(state.columnSortLabel('Message',undefined,'desc'),'Message, sorted descending');
assert.equal(state.columnSortLabel('Time','+09:00','desc'),'Time (UTC+09:00), sorted descending');
table.$destroy();workspace.dispose();
`));
test('rendered table rows expose selected flag state through aria-pressed', () => runSvelteTest(String.raw`
const {readFile}=await import('node:fs/promises');
const {dirname,extname,resolve}=await import('node:path');
const {pathToFileURL}=await import('node:url');
globalThis.__workspace={columnFormats:writable({}),search:writable(''),
  setFlag(){},editMemo(){},openCell(){},handleCellKeydown(){},toggleRowSelection(){},addTagFilter(){}};
const filename=resolve('src/lib/components/table/TableRow.svelte');
let source=await readFile(filename,'utf8');
source=source.replace(/import \{ useWorkspace \} from [^;]+;/,'const useWorkspace=()=>globalThis.__workspace;')
 .replace(/import RowTagsMenu from [^;]+;/,'const RowTagsMenu=null;');
const {compile}=await import('svelte/compiler');
const {render}=await import('svelte/server');
let code=compile(source,{filename,generate:'server',css:'external'}).js.code;
code=code.replace(/((?:^|\n)import(?:\s+[^;]+?\s+from)?\s*)(['"])([^'"]+)\2/g,(_all,prefix,_quote,specifier)=>{
 const url=specifier==='svelte'?new URL('./src/index-server.js',import.meta.resolve('svelte/package.json')).href
  :specifier.startsWith('.')?pathToFileURL(resolve(dirname(filename),specifier+(extname(specifier)?'':'.ts'))).href:import.meta.resolve(specifier);
 return prefix+JSON.stringify(url);
});
const {default:Row}=await import('data:text/javascript;base64,'+Buffer.from(code).toString('base64'));
const props={position:0,projectId:'case',columns:[{id:'c1',index:0,frozen:false}],columnCount:1,
  gridTemplate:'',frozenPan:0,lastFrozen:null,focusColumn(){},openCellMenu(){},columnTab(){}};
for(const [flag,selected] of [['critical','Critical'],['safe','Safe']]){
 const row={row_index:0,flag,memo:'',tags:[],bookmarked:false,cells:{},displayCache:{}};
 const html=render(Row,{props:{...props,row}}).body;
 for(const label of ['Safe','Suspicious','Critical']){
  const button=html.match(new RegExp('<button[^>]*aria-label="'+label+'"[^>]*>'))?.[0];
  assert.ok(button,label+' flag button must render');
  assert.ok(button.includes('aria-pressed="'+(label===selected)+'"'),
    label+' must expose aria-pressed for flag '+flag+': '+button);
 }
}
`));
