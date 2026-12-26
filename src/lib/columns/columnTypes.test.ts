import assert from 'node:assert/strict';
import { test } from 'node:test';
import { columnKindLabel } from './columnTypes.ts';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('column kinds distinguish inferred types and missing metadata', () => {
  const kinds = ['string', 'int', 'float', 'datetime', 'null', undefined] as const;
  assert.deepEqual(kinds.map(columnKindLabel), ['Text', 'Int', 'Float', 'Datetime', 'Null', 'Unknown']);
});

test('only inferred datetime columns expose ISO and fixed offsets', () => runSvelteTest(String.raw`
const {readFile}=await import('node:fs/promises');
const {dirname,extname,resolve}=await import('node:path');
const {pathToFileURL}=await import('node:url');
const {compile}=await import('svelte/compiler');
const {render}=await import('svelte/server');
const filename=resolve('src/lib/components/table/ColumnContextMenu.svelte');
const source=await readFile(filename,'utf8');
let code=compile(source,{filename,generate:'server',css:'external'}).js.code;
code=code.replace(/((?:^|\n)import(?:\s+[^;]+?\s+from)?\s*)(['"])([^'"]+)\2/g,(_all,prefix,_quote,specifier)=>{
 const url=specifier==='svelte'?new URL('./src/index-server.js',import.meta.resolve('svelte/package.json')).href
  :specifier.startsWith('.')?pathToFileURL(resolve(dirname(filename),specifier+(extname(specifier)?'':'.ts'))).href:import.meta.resolve(specifier);
 return prefix+JSON.stringify(url);
});
const {default:RenderedMenu}=await import('data:text/javascript;base64,'+Buffer.from(code).toString('base64'));
const Menu=await compileHeadless('table/ColumnContextMenu');
const props={columnId:'c1',label:'Evidence',x:0,y:0};
for(const kind of ['string','int','float','null',undefined,'datetime']){
 for(const displayFormat of ['original','iso','+05:30','base64']){
  const html=render(RenderedMenu,{props:{...props,columnKind:kind,displayFormat}}).body;
  const labels={string:'Text',int:'Int',float:'Float',datetime:'Datetime',null:'Null',unknown:'Unknown'};
  const kindLabel=labels[kind??'unknown'];
  assert.match(html,/class="column-menu-name[^\"]*">Evidence<\/span>/);
  const typeMarkup=html.match(/class="column-menu-type[^\"]*"[^>]*data-column-kind="([^\"]+)"[^>]*>([^<]*)</);
  assert.deepEqual(typeMarkup?.slice(1),[kind??'unknown','['+kindLabel+']']);
  assert.equal(html.includes('Show ISO datetime'),kind==='datetime'&&displayFormat==='original',kind);
  assert.equal(html.includes('Show original values'),(kind==='datetime'&&displayFormat!=='original')||displayFormat==='base64',kind);
  assert.equal(html.includes('UTC offset…'),kind==='datetime',kind);
  assert.match(html,/aria-haspopup="dialog"[^>]*>Parse date\/time…<\/button>/,kind);
  const menu=await mountHeadless(Menu,{...props,columnKind:kind,displayFormat});
  const events=[];menu.$on('format',event=>events.push(event.detail));
  const actions=menu.$capture_state();
  actions.toggleDisplayFormat();
  actions.chooseOffset('-03:30');
  assert.deepEqual(events,kind==='datetime' ? [
    {columnId:'c1',format:displayFormat==='original'?'iso':'original'},
    {columnId:'c1',format:'-03:30'},
  ] : displayFormat==='base64' ? [{columnId:'c1',format:'original'}] : [],kind);
  menu.$destroy();
 }
}
// A menu left open while metadata changes must not retain an old format action.
const menu=await mountHeadless(Menu,{...props,columnKind:'datetime',displayFormat:'iso'});
const events=[];menu.$on('format',event=>events.push(event.detail));
menu.$set({columnKind:'string'});await tick();
menu.$capture_state().toggleDisplayFormat();assert.deepEqual(events,[]);
menu.$set({columnKind:'datetime'});await tick();
menu.$capture_state().toggleDisplayFormat();assert.deepEqual(events,[{columnId:'c1',format:'original'}]);
menu.$destroy();
`));

test('restored ISO preferences only format inferred datetime cells without changing saved state', () => runSvelteTest(String.raw`
const {readFile}=await import('node:fs/promises');
const {dirname,extname,resolve}=await import('node:path');
const {pathToFileURL}=await import('node:url');
const {get}=await import('svelte/store');
const {compile}=await import('svelte/compiler');
const {render}=await import('svelte/server');
const {createWorkspaceState}=await import('./src/lib/workspace/state.ts');
const workspace=globalThis.__workspace=createWorkspaceState();
workspace.columnFormatPreferences.set({c1:'iso'});
const filename=resolve('src/lib/components/table/TableRow.svelte');
let source=await readFile(filename,'utf8');
source=source.replace(/import \{ useWorkspace \} from [^;]+;/,'const useWorkspace=()=>globalThis.__workspace;')
 .replace(/import RowTagsMenu from [^;]+;/,'const RowTagsMenu=null;');
let code=compile(source,{filename,generate:'server',css:'external'}).js.code;
code=code.replace(/((?:^|\n)import(?:\s+[^;]+?\s+from)?\s*)(['"])([^'"]+)\2/g,(_all,prefix,_quote,specifier)=>{
 const url=specifier==='svelte'?new URL('./src/index-server.js',import.meta.resolve('svelte/package.json')).href
  :specifier.startsWith('.')?pathToFileURL(resolve(dirname(filename),specifier+(extname(specifier)?'':'.ts'))).href:import.meta.resolve(specifier);
 return prefix+JSON.stringify(url);
});
const {default:Row}=await import('data:text/javascript;base64,'+Buffer.from(code).toString('base64'));
const {normalizeRow}=await import('./src/lib/table/state.ts');
const raw='2026-11-19T09:00:00.123456789+09:00';
const row=normalizeRow({row_index:0,cells:{c1:{kind:'string',text:raw,truncated:false,datetime_nanos:'1795046400123456789'}},
 flag:'',memo:'',tags:[],bookmarked:false});
const props={row,position:0,projectId:'case',columns:[{id:'c1',index:0,frozen:false}],columnCount:1,gridTemplate:'',
 frozenPan:0,lastFrozen:null,focusColumn(){},openCellMenu(){},columnTab(){}};
const text=html=>html.match(/class="cell-text">([\s\S]*?)<\/span>/)?.[1].replace(/<!--[\s\S]*?-->/g,'').trim();
for(const kind of ['string','int','float','null',undefined,'datetime']){
 workspace.projectDetail.set({column_kinds:kind?{c1:kind}:{}});
 const html=render(Row,{props}).body;
 assert.equal(text(html),kind==='datetime'?'2026-11-19T00:00:00.123456789Z':raw,kind);
 assert.deepEqual(get(workspace.columnFormatPreferences),{c1:'iso'},'unsupported saved presentation stays untouched');
 assert.equal(row.cells.c1.text,raw,'source evidence is never reformatted');
}
workspace.columnFormatPreferences.set({});
assert.equal(text(render(Row,{props}).body),raw,'original display remains original');
workspace.columnFormatPreferences.set({c1:'-03:30'});
assert.equal(text(render(Row,{props}).body),'2026-11-18T20:30:00.123456789-03:30');
workspace.projectDetail.set({column_kinds:{c1:'string'}});
workspace.columnFormatPreferences.set({c1:'percent'});
const encoded=normalizeRow({...row,cells:{c1:{kind:'string',text:'a%20b',truncated:false}}});
assert.equal(text(render(Row,{props:{...props,row:encoded}}).body),'a b');
assert.equal(encoded.displayCache.c1,'a%20b');
assert.equal(encoded.cells.c1.text,'a%20b');
workspace.dispose();
`));
