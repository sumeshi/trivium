import assert from "node:assert/strict";
import { test } from "node:test";
import { get, writable } from "svelte/store";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { createConditionState, presetCondition } from "../stores/condition.ts";
import type { EditorGroup } from "../stores/condition.ts";
import { emptyHistory, pushApplied, goBack } from "../workspace/viewState.ts";
import { restoreView } from "../workspace/viewStateMapping.ts";
import { describeCondition, clearFilterInputs } from "../filters/appliedFilterSummary.ts";
import type { FormatDefinition } from "./formats.ts";
import { isFormatDefinition, parseFormatDefinition, sameFormatDefinition } from "./formats.ts";
import { createWorkspaceController } from "../workspace/controller.ts";
import type { LoadProjectResponse } from "../types.ts";

const ipv4: FormatDefinition = { id: "ipv4", name: "IPv4", pattern: "(?P<value>[0-9]+(?:\\.[0-9]+){3})", valueGroup: "value" };

test("clean pattern file operations retain the owning popover and tab through the picker and transfer", () => runSvelteTest(String.raw`
import { mockIPC, clearMocks } from '@tauri-apps/api/mocks';
import { createBackend } from './src/lib/backend.ts';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
globalThis.window={innerWidth:800,innerHeight:600};
globalThis.document={dispatchEvent(){},removeEventListener(){}};
const workspace=createWorkspaceController();globalThis.__workspace=workspace;
workspace.backend.set(createBackend());
const Picker=await compileHeadless('patterns/PatternPicker');
const Search=await compileHeadless('filters/SearchControls');
const Filters=await compileHeadless('filters/FilterControls');
const pattern=await mountHeadless(Picker);
const search=await mountHeadless(Search);
const filters=await mountHeadless(Filters);
search.$inject_state({patternPicker:pattern,searchToolsEl:{
 getBoundingClientRect:()=>({top:70,bottom:106,right:620,height:36}),closest:()=>null,
}});
filters.$inject_state({searchControls:search});
const definition={id:'audit-pattern',name:'Audit pattern',pattern:'[0-9]+'};
for (const [operation,chooser,transfer] of [
 ['exportPattern','choose_save_destination','export_definition_file'],
 ['importPattern','choose_import_files','read_import_text'],
]) {
 let choose, enteredPicker, finishTransfer, enteredTransfer;
 const pickerStarted=new Promise(resolve=>{enteredPicker=resolve;});
 const transferStarted=new Promise(resolve=>{enteredTransfer=resolve;});
 mockIPC((command,args)=>{
  if(command===chooser)return new Promise(resolve=>{choose=resolve;enteredPicker();});
  assert.equal(command,transfer);
  assert.equal(operation==='exportPattern'?args.destination:args.path,'/selected/pattern.json');
  if(operation==='exportPattern')assert.deepEqual(JSON.parse(args.contents),definition);
  return new Promise(resolve=>{finishTransfer=resolve;enteredTransfer();});
 });
 search.$inject_state({popover:'patterns'});
 assert.equal(filters.blocksToolNavigation(),false);
 const actions=pattern.$capture_state();
 const running=operation==='exportPattern'?actions.exportPattern(definition, {currentTarget:null}):actions.importPattern({currentTarget:null});
 await pickerStarted;
 assert.equal(pattern.$capture_state().dirty,false,'a clean picker still owns this tab');
 assert.equal(filters.blocksToolNavigation(),true);
 assert.equal(filters.$capture_state().selectTool('groups'),false);
 choose('/selected/pattern.json');await transferStarted;
 assert.equal(filters.blocksToolNavigation(),true);
 search.$capture_state().outside({composedPath:()=>[]});
 assert.equal(search.$capture_state().popover,'patterns','an outside click cannot unmount the accepted file operation');
 assert.equal(search.dismissPopover(),true,'Escape is consumed by the Patterns popover');
 search.$capture_state().openSearchPopover('scope');
 assert.equal(search.$capture_state().popover,'patterns');
 finishTransfer(operation==='importPattern'?JSON.stringify(definition):undefined);
 await running;
 assert.equal(filters.blocksToolNavigation(),false);
 if(operation==='importPattern')assert.deepEqual(JSON.parse(pattern.$capture_state().json),definition);
 search.close();
 assert.equal(search.$capture_state().popover,null,'the completed popover can close again');
}
pattern.$destroy();search.$destroy();filters.$destroy();workspace.dispose();clearMocks();
`));

test("normal close waits for an accepted Pattern save and protects a rejected draft", () => runSvelteTest(String.raw`
import { get } from 'svelte/store';
import { mockIPC, clearMocks } from '@tauri-apps/api/mocks';
import { createAppClose } from './src/lib/workspace/appClose.ts';
import { createBackend } from './src/lib/backend.ts';
import { flushAllSaves, reopenSaveAdmission, sealSaveAdmission } from './src/lib/workspace/saveDrain.ts';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
globalThis.window={};
const Picker=await compileHeadless('patterns/PatternPicker');
const Search=await compileHeadless('filters/SearchControls');
for(const valid of [true,false]){
 reopenSaveAdmission();
 let release,started,finished=0;
 const nativeEntered=new Promise(resolve=>{started=resolve;});
 const nativeReply=new Promise(resolve=>{release=resolve;});
 mockIPC(async(command,args)=>{
  if(command==='list_formats')return {entries:[],warnings:[]};
  assert.equal(command,'save_format');
  started();
  await nativeReply;
  if(!valid)throw {rejection:'Invalid expression.'};
  return {definition:args.payload.definition,builtin:false};
 });
 const workspace=createWorkspaceController();globalThis.__workspace=workspace;
 workspace.backend.set(createBackend());
 const pattern=await mountHeadless(Picker),search=await mountHeadless(Search);
 search.$inject_state({patternPicker:pattern});
 pattern.$inject_state({editing:'new',name:'Pending close',pattern:valid?'alpha':'['});
 await tick();
 const unsavedDraft=()=>{
  search.$inject_state({patternDirty:pattern.$capture_state().dirty});
  return search.hasUnsavedPattern()?'Save or cancel your pattern.':null;
 };
 const close=createAppClose({
  unsavedDraft,notifyDraft:()=>{},freeze:()=>{},drain:flushAllSaves,
  flushActive:async()=>{await tick();const draft=unsavedDraft();if(draft)throw new Error(draft);},
  seal:sealSaveAdmission,finish:async()=>{finished++;},
  cancelNative:async()=>{},resume:reopenSaveAdmission,
 });
 assert.equal(unsavedDraft(),'Save or cancel your pattern.');
 const saving=pattern.$capture_state().storePattern({currentTarget:null});
 await nativeEntered;
 const closing=close.request();
 try{
  assert.equal(get(close.state).phase,'waiting');
  assert.equal(search.blocksPatternNavigation(),true);
  assert.equal(finished,0);
 }finally{
  release();
  await Promise.all([saving,closing]);
 }
 assert.equal(finished,Number(valid));
 if(!valid){
  assert.equal(get(close.state).message,'Save or cancel your pattern.');
  assert.equal(pattern.$capture_state().error,'Invalid expression.');
  assert.equal(pattern.$capture_state().pattern,'[');
 }
 close.dispose();pattern.$destroy();search.$destroy();workspace.dispose();clearMocks();
}
`));

test("pattern deletion confirms by name and returns focus to the next pattern or New", () => runSvelteTest(String.raw`
globalThis.window={};
globalThis.document={body:{},activeElement:null,dispatchEvent(){},removeEventListener(){}};
globalThis.CSS={escape:id=>id};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {get}=await import('svelte/store');
const {createBackend}=await import('./src/lib/backend.ts');
const {formats}=await import('./src/lib/patterns/patternCatalog.ts');
const alpha={id:'alpha',name:'Alpha rule',pattern:'alpha'};
const beta={id:'beta',name:'Beta rule',pattern:'beta'};
let confirmReply='Delete pattern';
const messages=[],deleted=[];
mockIPC((command,args)=>{
 if(command==='list_formats')return {entries:[{definition:alpha,builtin:false},{definition:beta,builtin:false}],warnings:[]};
 if(command==='plugin:dialog|message'){messages.push(args);return confirmReply;}
 if(command==='delete_format'){deleted.push(args.payload.expected.id);return;}
 throw Error('Unexpected IPC '+command);
});
globalThis.__workspace={backend:writable(createBackend())};
const Picker=await compileHeadless('patterns/PatternPicker');
const picker=await mountHeadless(Picker);
await picker.$capture_state().reload();await tick();
const focused=[];
let restored=0;
const source={isConnected:true,focus(){restored++;}};
const nextEdit={isConnected:true,focus(){focused.push('next');}};
const newButton={isConnected:true,focus(){focused.push('new');}};
picker.$inject_state({
 newPatternButton:newButton,
 pickerEl:{querySelector(selector){
  if(selector==='[data-edit-pattern="beta"]')return nextEdit;
  return null;
 }},
});
function formatsEntry(id){return get(formats).find(entry=>entry.definition.id===id);}
document.activeElement=source;
confirmReply='Cancel';
await picker.$capture_state().remove(formatsEntry('alpha'),{currentTarget:source});
assert.deepEqual(deleted,[],'cancel must not delete the pattern');
assert.deepEqual(focused,[]);
assert.equal(restored,1,'cancelling deletion restores the delete trigger');
const cancelling=picker.$capture_state().remove(formatsEntry('alpha'),{currentTarget:source});
document.activeElement={};
await cancelling;
assert.equal(restored,1,'a newer focus owner keeps focus');
document.activeElement=source;
assert.equal(get(formats).length,2);
assert.match(JSON.stringify(messages[0]),/Alpha rule/);
confirmReply='Delete pattern';
await picker.$capture_state().remove(formatsEntry('alpha'),{currentTarget:source});
assert.deepEqual(deleted,['alpha']);
assert.deepEqual(get(formats).map(entry=>entry.definition.id),['beta']);
assert.deepEqual(focused,['next']);
await tick();
await picker.$capture_state().remove(formatsEntry('beta'),{currentTarget:source});
assert.deepEqual(deleted,['alpha','beta']);
assert.deepEqual(focused,['next','new']);
picker.$destroy();clearMocks();
`));

test("pattern import and save hand off focus only when their button owned it", () => runSvelteTest(String.raw`
import { mockIPC, clearMocks } from '@tauri-apps/api/mocks';
import { createBackend } from './src/lib/backend.ts';
globalThis.window={};
const body={};
globalThis.document={body,activeElement:body};
globalThis.CSS={escape:id=>id};
const control=()=>({isConnected:true,focus(){document.activeElement=this;}});
const importButton=control(), saveButton=control(), editor=control(), editButton=control(), other=control();
const definition={id:'imported-pattern',name:'Imported pattern',pattern:'[0-9]+'};
let started, resolveCall, rejectCall;
mockIPC((command,args)=>{
 if(command==='read_import_text')return JSON.stringify(definition);
 if(command==='list_formats')return {entries:[],warnings:[]};
 assert.ok(command==='choose_import_files'||command==='save_format');
 return new Promise((resolve,reject)=>{
  resolveCall=value=>resolve(command==='save_format'?{definition:args.payload.definition,builtin:false}:value);
  rejectCall=reject;
  started();
 });
});
globalThis.__workspace={backend:writable(createBackend())};
const panel=await mountHeadless(await compileHeadless('patterns/PatternPicker'));
panel.$inject_state({definitionEditor:editor,pickerEl:{querySelector(selector){
 assert.equal(selector,'[data-edit-pattern="imported-pattern"]');return editButton;
}}});
const actions=panel.$capture_state();
for(const [path,destination] of [[null,importButton],[null,other],['/chosen/pattern.json',editor]]){
 importButton.focus();
 const entered=new Promise(resolve=>{started=resolve;});
 const running=actions.importPattern({currentTarget:importButton});
 await entered;
 document.activeElement=body;
 if(destination===other)other.focus();
 resolveCall(path);
 await running;
 assert.equal(document.activeElement,destination);
}
for(const success of [false,true]){
 saveButton.focus();
 const entered=new Promise(resolve=>{started=resolve;});
 const running=actions.storePattern({currentTarget:saveButton});
 await entered;
 document.activeElement=body;
 if(success)resolveCall();else rejectCall({rejection:'Invalid expression.'});
 await running;
 assert.equal(document.activeElement,success?editButton:saveButton);
 assert.equal(panel.$capture_state().editing,success?null:'json');
}
panel.$destroy();clearMocks();
`));
const email: FormatDefinition = { id: "email", name: "Email", pattern: "[a-z]+@[a-z]+" };
const ordinary = { column: "host", op: "eq" as const, values: ["WS01"], negated: false };

test("pattern identity and saved snapshots include their optional validation", () => {
  const checked: FormatDefinition = { ...ipv4, validation: "ipv4-cidr" };
  assert.ok(!sameFormatDefinition(checked, ipv4));
  assert.deepEqual(parseFormatDefinition(JSON.parse(JSON.stringify(checked))), checked);
  assert.ok(sameFormatDefinition(checked, { validation: "ipv4-cidr", ...ipv4 }));
  assert.throws(() => parseFormatDefinition({ ...ipv4, validation: "execute-code" }), /Invalid pattern/);
  const { state } = fixture();
  state.addPatternSnippet(ipv4);
  state.addPatternSnippet(checked);
  assert.equal(get(state.patternSnippets).length, 2);
  const tree = get(state.conditionTree);
  const saved = restoreView(JSON.parse(JSON.stringify({ condition: tree, search: "", searchColumns: [],
    flagFilter: "all", bookmarkedOnly: false, sortKey: null, sortDirection: "asc", hiddenColumns: [], columnWidths: {}, logicalRow: 0 })), ["host", "command", "hidden"]);
  assert.ok(saved);
  assert.deepEqual(saved.condition.snippets, tree.snippets);
});

function fixture() {
  const columns = writable<readonly string[]>(["host", "command", "hidden"]);
  const selected = writable<readonly string[]>([]);
  return { columns, selected, state: createConditionState({ columns, searchColumns: selected }) };
}

test("search patterns use one frozen cellwise format predicate per chip and follow Search in", () => {
  const { state, selected, columns } = fixture();
  const original: EditorGroup = presetCondition({ kind: "or", children: [ordinary,
    { ...ordinary, column: "command", values: ["start"] }] })!;
  state.conditionTree.set(original);
  let updates = 0;
  const unsubscribe = state.conditionPayload.subscribe(() => updates++);
  selected.set(["host"]);
  selected.set([]);
  assert.equal(updates, 1, "Search in has no effect on rules without pattern chips");
  state.addPatternSnippet(ipv4);
  state.addPatternSnippet(email);
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
    { kind: "or", children: [ordinary, { ...ordinary, column: "command", values: ["start"] }] },
    { columns: ["host", "command", "hidden"], format: ipv4, negated: false },
    { columns: ["host", "command", "hidden"], format: email, negated: false },
  ] });
  selected.set(["command", "hidden"]);
  const result = get(state.conditionPayload)!;
  assert.ok("children" in result);
  assert.deepEqual(result.children.slice(1).map(node => (node as unknown as { columns: string[] }).columns),
    [["command", "hidden"], ["command", "hidden"]]);
  // Presentation does not define scope; only actual source columns do.
  columns.set(["host", "command", "hidden", "new"]);
  selected.set([]);
  const all = get(state.conditionPayload)!;
  assert.ok("children" in all);
  assert.deepEqual((all.children[1] as unknown as { columns: string[] }).columns, ["host", "command", "hidden", "new"]);
  unsubscribe();
});

test("snapshot mutation, duplicate selection and removing one pattern preserve the original rules", () => {
  const { state } = fixture();
  state.conditionTree.set(presetCondition(ordinary)!);
  const input = structuredClone(ipv4);
  state.addPatternSnippet(input);
  input.pattern = "changed";
  state.addPatternSnippet({ valueGroup: ipv4.valueGroup, pattern: ipv4.pattern, name: ipv4.name,
    id: ipv4.id });
  assert.equal(get(state.patternSnippets).length, 1, "JSON field order must not duplicate a restored chip");
  assert.equal(get(state.patternSnippets)[0].format.pattern, ipv4.pattern);
  state.addPatternSnippet(email);
  state.removePatternSnippet(get(state.patternSnippets)[0].id);
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [ordinary,
    { columns: ["host", "command", "hidden"], format: email, negated: false }] });
  state.removePatternSnippet(get(state.patternSnippets)[0].id);
  assert.deepEqual(get(state.conditionPayload), ordinary);
});

test("drilldowns wrap an OR tree once and keep chips at the root instead of duplicating them", () => {
  const { state } = fixture();
  state.conditionTree.set(presetCondition({ kind: "or", children: [ordinary,
    { ...ordinary, column: "command" }] })!);
  state.addPatternSnippet(ipv4);
  const snippet = structuredClone(get(state.patternSnippets)[0]);
  state.filterByValue("host", "WS01");
  state.filterByValue("command", "TOKEN");
  const tree = get(state.conditionTree);
  assert.deepEqual(tree.snippets, [snippet]);
  assert.equal(tree.children[0].type, "group");
  assert.equal((tree.children[0] as EditorGroup).snippets, undefined);
  const payload = get(state.conditionPayload)!;
  assert.equal("kind" in payload && payload.kind, "and");
  assert.equal(tree.children.length, 3);
  assert.ok("children" in payload);
  assert.equal(payload.children.length, 2);
  assert.deepEqual(payload.children[1], { columns: ["host", "command", "hidden"], format: ipv4, negated: false });
});

test("saved views and history preserve selected pattern definitions and their removal", () => {
  const { state } = fixture();
  const before = structuredClone(get(state.conditionTree));
  const history = emptyHistory(before, 7);
  state.addPatternSnippet(ipv4);
  const after = get(state.conditionTree);
  const next = pushApplied(history, after, 7, 0);
  assert.equal(next.index, 1);
  assert.deepEqual(goBack(next)?.entries[0].condition, before);
  const saved = restoreView(JSON.parse(JSON.stringify({ condition: after, search: "error", searchColumns: ["command"],
    flagFilter: "all", bookmarkedOnly: false, sortKey: null, sortDirection: "asc", hiddenColumns: [], columnWidths: {}, logicalRow: 0 })), ["host", "command", "hidden"]);
  assert.ok(saved);
  assert.deepEqual(saved.condition.snippets, after.snippets);
  assert.equal(restoreView({ ...saved, condition: { ...saved.condition,
    snippets: [{ id: "broken", format: { ...ipv4, extra: true } }] } }, ["host"]), null);
});

test("a preset restores equivalent visible multi-column format rules with exact capture matching", () => {
  const definition = structuredClone(ipv4);
  const wire = { columns: ["command", "hidden"], format: definition, equals: "192.0.2.1", negated: true };
  const restored = presetCondition(wire)!;
  const state = createConditionState();
  state.conditionTree.set(restored);
  definition.name = "edited catalog";
  assert.deepEqual(get(state.conditionPayload), { ...wire, format: ipv4 });
  assert.equal(restored.children[0].type, "format");
  assert.match(describeCondition(get(state.conditionPayload), new Map([["command", "CommandLine"]])),
    /^NOT \(CommandLine, hidden matches IPv4 = "192\.0\.2\.1"\)$/);
});

test("case workspaces get full data columns and clear filters also removes chips", () => {
  const workspace = createWorkspaceController();
  workspace.projectDetail.set({ columns: ["a", "b"] } as unknown as LoadProjectResponse);
  workspace.hiddenColumns.set(new Set(["b"]));
  workspace.addPatternSnippet(ipv4);
  assert.deepEqual(get(workspace.conditionPayload), { columns: ["a", "b"], format: ipv4, negated: false });
  workspace.searchColumns.set(["b"]);
  assert.deepEqual(get(workspace.conditionPayload), { columns: ["b"], format: ipv4, negated: false });
  clearFilterInputs(workspace);
  assert.deepEqual(get(workspace.patternSnippets), []);
  assert.equal(get(workspace.conditionPayload), null);
  workspace.dispose();
});

test("definition parsing validates structure while retaining literal expressions for Rust", () => {
  const expression = '(?P<value><alice@example.org>)';
  const parsed = parseFormatDefinition({ ...ipv4, pattern: expression });
  assert.equal(parsed.pattern, expression);
  assert.ok(sameFormatDefinition(parsed, { ...parsed, examples: [] }));
  const first = { text: "ab", values: ["a", "b"] };
  assert.ok(!sameFormatDefinition({ ...parsed, examples: [first] },
    { ...parsed, examples: [{ ...first, values: ["b", "a"] }] }));
  assert.throws(() => parseFormatDefinition({ ...ipv4, valueGroup: 42 }), /Invalid pattern/);
  assert.throws(() => parseFormatDefinition({ ...ipv4, examples: [{ text: "test", values: [42] }] }), /Invalid pattern/);
});

test("pattern definitions reject unsupported properties instead of discarding metadata", () => {
  for (const property of ["classifier", "classification"]) {
    const unsupported = { ...ipv4, [property]: { kind: "ipv4-cidr", default: "Public",
      rules: [{ cidr: "10.0.0.0/8", label: "Private" }] } };
    assert.equal(isFormatDefinition(unsupported), false);
    assert.throws(() => parseFormatDefinition(JSON.parse(JSON.stringify(unsupported))), /Invalid pattern/);
  }
  assert.throws(() => parseFormatDefinition({ ...ipv4,
    examples: [{ text: "test", values: ["test"], classification: "Public" }] }), /Invalid pattern/);
});

test("a malformed pattern file never becomes a draft or a failed save", () => runSvelteTest(String.raw`
globalThis.window={};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {flushAllSaves}=await import('./src/lib/workspace/saveDrain.ts');
const commands=[];
mockIPC(command=>{
 commands.push(command);
 if(command==='choose_import_files') return ['/chosen/pattern.json'];
 if(command==='read_import_text') return '{';
 throw new Error('Unexpected IPC '+command);
});
globalThis.__workspace={backend:writable({})};
const Picker=await compileHeadless('patterns/PatternPicker');
const panel=await mountHeadless(Picker);
await panel.$capture_state().importPattern({currentTarget:null});
assert.deepEqual(commands,['choose_import_files','read_import_text']);
assert.equal(panel.$capture_state().editing,null);
assert.match(panel.$capture_state().error,/JSON/);
await flushAllSaves();
panel.$destroy();clearMocks();
`));

test("a dirty pattern editor stays open on outside click, Escape and popover changes", () => runSvelteTest(String.raw`
globalThis.window = { innerWidth: 800, innerHeight: 600 };
globalThis.document = { dispatchEvent() {}, removeEventListener() {} };
globalThis.Node = class {};
globalThis.__workspace = {
  search: writable(''), searchColumns: writable([]), projectDetail: writable({ columns: [] }),
  columnLabels: writable(new Map()), patternSnippets: writable([]),
  addPatternSnippet() {}, removePatternSnippet() {},
};
const Search = await compileHeadless('filters/SearchControls');
const search = await mountHeadless(Search);
let focused = 0;
const patternsTrigger = { focus() { focused++; } };
search.$inject_state({
  popover: 'patterns', patternDirty: true, patternsTrigger,
  searchToolsEl: {
    querySelector: () => null,
    contains: () => false,
    getBoundingClientRect: () => ({ right: 200, bottom: 50, top: 20, height: 30 }),
    closest: () => null,
  },
});
await tick();
const state = () => search.$capture_state();
state().close();
assert.equal(state().popover, 'patterns', 'closing the surrounding controls cannot hide a dirty pattern editor');
state().outside({ composedPath: () => [] });
assert.equal(state().popover, 'patterns', 'an outside click keeps the dirty draft visible');
state().handleFocusout({ relatedTarget: new globalThis.Node() });
assert.equal(state().popover, 'patterns', 'focus leaving the popover keeps the dirty draft visible');
assert.equal(state().dismissPopover(), true, 'Escape is consumed by the dirty pattern editor');
assert.equal(state().popover, 'patterns');
assert.equal(focused, 0, 'Escape does not dismiss the dirty pattern editor');
state().openSearchPopover('scope');
assert.equal(state().popover, 'patterns', 'a sibling popover cannot replace the dirty pattern editor');
search.$inject_state({ patternDirty: false });
assert.equal(state().dismissPopover(), true);
assert.equal(state().popover, null, 'a clean picker closes normally');
assert.equal(focused, 1);
search.$destroy();
`));

test("the picker and Rules share a catalog and distinguish saved patterns with the same ID", () => runSvelteTest(String.raw`
const { mockIPC, clearMocks } = await import('@tauri-apps/api/mocks');
const { createBackend } = await import('./src/lib/backend.ts');
const { createWorkspaceController } = await import('./src/lib/workspace/controller.ts');
globalThis.window = {};
const calls = [];
const definition = { id: 'ipv4', name: 'IPv4', pattern: '[0-9.]+' };
mockIPC(command => {
  assert.equal(command, 'list_formats');
  calls.push(command);
  return { entries: [{ builtin: true, definition }], warnings: [] };
});
const workspace = createWorkspaceController();
workspace.backend.set(createBackend());
globalThis.__workspace = workspace;
const Picker = await compileHeadless('patterns/PatternPicker');
const picker = await mountHeadless(Picker);
await new Promise(resolve => setImmediate(resolve)); await tick();
const node = { type: 'format', id: 'rule', columns: ['host'], format: definition, negated: false };
const rule = await mountHeadless(await compileHeadless('filters/FormatConditionFields'), { node });
assert.equal(rule.$capture_state().selected, definition.id);
rule.$set({ node: { ...node, format: { ...definition, examples: [{ text: 'test', values: [] }] } } });
await tick();
assert.equal(rule.$capture_state().selected, '__saved');
assert.deepEqual(calls, ['list_formats']);
assert.equal(picker.$capture_state().loading, false);
rule.$destroy(); picker.$destroy(); workspace.dispose(); clearMocks();
`));
