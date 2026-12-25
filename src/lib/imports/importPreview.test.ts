import assert from 'node:assert/strict';
import { test } from 'node:test';
import { get } from 'svelte/store';
import { createImportPreview } from './importPreview.ts';
import { defaultImportOptions } from './importOptions.ts';
import type { ImportPreview } from '../types';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const result = (value: string): ImportPreview => ({ columnSchema: 'sample', columns: ['value'], rows: [[value]], encoding: 'utf-8',
  bom: false, previewToken: 'preview-token', truncated: false, suggestedDelimiter: null, warnings: [] });
const tick = () => new Promise<void>(resolve => setImmediate(resolve));
function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((ok, fail) => { resolve = ok; reject = fail; });
  return { promise, resolve, reject };
}

test('disabled import preview performs no read and enabling snapshots settings without changing them', async () => {
  const calls: unknown[] = [];
  const request = deferred<ImportPreview>();
  const preview = createImportPreview({
    previewImport: args => { calls.push(structuredClone(args)); return request.promise; },
    cancelRequest: async () => 0,
  });
  preview.configure(null);
  assert.equal(calls.length, 0);
  assert.deepEqual(get(preview.state), { loading: false, result: null, error: '' });
  const options = defaultImportOptions();
  preview.configure({ path: '/logs/input.csv', delimiter: ';', importOptions: options });
  assert.equal(calls.length, 1);
  assert.equal(get(preview.state).loading, true);
  options.hasHeaders = false;
  request.resolve({ ...result('sample'), suggestedDelimiter: '\t' });
  await tick();
  assert.equal(get(preview.state).result?.suggestedDelimiter, '\t');
  assert.equal(options.hasHeaders, false, 'preview never changes import choices');
  assert.equal((calls[0] as { importOptions: { hasHeaders: boolean } }).importOptions.hasHeaders, true);
  preview.dispose();
});

test('switching files or settings cancels the old preview and rejects its late response', async () => {
  const reads: Array<{ args: { requestId?: string }; job: ReturnType<typeof deferred<ImportPreview>> }> = [];
  const cancelled: string[] = [];
  const preview = createImportPreview({
    previewImport: args => {
      const job = deferred<ImportPreview>(); reads.push({ args, job }); return job.promise;
    },
    cancelRequest: async id => { cancelled.push(id); return 1; },
  });
  const request = { path: '/logs/first.csv', delimiter: ',', importOptions: defaultImportOptions() };
  preview.configure(request);
  preview.configure(structuredClone(request));
  assert.equal(reads.length, 1, 'reactive updates with the same choices do not rescan');
  preview.configure({ ...request, path: '/logs/second.csv' });
  assert.deepEqual(cancelled, [reads[0].args.requestId]);
  reads[1].job.resolve(result('second')); await tick();
  reads[0].job.resolve(result('old')); await tick();
  assert.equal(get(preview.state).result?.rows[0][0], 'second');
  preview.configure({ ...request, path: '/logs/second.csv', delimiter: '\t' });
  assert.equal(reads.length, 3);
  assert.equal(get(preview.state).result, null, 'a previous delimiter preview is not presented as current');
  reads[2].job.reject(new Error('Bad selected encoding')); await tick();
  assert.match(get(preview.state).error, /Bad selected encoding/);
  assert.equal(preview.sourceToken('/logs/second.csv'), 'preview-token');
  preview.dispose();
});

test('turning preview off or closing its component cancels work and ignores late errors', async () => {
  const reads: Array<ReturnType<typeof deferred<ImportPreview>>> = [];
  let cancelled = 0;
  const preview = createImportPreview({
    previewImport: () => { const job = deferred<ImportPreview>(); reads.push(job); return job.promise; },
    cancelRequest: async () => ++cancelled,
  });
  preview.configure({ path: '/logs/input.csv' });
  preview.configure(null);
  reads[0].reject(new Error('Cancelled old read')); await tick();
  assert.deepEqual(get(preview.state), { loading: false, result: null, error: '' });
  assert.equal(cancelled, 1);
  preview.configure({ path: '/logs/input.csv' });
  preview.dispose();
  preview.configure({ path: '/logs/ignored.csv' });
  reads[1].resolve(result('closed')); await tick();
  assert.equal(reads.length, 2);
  assert.equal(cancelled, 2);
});

test('a schema check shares the visible sample and can fall back when it closes', async () => {
  const reads: ReturnType<typeof deferred<ImportPreview>>[] = [];
  const preview = createImportPreview({
    previewImport: () => { const job = deferred<ImportPreview>(); reads.push(job); return job.promise; },
    cancelRequest: async () => 1,
  });
  const request = { path: 'source.csv', delimiter: ';' };
  preview.configure(request, 1);
  const check = preview.visibleSample(request);
  assert.equal(reads.length, 1);
  preview.configure(null);
  reads[0].reject(new Error('Cancelled.'));
  assert.equal(await check, undefined);
  preview.dispose();
});

test('matching compares full ordered sources with each file’s delimiter before excluding any columns', async () => {
  const columns = ['', 'key', 'key', ...Array.from({ length: 18 }, (_, n) => String(n)), 'a'.repeat(90)];
  const calls: string[] = [];
  const preview = createImportPreview({
    previewImport: async args => {
      calls.push(args.path);
      assert.equal(!!args.columnsOnly, args.path !== 'source.csv');
      if (args.path === 'bad.csv') throw new Error('Unreadable');
      if (args.path === 'other.csv') {
        assert.equal(args.delimiter, ';');
        assert.deepEqual(args.importOptions, defaultImportOptions());
      }
      const columnSources = [...columns];
      if (args.path === 'long.csv') columnSources[21] += 'b';
      if (args.path === 'reordered.csv') columnSources.reverse();
      if (args.path === 'extra.csv') columnSources.push('last');
      return { ...result('value'), columnSources, csvHeaderWidth: args.path === 'recovered.csv' ? 2 : columns.length };
    },
    cancelRequest: async () => 0,
  });
  const paths = ['source.csv', 'skip.json', 'reordered.csv', 'bad.csv', 'recovered.csv', 'other.csv', 'long.csv', 'extra.csv'];
  preview.configure({ path: paths[0], importOptions: { ...defaultImportOptions(), excludedColumns: [[2, 'key']] } });
  await tick();
  assert.deepEqual(calls, ['source.csv']);
  assert.deepEqual(await preview.matchingFiles(paths, new Map([['other.csv', ';']])), { matches: ['other.csv'], changed: [], failed: 1 });
  assert.deepEqual(calls, paths.filter(path => path !== 'skip.json'));
  assert.equal(preview.sourceToken('other.csv'), 'preview-token');
  assert.equal(preview.sourceToken('long.csv'), undefined);
  preview.dispose();
});

test('matching skips changed files until a fresh visible preview, even when the columns still match', async () => {
  const paths = ['source.csv', 'reviewed.csv', 'new.csv'];
  let version = 'original';
  const preview = createImportPreview({
    previewImport: async ({ path, columnsOnly }) => ({
      ...result(version), columnSources: ['value'], rows: columnsOnly ? [] : [[version]], previewToken: path + ':' + version,
    }),
    cancelRequest: async () => 0,
  });
  const view = async (path: string) => { preview.configure({ path }); await tick(); };
  await view('reviewed.csv');
  await view('source.csv');
  version = 'changed';
  const match = () => preview.matchingFiles(paths, new Map());
  assert.deepEqual(await match(), { matches: ['new.csv'], changed: ['reviewed.csv'], failed: 0 });
  assert.equal(preview.sourceToken('reviewed.csv'), 'reviewed.csv:original');
  assert.equal(preview.sourceToken('new.csv'), 'new.csv:changed');
  await view('reviewed.csv');
  await view('source.csv');
  assert.deepEqual((await match())?.matches, ['reviewed.csv', 'new.csv']);
  assert.equal(preview.sourceToken('reviewed.csv'), 'reviewed.csv:changed');
  preview.dispose();
});

test('changing the import selection cancels the batch without applying any earlier matches', async () => {
  const held = deferred<ImportPreview>();
  const cancelled: string[] = [], calls: string[] = [];
  const sample = { ...result('sample'), columnSources: ['/a/b', '/a~1b'] };
  const preview = createImportPreview({
    previewImport: async ({ path }) => {
      calls.push(path);
      return path === 'held.json' ? held.promise : sample;
    },
    cancelRequest: async id => cancelled.push(id),
  });
  preview.configure({ path: 'source.jsonl' });
  await tick();
  const pending = preview.matchingFiles(['match.ndjson', 'held.json', 'last.jsonl'], new Map());
  await tick();
  preview.configure({ path: 'source.jsonl' }, 1);
  held.resolve(sample);
  assert.equal(await pending, undefined);
  assert.equal(preview.sourceToken('match.ndjson'), undefined);
  assert.equal(preview.sourceToken('held.json'), undefined);
  assert.equal(cancelled.length, 1);
  assert.deepEqual(calls, ['source.jsonl', 'match.ndjson', 'held.json', 'source.jsonl']);
  preview.dispose();
});

test('the preview starts collapsed and suggestions require explicit selection', () => runSvelteTest(String.raw`
const Preview=await compileHeadless('app/ImportPreview');
const {createImportPreview}=await import('./src/lib/imports/importPreview.ts');
const calls=[];
const backend={previewImport:async args=>{calls.push(args);return {columnSources:['a','b'],columns:['a','b'],rows:[['1','2']],encoding:'utf-8',bom:false,truncated:true,suggestedDelimiter:'\t',warnings:[]};},cancelRequest:async()=>0};
const options={encoding:'auto',hasHeaders:true,recover:false};
const component=await mountHeadless(Preview,{preview:createImportPreview(backend),path:'/logs/a.csv',delimiter:'',options});
const {cellText}=component.$capture_state();
assert.equal(cellText(null,1,[1]),'missing');
assert.equal(cellText(null,0,[1]),'null');
assert.equal(cellText(null,0),'null');
assert.equal(cellText('null',0),'"null"');
assert.equal(cellText('missing',0,[1]),'"missing"');
assert.equal(cellText('',0),'');
assert.equal(cellText('42',0,undefined,[1]),'42');
assert.equal(cellText('42',1,undefined,[1]),'"42"');
await tick();await new Promise(r=>setImmediate(r));
assert.equal(component.$capture_state().expanded,false);assert.equal(calls.length,0);
assert.equal(component.$capture_state().previewLabel,'Preview import');
const selected=[];component.$on('delimiter',event=>selected.push(event.detail));
component.$inject_state({expanded:true});await tick();await new Promise(r=>setImmediate(r));await tick();
assert.equal(calls.length,1);assert.deepEqual(selected,[]);
component.$set({restoreAnnotations:true});await tick();await new Promise(r=>setImmediate(r));await tick();
assert.equal(calls.length,2);assert.equal(calls[1].restoreAnnotations,true);
component.$capture_state().applySuggestion();assert.deepEqual(selected,['\t']);
assert.deepEqual(options,{encoding:'auto',hasHeaders:true,recover:false});
component.$inject_state({expanded:false});await tick();component.$destroy();
`));

test('the picker and preview retain source positions when duplicate columns are excluded', () => runSvelteTest(String.raw`
const Preview=await compileHeadless('app/ImportPreview');
const {createImportPreview}=await import('./src/lib/imports/importPreview.ts');
const sources=['time','ip','ip','ip','column 6',''];
const selection={sources,excluded:[[0,'time'],[2,'ip']]};
const backend={previewImport:async()=>({columnSources:sources,columnLabels:{1:'ip (column 2)',2:'ip (column 3)',3:'ip (column 4)',5:'column 6 (unnamed)'},columns:['ip','ip','column 6','column 6'],rows:[],warnings:[]})};
const component=await mountHeadless(Preview,{preview:createImportPreview(backend),path:'events.csv',selection,
  options:{encoding:'auto',hasHeaders:true,recover:false}});
component.$inject_state({expanded:true});await tick();await new Promise(r=>setImmediate(r));await tick();
const {headings,labels}=component.$capture_state();
assert.equal(component.$capture_state().previewLabel,'Preview import (4/6 columns)');
assert.deepEqual(headings,['ip (column 2)','ip (column 4)','column 6','column 6 (unnamed)']);
assert.deepEqual(headings,['1','3','4','5'].map(id=>labels.get(id)));
component.$destroy();
`));

test('an explicit reselection refreshes a changed file at the same path and labels blank headings', () => runSvelteTest(String.raw`
const Preview=await compileHeadless('app/ImportPreview');
const {createImportPreview}=await import('./src/lib/imports/importPreview.ts');
let scans=0, value='before';
const backend={previewImport:async()=>{scans++;return {columnSources:['','  ','host'],columnLabels:{0:'column 1',1:'column 2'},columns:['column 1','  ','host'],rows:[['a','b',value]],warnings:[]};},cancelRequest:async()=>0};
const props={path:'/logs/events.csv',options:{encoding:'auto',hasHeaders:true,recover:false}};
const component=await mountHeadless(Preview,{preview:createImportPreview(backend),...props,selectionRevision:1});
const settle=async()=>{await tick();await new Promise(r=>setImmediate(r));await tick();};
component.$inject_state({expanded:true});await settle();
const current=()=>component.$capture_state();
assert.deepEqual(current().headings,['column 1','column 2','host']);
assert.equal(current().$state.result.rows[0][2],'before');
value='after';
component.$set(structuredClone(props));await settle();
assert.equal(scans,1,'ordinary reactive updates reuse the current sample');
component.$set({...props,selectionRevision:2});await settle();
assert.equal(scans,2);
assert.equal(current().$state.result.rows[0][2],'after');
component.$destroy();
`));

test('report export uses native overwrite approval, reports failures, and never changes saved diagnostics', () => runSvelteTest(String.raw`
globalThis.HTMLElement=class {};
globalThis.window={};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
let chosen='/output/report.jsonl',pickers=0,forgotten=[];
mockIPC((command,args)=>{
 if(command==='choose_save_destination'){pickers++;return chosen;}
 assert.equal(command,'forget_save_destination');forgotten.push(args);return;
});
const Report=await compileHeadless('app/ImportReportDialog');
const report={encoding:'utf-8',bom:false,hasHeaders:true, recover: true, restoreAnnotations: false,sourceRecords:3,importedRecords:2,skippedRecords:1,repairedRecords:0,generatedColumns:0,unreadableTail:false,issueCount:1,issues:[]};
const saved=structuredClone(report),calls=[];let failure=false;
const backend={exportImportReport:async args=>{calls.push(args);if(failure)throw new Error('Disk unavailable');return {destination:args.destination,issuesWritten:1,complete:true};}};
const dialog=await mountHeadless(Report,{report,fileName:'source.csv',format:'csv',projectId:'owner',backend});
const focus=[];
const closeButton={focus(){focus.push('close');}},reportBody={focus(){focus.push('report');}},exportButton={focus(){focus.push('export');}};
const previewButton={focus(){focus.push('preview');}};
const reportFooter={querySelectorAll:selector=>{assert.equal(selector,'button:not(:disabled)');return [previewButton,exportButton];}};
dialog.$inject_state({closeButton,reportBody,reportFooter});await tick();
const key=shiftKey=>({key:'Tab',shiftKey,stopPropagation(){},preventDefault(){}});
document.activeElement=reportBody;dialog.$capture_state().keyboard(key(false));
document.activeElement=previewButton;dialog.$capture_state().keyboard(key(false));
document.activeElement=exportButton;dialog.$capture_state().keyboard(key(false));
document.activeElement=closeButton;dialog.$capture_state().keyboard(key(true));
assert.deepEqual(focus,['preview','export','close','export']);
await dialog.$capture_state().exportReport();
assert.deepEqual(calls,[{projectId:'owner',destination:'/output/report.jsonl',allowOverwrite:true}]);
assert.equal(dialog.$capture_state().notice,'Report exported.');
failure=true;await dialog.$capture_state().exportReport();assert.match(dialog.$capture_state().error,/Disk unavailable/);
assert.deepEqual(forgotten,[{kind:'importReport',projectId:'owner',destination:'/output/report.jsonl'}]);
forgotten=[];
chosen=null;await dialog.$capture_state().exportReport();assert.equal(calls.length,2);
assert.equal(pickers,3);
assert.deepEqual(report,saved);dialog.$destroy();clearMocks();
`));

test('skipped record details are loaded on demand and the backdrop dismisses either view', () => runSvelteTest(String.raw`
globalThis.HTMLElement=class {};
const Report=await compileHeadless('app/ImportReportDialog');
const report={encoding:'utf-8',bom:false,hasHeaders:null, recover: true, restoreAnnotations: false,sourceRecords:3,importedRecords:1,skippedRecords:2,repairedRecords:0,generatedColumns:0,unreadableTail:false,issueCount:2,issues:[]};
const calls=[],cancelled=[];
let hold=false,finish;
const backend={cancelRequest:async id=>{cancelled.push(id);},previewSkippedRecords:async args=>{
  calls.push(args);
  if(hold)return new Promise(resolve=>{finish=resolve;});
  return args.cursor===42
    ? {records:[{sourceRecord:3,reason:'Malformed',preview:null}],nextCursor:null}
    : {records:[{sourceRecord:2,reason:'Malformed',preview:{text:'<example>',truncated:true}}],nextCursor:42};
}};
const dialog=await mountHeadless(Report,{report,fileName:'evidence.jsonl',format:'jsonl',projectId:'owner',backend});
const backdrop={},inside={};let closed=0;
dialog.$on('close',()=>closed++);
const outside=target=>dialog.$capture_state().closeOutside({target,currentTarget:backdrop});
outside(inside);assert.equal(closed,0);
outside(backdrop);assert.equal(closed,1);
assert.deepEqual(calls,[]);
await dialog.$capture_state().togglePreview();
assert.equal(dialog.$capture_state().previewPage.records[0].preview.text,'<example>');
await dialog.$capture_state().loadSkipped(1);
assert.equal(dialog.$capture_state().previewPage.records[0].preview,null);
assert.equal(dialog.$capture_state().previewMismatch,'');
await dialog.$capture_state().loadSkipped(0);
assert.deepEqual(calls.map(({projectId,cursor})=>({projectId,cursor})),
  [{projectId:'owner',cursor:undefined},{projectId:'owner',cursor:42},{projectId:'owner',cursor:undefined}]);
assert.equal(new Set(calls.map(request=>request.requestId)).size,3);
await dialog.$capture_state().togglePreview();
await dialog.$capture_state().togglePreview();
assert.equal(calls.length,3);
outside(inside);assert.equal(closed,1);
outside(backdrop);assert.equal(closed,2);
hold=true;
const pending=dialog.$capture_state().loadSkipped(0);
dialog.$destroy();
assert.deepEqual(cancelled,[calls.at(-1).requestId]);
finish({records:[],nextCursor:null});await pending;
`));

test('an incomplete saved preview retains readable records and reports the cumulative shortfall', () => runSvelteTest(String.raw`
globalThis.HTMLElement=class {};
const Report=await compileHeadless('app/ImportReportDialog');
const report={encoding:'utf-8',bom:false,hasHeaders:null, recover: true, restoreAnnotations: false,sourceRecords:4,importedRecords:1,skippedRecords:3,repairedRecords:0,generatedColumns:0,unreadableTail:false,issueCount:3,issues:[]};
const record=sourceRecord=>({sourceRecord,reason:'Malformed',preview:{text:'retained '+sourceRecord,truncated:false}});
let onePage=true;
const backend={previewSkippedRecords:async ({cursor})=>cursor===42
  ? {records:[record(3)],nextCursor:null}
  : {records:[record(2)],nextCursor:onePage?null:42}};
const dialog=await mountHeadless(Report,{report,fileName:'source.jsonl',format:'jsonl',projectId:'owner',backend});
await dialog.$capture_state().togglePreview();
assert.match(dialog.$capture_state().previewMismatch,/Only 1 of 3 skipped records/);
assert.equal(dialog.$capture_state().previewPage.records[0].preview.text,'retained 2');
onePage=false;
await dialog.$capture_state().loadSkipped(0);
assert.equal(dialog.$capture_state().previewMismatch,'');
await dialog.$capture_state().loadSkipped(1);
assert.match(dialog.$capture_state().previewMismatch,/Only 2 of 3 skipped records/);
assert.equal(dialog.$capture_state().previewPage.records[0].preview.text,'retained 3');
dialog.$destroy();
`));

test('a report picker returning after the report closes cannot export a different case', () => runSvelteTest(String.raw`
globalThis.HTMLElement=class {};globalThis.window={};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
let finish;const forgotten=[];
mockIPC((command,args)=>{
 if(command==='choose_save_destination')return new Promise(resolve=>{finish=resolve;});
 assert.equal(command,'forget_save_destination');forgotten.push(args);return;
});
const Report=await compileHeadless('app/ImportReportDialog');
const report={encoding:'utf-8',bom:false,hasHeaders:null, recover: true, restoreAnnotations: false,sourceRecords:0,importedRecords:0,skippedRecords:0,repairedRecords:0,generatedColumns:0,unreadableTail:false,issueCount:0,issues:[]};
let writes=0;
const backend={exportImportReport:async()=>{writes++;throw new Error('No write should be accepted');}};
const dialog=await mountHeadless(Report,{report,fileName:'source.jsonl',format:'jsonl',projectId:'owner',backend});
const operation=dialog.$capture_state().exportReport();
dialog.$destroy();finish('/output/late.jsonl');await operation;
assert.equal(writes,0);
assert.deepEqual(forgotten,[{kind:'importReport',projectId:'owner',destination:'/output/late.jsonl'}]);
clearMocks();
`));

test('the header keeps the case during report destination selection and unblocks once the write is owned', () => runSvelteTest(String.raw`
globalThis.HTMLElement=class {};globalThis.window={};
const {get}=await import('svelte/store');
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {toast}=await import('./src/lib/utils/toast.ts');
let choose,finish,entered;
const started=new Promise(resolve=>{entered=resolve;});
mockIPC((command,args)=>{
 assert.equal(command,'choose_save_destination');
 assert.equal(args.projectId,'source-case');
 return new Promise(resolve=>{choose=resolve;});
});
const Header=await compileHeadless('app/Header');
const Report=await compileHeadless('app/ImportReportDialog');
const report={encoding:'utf-8',bom:false,hasHeaders:null, recover: true, restoreAnnotations: false,sourceRecords:3,importedRecords:2,skippedRecords:1,
 repairedRecords:0,generatedColumns:0,unreadableTail:false,issueCount:1,issues:[]};
const calls=[];
const backend={exportImportReport:args=>{calls.push(args);entered();return new Promise(resolve=>{finish=resolve;});}};
const header=await mountHeadless(Header,{projectDetail:{project:{meta:{id:'source-case'}}}});
const dialog=await mountHeadless(Report,{report,fileName:'source.jsonl',projectId:'source-case',backend});
header.$inject_state({importReportDialog:dialog});
assert.equal(header.canAutoNavigate(),true);
const cancelled=dialog.$capture_state().exportReport();
assert.equal(header.canAutoNavigate(),false,'the source owns the open picker');
choose(null);await cancelled;
assert.equal(header.canAutoNavigate(),true);
assert.deepEqual(calls,[]);
const exporting=dialog.$capture_state().exportReport();
assert.equal(header.canAutoNavigate(),false);
choose('/chosen/source-report.jsonl');await started;
assert.equal(header.canAutoNavigate(),true,'the accepted write can continue after navigation');
assert.deepEqual(calls,[{projectId:'source-case',destination:'/chosen/source-report.jsonl',allowOverwrite:true}]);
dialog.$destroy();
finish();await exporting;
assert.equal(get(toast).message,'Exported import report for source.jsonl [source-c].');
header.$destroy();clearMocks();
`));
