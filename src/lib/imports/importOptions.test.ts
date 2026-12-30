import assert from 'node:assert/strict';
import { test } from 'node:test';
import { get } from 'svelte/store';
import { clearMocks, mockIPC } from '@tauri-apps/api/mocks';
import { createBackend, type Backend, type CreateProjectArgs } from '../backend.ts';
import { createProjectController } from '../stores/projects.ts';
import { defaultImportOptions, delimiterLabel, importNeedsAttention, importReportSummary } from './importOptions.ts';
import type { ImportOptions, ImportReport, ProjectListing, RecentProject } from '../types';
import { detail, summary } from '../../../tests/ui/projectFixture.ts';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

function fixture(onCreate?: (args: CreateProjectArgs) => void) {
  const calls: CreateProjectArgs[] = [];
  const projects: RecentProject[] = [];
  let failure = false;
  const backend = {
    createProject: async (args: CreateProjectArgs) => {
      calls.push(structuredClone(args));
      onCreate?.(args);
      if (failure) throw new Error('Unreadable source record');
      const project = summary(String(projects.length), args.path!);
      projects.push(project);
      return project;
    },
    listProjects: async (): Promise<ProjectListing> => ({ projects, warnings: [] }),
    loadProject: async (id: string) => detail(projects.find(p => p.meta.id === id)!),
  } as Backend;
  return { controller: createProjectController(backend), calls, fail: (next: boolean) => { failure = next; } };
}

test('delimiter labels use one user-facing vocabulary for previews and reports', () => {
  assert.equal(delimiterLabel(','), 'comma (,)');
  assert.equal(delimiterLabel('\t'), 'tab');
  assert.equal(delimiterLabel(';'), 'semicolon (;)');
  assert.equal(delimiterLabel('|'), 'pipe (|)');
  assert.equal(delimiterLabel('x'), '"x"');
});

test('recovery is explicitly selected, incompatible annotation restoration is cleared, and a new selection starts strict', async () => {
  const f = fixture();
  assert.deepEqual(get(f.controller.state).pendingImportOptions, { encoding: 'auto', hasHeaders: true, recover: false });
  f.controller.setPendingFiles(['/evidence/input.csv']);
  f.controller.setPendingRestoreAnnotations(true);
  const options: ImportOptions = { encoding: 'windows-1252', hasHeaders: false, recover: true };
  f.controller.setPendingImportOptions(options);
  options.recover = false;
  f.controller.setPendingRestoreAnnotations(true);
  assert.equal(get(f.controller.state).pendingRestoreAnnotations, false);
  assert.equal(get(f.controller.state).pendingImportOptions.recover, true);
  await f.controller.createProjects();
  assert.deepEqual(f.calls[0].importOptions, { encoding: 'windows-1252', hasHeaders: false, recover: true });
  assert.equal(f.calls[0].restoreAnnotations, false);
  f.controller.setPendingFiles(['/evidence/other.csv']);
  assert.deepEqual(get(f.controller.state).pendingImportOptions, defaultImportOptions());
  await f.controller.createProjects();
  assert.deepEqual(f.calls[1].importOptions, defaultImportOptions());
  f.controller.dispose();
});

test('one import batch snapshots its recovery choices and keeps CSV header settings out of JSON', async () => {
  const f = fixture((args) => {
    // Neither a caller changing the form nor a transport mutating its arguments
    // may alter the choices already accepted for the remaining files.
    f.controller.setPendingImportOptions(defaultImportOptions());
    if (args.importOptions) args.importOptions.recover = false;
  });
  f.controller.setPendingFiles(['/evidence/a.csv', '/evidence/b.jsonl', '/evidence/c.csv']);
  f.controller.setPendingImportOptions({ encoding: 'shift-jis', hasHeaders: false, recover: true });
  await f.controller.createProjects();
  assert.deepEqual(f.calls.map(call => call.importOptions), [
    { encoding: 'shift-jis', hasHeaders: false, recover: true },
    { encoding: 'shift-jis', hasHeaders: true, recover: true },
    { encoding: 'shift-jis', hasHeaders: false, recover: true },
  ]);
  f.controller.dispose();
});

test('annotation restoration is opt-in for CSV and never carried to another selected file', async () => {
  const { controller, calls } = fixture();
  assert.equal(get(controller.state).pendingRestoreAnnotations, false);
  controller.setPendingRestoreAnnotations(true);
  assert.equal(get(controller.state).pendingRestoreAnnotations, false);
  controller.setPendingFiles(['/source/ordinary.csv']);
  await controller.createProjects();
  assert.equal(calls.at(-1)?.restoreAnnotations, false);
  controller.setPendingFiles(['C:\\export.CSV']);
  controller.setPendingRestoreAnnotations(true);
  assert.equal(get(controller.state).pendingRestoreAnnotations, true);
  await controller.createProjects();
  assert.equal(calls.at(-1)?.restoreAnnotations, true);
  assert.equal(get(controller.state).pendingRestoreAnnotations, false);
  for (const next of ['/source/other.csv', '/source/data.json', '/source/data.jsonl', '/source/data.ndjson']) {
    controller.setPendingFiles(['/source/export.csv']);
    controller.setPendingRestoreAnnotations(true);
    controller.setPendingFiles([next]);
    assert.equal(get(controller.state).pendingRestoreAnnotations, false);
    if (!next.endsWith('.csv')) controller.setPendingRestoreAnnotations(true);
    await controller.createProjects();
    assert.equal(calls.at(-1)?.restoreAnnotations, false);
  }
  controller.dispose();
});

test('failed imports retain the selected options for retry, while reset and disposal clear them', async () => {
  const { controller, calls, fail } = fixture();
  const path = '/source/export.csv';
  const initial = get(controller.state);
  const options: ImportOptions = { encoding: 'utf-16le', hasHeaders: false, recover: true };
  for (const restore of [false, true]) {
    controller.setPendingFiles([path]);
    if (restore) controller.setPendingRestoreAnnotations(true);
    else controller.setPendingImportOptions(options);
    const expected = restore ? defaultImportOptions() : options;
    fail(true);
    const failed = await controller.createProjects();
    assert.equal(failed.failures.length, 1);
    assert.equal(failed.failures[0].message, 'Unreadable source record');
    const pending = get(controller.state);
    assert.deepEqual(pending.pendingFilePaths, [path]);
    assert.deepEqual(pending.pendingImportOptions, expected);
    assert.equal(pending.pendingRestoreAnnotations, restore);
    fail(false);
    await controller.createProjects();
    assert.deepEqual(calls.at(-1)?.importOptions, expected);
    assert.equal(calls.at(-1)?.restoreAnnotations, restore);
    assert.deepEqual(get(controller.state).pendingImportOptions, defaultImportOptions());
  }
  for (const clear of [controller.resetPending, controller.dispose]) {
    controller.setPendingFiles([path]);
    controller.setPendingRestoreAnnotations(true);
    controller.pendingDescription.set('review');
    clear();
    assert.equal(get(controller.state).pendingRestoreAnnotations, false);
    assert.equal(get(controller.pendingDescription), '');
  }
  assert.deepEqual(get(controller.state), initial);
});

test('native import and preview forward explicit options and leave restoration off by default', async () => {
  const previous = Object.getOwnPropertyDescriptor(globalThis, 'window');
  Object.defineProperty(globalThis, 'window', { value: {}, configurable: true });
  const calls: { command: string; payload: Record<string, unknown> }[] = [];
  mockIPC((command, args) => {
    const { payload } = args as { payload: Record<string, unknown> };
    calls.push({ command, payload });
    return {};
  });
  try {
    const backend = createBackend();
    const path = '/source/export.csv';
    for (const restoreAnnotations of [undefined, true, false]) {
      await backend.createProject({ path, delimiter: '\t', restoreAnnotations });
      await backend.previewImport({ path, restoreAnnotations });
      assert.deepEqual(calls.map(call => call.command), ['create_project', 'preview_import']);
      const [created, preview] = calls.splice(0);
      assert.equal(created.payload.path, path);
      assert.equal(created.payload.delimiter, '\t');
      assert.equal(created.payload.restore_annotations, restoreAnnotations === true);
      assert.equal(preview.payload.restore_annotations, restoreAnnotations || undefined);
    }
    const importOptions: ImportOptions = { encoding: 'utf-8', hasHeaders: true, recover: true };
    await backend.createProject({ path: '/evidence/log.jsonl' });
    await backend.createProject({ path: '/evidence/log.jsonl', importOptions });
    assert.deepEqual(calls.map(call => call.command), ['create_project', 'create_project']);
    assert.equal(Object.hasOwn(calls[0].payload, 'importOptions'), false);
    assert.deepEqual(calls[1].payload.importOptions, importOptions);
  } finally {
    clearMocks();
    if (previous) Object.defineProperty(globalThis, 'window', previous);
    else Reflect.deleteProperty(globalThis, 'window');
  }
});

test('import status distinguishes repairs and known skips from an unreadable, uncounted remainder', () => {
  const report: ImportReport = { encoding: 'UTF-8', bom: false, hasHeaders: null, recover: true, restoreAnnotations: false, sourceRecords: 8,
    importedRecords: 5, skippedRecords: 3, repairedRecords: 0, generatedColumns: 0, unreadableTail: true,
    issueCount: 3, issues: [] };
  assert.equal(importNeedsAttention(undefined), false);
  assert.equal(importNeedsAttention(report), true);
  assert.equal(importReportSummary(report), '3 skipped, unreadable remainder');
  assert.equal(importNeedsAttention({ ...report, skippedRecords: 0, unreadableTail: false }), false);
  assert.equal(importReportSummary({ ...report, skippedRecords: 0, unreadableTail: false }), '5 rows imported');
  const warning = { ...report, skippedRecords: 0, unreadableTail: false, issueCount: 0,
    warnings: ['No Trivium annotation columns found.'] };
  assert.equal(importNeedsAttention(warning), true);
  assert.equal(importReportSummary(warning), warning.warnings[0]);
});

test('import controls emit independent choices without changing the selected options object', () => runSvelteTest(String.raw`
const Controls=await compileHeadless('app/ImportOptions');
const original={encoding:'auto',hasHeaders:true,recover:false};
const controls=await mountHeadless(Controls,{options:original,csv:true});
const changes=[];
controls.$on('change',event=>changes.push(event.detail));
controls.$capture_state().update({recover:true});
assert.deepEqual(original,{encoding:'auto',hasHeaders:true,recover:false});
assert.deepEqual(changes,[{encoding:'auto',hasHeaders:true,recover:true}]);
controls.$destroy();
`));
