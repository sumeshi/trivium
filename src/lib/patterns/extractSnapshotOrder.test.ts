import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mockIPC, clearMocks } from '@tauri-apps/api/mocks';
import { get } from 'svelte/store';
import { createBackend } from '../backend.ts';
import { flushAllSaves } from '../workspace/saveDrain.ts';
import { createExtractScan } from './extractScan.ts';
import type { ExtractPayload } from './extractTypes';

const turn = () => new Promise<void>(resolve => setImmediate(resolve));
const request = (projectId: string): ExtractPayload => ({ projectId, columns: ['c1'], scope: 'filtered',
  format: { id: 'test-pattern', name: 'Test', pattern: 'match' },
  search: 'original', flagFilter: 'safe', condition: null });
async function usingBackend(handler: Parameters<typeof mockIPC>[0], run: (backend: ReturnType<typeof createBackend>) => Promise<void>) {
  const previous = Object.getOwnPropertyDescriptor(globalThis, 'window');
  Object.defineProperty(globalThis, 'window', { value: {}, configurable: true });
  mockIPC(handler);
  try { await run(createBackend()); }
  finally { clearMocks(); if (previous) Object.defineProperty(globalThis, 'window', previous); else Reflect.deleteProperty(globalThis, 'window'); }
}

test('extraction freezes its request before waiting for earlier annotations and precedes later writes', async () => {
  const saving = Promise.withResolvers<void>(), scanning = Promise.withResolvers<void>();
  const order: string[] = [];
  await usingBackend(async (command, wire) => {
    const payload = (wire as { payload: Record<string, unknown> }).payload;
    if (command === 'update_flag') {
      if (payload.flag === 'safe') await saving.promise;
      order.push(String(payload.flag)); return { entry: { flag: payload.flag }, revision: 1, flaggedRecords: 1 };
    }
    assert.equal(command, 'extract_values');
    assert.equal(payload.projectId, 'extract-snapshot');
    assert.equal(payload.search, 'original');
    assert.deepEqual(payload.columns, ['c1']);
    assert.equal((payload.format as { pattern: string }).pattern, 'match');
    assert.equal(payload.requestId, undefined);
    order.push('scan'); await scanning.promise; return { meta: { description: null, source_sha256: null, source_format: null, source_size: null, source_path: null, created_with_version: "0.8.0", has_json_types: false, columns: [], id: 'snapshot', name: 'Extract Test',
      source_file_name: 'Extract Test.csv', created_at: '2026-11-16', total_records: 1,
      flagged_records: 0 } };
  }, async backend => {
    const first = backend.updateFlag({ projectId: 'extract-snapshot', rowIndex: 0, flag: 'safe' });
    const args = request('extract-snapshot');
    const scanner = createExtractScan(backend);
    const scan = scanner.start({ sourceName: 'source.csv', request: args });
    const later = backend.updateFlag({ projectId: 'extract-snapshot', rowIndex: 0, flag: 'critical' });
    args.projectId = 'other'; args.search = 'changed'; args.columns[0] = 'c2'; args.format.pattern = 'changed';
    assert.equal(get(scanner.state).pending?.projectId, 'extract-snapshot');
    await turn(); assert.deepEqual(order, []);
    saving.resolve(); await first; await turn(); assert.deepEqual(order, ['safe', 'scan']);
    scanning.resolve();
    assert.equal((await scan)?.meta.id, 'snapshot');
    assert.deepEqual(get(scanner.state), { pending: null, error: null });
    await later;
    assert.deepEqual(order, ['safe', 'scan', 'critical']);
    await flushAllSaves();
  });
});

test('cancelling an extraction queued behind a save never starts the scan or poisons closing', async () => {
  const saving = Promise.withResolvers<void>();
  let scans = 0;
  await usingBackend(async command => {
    if (command === 'cancel_request_jobs') return 0;
    if (command === 'update_flag') { await saving.promise; return { entry: { flag: 'safe' }, revision: 1, flaggedRecords: 1 }; }
    if (command === 'extract_values') scans += 1;
    assert.fail(`Unexpected command ${command}`);
  }, async backend => {
    const first = backend.updateFlag({ projectId: 'extract-cancel-queued', rowIndex: 0, flag: 'safe' });
    const scan = backend.extractValues({ ...request('extract-cancel-queued'), requestId: 'cancel-before-scan' });
    const checked = assert.rejects(scan, /Cancelled/);
    await backend.cancelRequest('cancel-before-scan');
    saving.resolve(); await Promise.all([first, checked]);
    assert.equal(scans, 0);
    await flushAllSaves();
  });
});

test('a failed annotation stops extraction before target resolution and remains a genuine save error', async () => {
  let scans = 0;
  await usingBackend(command => {
    if (command === 'update_flag') throw new Error('save failed');
    scans += 1; assert.fail(`Unexpected command ${command}`);
  }, async backend => {
    await assert.rejects(backend.updateFlag({ projectId: 'extract-failed-save', rowIndex: 0, flag: 'safe' }));
    await assert.rejects(backend.extractValues(request('extract-failed-save')), /Extraction stopped because an annotation could not be saved/);
    assert.equal(scans, 0);
    await assert.rejects(flushAllSaves(), /save or export failed/);
    await flushAllSaves();
  });
});

test('canceling a queued extraction leaves an unseen save failure for the next export', async () => {
  const saving = Promise.withResolvers<void>();
  const projectId = 'canceled-extraction-save-failure';
  let exports = 0;
  await usingBackend(async command => {
    if (command === 'cancel_request_jobs') return 0;
    if (command === 'update_flag') { await saving.promise; throw new Error('save failed'); }
    assert.equal(command, 'export_project');
    exports++;
    return { rows: 0, columns: [], columnIds: [], warnings: [] };
  }, async backend => {
    const writing = assert.rejects(backend.updateFlag({ projectId, rowIndex: 0, flag: 'safe' }), /save failed/);
    const scanning = assert.rejects(backend.extractValues({ ...request(projectId), requestId: 'cancelled' }), /Cancelled/);
    await backend.cancelRequest('cancelled');
    saving.resolve();
    await Promise.all([writing, scanning]);
    const exportArgs = { projectId, destination: '/chosen/flags.csv', flagFilter: 'safe' } as const;
    await assert.rejects(backend.exportProject(exportArgs), /Export stopped because an annotation could not be saved/);
    assert.equal(exports, 0);
    await backend.exportProject(exportArgs);
    assert.equal(exports, 1);
    await assert.rejects(flushAllSaves(), /save or export failed/);
  });
});
