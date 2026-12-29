import assert from 'node:assert/strict';
import test from 'node:test';
import { get } from 'svelte/store';
import type { GetCellResult, GetRowCellsResult } from '../backend';
import { COLUMN_BLOCK, FULL_COLUMN_LIMIT } from '../columns/columnWindow.ts';
import type { Cell } from '../types';
import { createRowDetails, detailCopyValue, detailFilterValue } from './rowDetails.ts';
import type { DetailField } from './rowDetails';
import { createConditionState } from '../stores/condition.ts';

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const full = (text: string): GetCellResult => ({ text, kind: 'string', truncated: false, length: text.length });
const target = { projectId: 'case-a', rowIndex: 91, columnId: 'focus' };
const source = (text: string, truncated = false): Cell => ({ ...full(text), truncated });

function loaded(fields: ReadonlyMap<string, DetailField>, column: string): GetCellResult {
  const field = fields.get(column);
  assert.equal(field?.state, 'loaded');
  if (field?.state !== 'loaded') throw new Error('field is not loaded');
  return field.value;
}

test('a viewport batches missing and truncated fields, skips exact cells and drops crossed viewports', async () => {
  let fields: ReadonlyMap<string, DetailField> = new Map();
  const calls: (readonly string[])[] = [];
  const first = Promise.withResolvers<GetRowCellsResult>();
  const loader = createRowDetails({
    cancel() {}, changed(next) { fields = next; },
    async read(request, columns) {
      assert.deepEqual(request, target);
      calls.push(columns);
      return calls.length === 1 ? first.promise : { last: full('last value') };
    },
  });
  const bigint = '18446744073709551615';
  const nanos = '2026-11-12T00:00:00.123456789Z';
  loader.load(target, {
    bigint: source(bigint), nanos: source(nanos), focus: source('preview', true), hidden: source('preview', true),
  });
  assert.deepEqual(calls, []);
  loader.setVisible(['focus', 'bigint', 'nanos', 'wide']);
  loader.setVisible(['crossed']);
  loader.setVisible(['wide', 'last']);
  assert.deepEqual(calls, [['focus', 'wide']]);
  assert.equal(loaded(fields, 'bigint').text, bigint);
  assert.equal(detailCopyValue(loaded(fields, 'nanos')), nanos);
  const exact = 'very long "quoted" value\n' + 'x'.repeat(1024);
  first.resolve({ focus: full(exact), wide: full('all wide text') });
  await turn();
  assert.equal(detailFilterValue(loaded(fields, 'focus')), exact);
  assert.equal(loaded(fields, 'wide').text, 'all wide text');
  assert.equal(loaded(fields, 'last').text, 'last value');
  loader.setVisible(['focus', 'wide', 'last']);
  assert.deepEqual(calls, [['focus', 'wide'], ['last']]);
  loader.dispose(); assert.equal(fields.size, 0);
});

test('Tab follows column order through unloaded fields, missing values and nulls', async () => {
  const columns = Array.from({ length: 512 }, (_, i) => String(i));
  const calls: string[][] = [];
  const updates: number[] = [];
  const loader = createRowDetails({
    cancel() {}, changed(fields) { updates.push(fields.size); },
    async read(_, ids) {
      calls.push([...ids]);
      return Object.fromEntries(ids.map(id => [id, id === '510' ? { ...full(''), kind: 'null' }
        : id === '509' ? full('') : { ...full(''), kind: 'missing' }]));
    },
  });
  loader.load(target, { '31': source('last projected value') });
  const current = () => true;
  assert.equal(await loader.nextAction(columns, 511, -1, true, current), '510');
  assert.equal(await loader.nextAction(columns, 511, -1, false, current), '509');
  assert.equal(await loader.nextAction(columns, 508, 1, true, current), '509');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].length, COLUMN_BLOCK);
  updates.length = 0;
  assert.equal(await loader.nextAction(columns, 508, -1, true, current), '31');
  assert.deepEqual(updates, [columns.length], 'one update includes all fields visited during the scan');
  assert.ok(calls.length <= 2 + Math.ceil(columns.length / FULL_COLUMN_LIMIT));
  assert.ok(calls.every(ids => ids.length <= FULL_COLUMN_LIMIT));
  loader.dispose();
});

test('switching or closing a row cancels reads, clears full values, and rejects late replies', async () => {
  let fields: ReadonlyMap<string, DetailField> = new Map();
  let cancelled = 0;
  const old = Promise.withResolvers<GetRowCellsResult>(), next = Promise.withResolvers<GetRowCellsResult>();
  const calls: Array<{ projectId: string; rowIndex: number }> = [];
  const loader = createRowDetails({
    changed(value) { fields = value; }, cancel() { cancelled += 1; },
    read(request) { calls.push(request); return request.projectId === 'case-a' ? old.promise : next.promise; },
  });
  loader.load(target, {});
  loader.setVisible(['focus']);
  const moving = loader.nextAction(['focus'], 0, 1, true, () => true);
  loader.load({ projectId: 'case-b', rowIndex: 8, columnId: 'focus' }, {});
  loader.setVisible(['focus']);
  old.resolve({ focus: full('obsolete case-a value') }); await turn();
  assert.equal(await moving, undefined, 'a pending Tab cannot move focus in the replacement row');
  assert.equal(fields.has('focus'), false);
  next.resolve({ focus: full('case-b value') }); await turn();
  assert.equal(loaded(fields, 'focus').text, 'case-b value');
  loader.clear(); assert.equal(fields.size, 0);
  loader.dispose();
  loader.load(target, {});
  loader.setVisible(['focus']);
  assert.equal(fields.size, 0);
  assert.equal(calls.length, 2);
  assert.ok(cancelled >= 3);
});

test('failed or truncated full reads never fall back to a preview and retry only that field', async () => {
  let fields: ReadonlyMap<string, DetailField> = new Map();
  let attempts = 0;
  const loader = createRowDetails({
    changed(next) { fields = next; }, cancel() {},
    async read(_, columns): Promise<GetRowCellsResult> {
      assert.deepEqual(columns, attempts ? ['focus'] : ['focus', 'peer']);
      attempts += 1;
      if (attempts === 1) return { peer: full('complete peer') };
      if (attempts === 2) throw new Error('read failed');
      if (attempts === 3) return { focus: source('incomplete', true) };
      return { focus: full('exact fetched value') };
    },
  });
  loader.load(target, { focus: source('preview', true) });
  loader.setVisible(['focus', 'peer']);
  await turn();
  assert.equal(loaded(fields, 'peer').text, 'complete peer');
  assert.equal(fields.get('focus')?.state, 'error');
  loader.retry('focus');
  await turn();
  assert.equal(fields.get('focus')?.state, 'error');
  assert.equal(detailCopyValue(undefined), null);
  loader.retry('focus'); await turn();
  assert.equal(fields.get('focus')?.state, 'error');
  loader.retry('focus'); await turn();
  assert.equal(loaded(fields, 'focus').text, 'exact fetched value');
  assert.equal(attempts, 4);
  loader.dispose();
});

test('null, missing, empty and exact field filters keep their distinct meanings and preserve OR', () => {
  const explicitNull: GetCellResult = { text: null, kind: 'null', truncated: false, length: null };
  const missing: GetCellResult = { text: null, kind: 'missing', truncated: false, length: null };
  assert.equal(detailCopyValue(explicitNull), 'null');
  assert.equal(detailCopyValue(missing), null);
  assert.equal(detailFilterValue(explicitNull), null);
  assert.equal(detailFilterValue(missing), null);
  assert.equal(detailCopyValue(full('')), '');
  assert.equal(detailFilterValue(full('')), '');
  const conditions = createConditionState();
  conditions.conditionTree.set({ type: 'group', id: 'root', kind: 'or', collapsed: false, children: [
    { type: 'condition', id: 'a', column: 'host', op: 'eq', value: 'alpha', negated: false },
    { type: 'condition', id: 'b', column: 'host', op: 'eq', value: 'beta', negated: false },
  ] });
  const exact = 'c:\\evidence:"raw"\n' + '9'.repeat(400);
  conditions.addFilterCondition('message', 'ne', detailFilterValue(full(exact))!);
  const payload = get(conditions.conditionPayload);
  assert.ok(payload && 'kind' in payload);
  assert.equal(payload.kind, 'and');
  assert.deepEqual(payload.children[0], { kind: 'or', children: [
    { column: 'host', op: 'eq', values: ['alpha'], negated: false },
    { column: 'host', op: 'eq', values: ['beta'], negated: false },
  ] });
  assert.deepEqual(payload.children[1], { column: 'message', op: 'ne', values: [exact], negated: false });
});
