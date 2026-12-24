import assert from 'node:assert/strict';
import { test } from 'node:test';
import { get } from 'svelte/store';
import { createIocEditor } from './iocEditor.ts';
import { flushAllSaves } from '../workspace/saveDrain.ts';
import { persistAndApplyIocRule } from './iocRules.ts';
import type { Backend, BulkAnnotateArgs } from '../backend';
import type { IocEntry, LoadProjectResponse } from '../types';

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}
const stored: IocEntry = { flag: 'critical', tag: 'review', query: 'message:beacon' };
const definitions = (entries: IocEntry[]) => entries.map(({ id: _, ...entry }) => entry);
function fixture(overrides: Partial<Backend> = {}, entries: IocEntry[] = [stored]) {
  const calls: Array<{ name: string; args: unknown }> = [];
  const saved: Array<{ projectId: string; entries: IocEntry[] }> = [];
  let project = { project: { meta: { id: 'case-a' } }, columns: ['c000001', 'c1'], iocs: structuredClone(entries) } as LoadProjectResponse;
  const api = {
    saveIocs: async args => { calls.push({ name: 'save', args: structuredClone(args) }); },
    importIocs: async args => { calls.push({ name: 'import', args }); return [{ ...stored, tag: 'imported', pendingApply: true }]; },
    exportIocs: async args => { calls.push({ name: 'export', args: structuredClone(args) }); },
    bulkApply: async args => { calls.push({ name: 'apply', args: structuredClone(args) }); return { updated: 2 }; },
    bulkUndo: async args => { calls.push({ name: 'undo', args }); return { updated: 2 }; },
    ...overrides,
  } as Backend;
  api.applyIocRule ??= (args, progress) => persistAndApplyIocRule(api, args, progress);
  const editor = createIocEditor({ backend: () => api, project: () => project,
    saved: (projectId, entries) => { saved.push({ projectId, entries }); if (project.project.meta.id === projectId) project.iocs = entries; },
  });
  editor.initialize('case-a', entries);
  return { editor, api, calls, saved, get project() { return project; },
    switchCase() {
      project = { ...project, project: { meta: { id: 'case-b' } } } as LoadProjectResponse;
      editor.initialize('case-b', []);
    } };
}

test('only the first IOC write replaces the damaged revision', async () => {
  const f = fixture({}, []);
  f.project.ioc_error = { message: 'Invalid rules', revision: 'damaged' };
  f.editor.addCell('c1', 'alpha', 'string');
  assert.equal(await f.editor.save(), true);
  const saves = f.calls.filter(call => call.name === 'save').map(call => call.args as { expected: unknown; entries: IocEntry[] });
  assert.equal(saves[0].expected, 'damaged');
  assert.deepEqual(saves[1].expected, saves[0].entries);
});

test('typed IOC drafts keep the type through edits, saving and bulk application', async () => {
  const f = fixture();
  const id = f.editor.addCell('c000001', '1', 'int');
  f.editor.updateCell(id, { column: 'c1', value: '2' });
  f.editor.selectForApply(id, true);
  await f.editor.save();
  assert.deepEqual(f.project.iocs.at(-1)?.cell, { column: 'c1', value: '2', kind: 'int' });
  const request = f.calls.find(call => call.name === 'apply')?.args as { condition: unknown };
  assert.deepEqual(request.condition, { kind: 'and', children: [
    { column: 'c1', op: 'eq', values: ['2'], negated: false },
    { column: 'c1', op: 'kind', values: ['int'], negated: false },
  ] });
});

test('a typed IOC edit cannot broaden or empty the match implicitly', async () => {
  const f = fixture();
  const id = f.editor.addCell('c1', 'alpha', 'string');
  f.editor.updateCell(id, { value: '1' });
  assert.equal(await f.editor.save(), true);
  const applied = f.calls.find(call => call.name === 'apply')!.args as BulkAnnotateArgs;
  assert.deepEqual(applied.condition, { kind: 'and', children: [
    { column: 'c1', op: 'eq', values: ['1'], negated: false },
    { column: 'c1', op: 'kind', values: ['string'], negated: false },
  ] });

  const numeric = f.editor.addCell('c1', '1', 'int');
  f.calls.length = 0;
  for (const value of ['word', '']) {
    f.editor.updateCell(numeric, { value });
    assert.equal(await f.editor.save(), false);
    assert.match(get(f.editor.state).error, /type int/);
  }
  assert.deepEqual(f.calls, []);
  f.editor.updateCell(numeric, { kind: 'string' });
  assert.equal(await f.editor.save(), true);
  assert.deepEqual(f.project.iocs.at(-1)?.cell, { column: 'c1', value: '', kind: 'string' });
});

test('IOC drafts retain edits and exact cell values until explicit Save or Discard', () => {
  const f = fixture();
  assert.equal(f.editor.hasUnsavedChanges(), false);
  const queryId = f.editor.add();
  assert.equal(get(f.editor.state).entries.at(-1)?.flag, 'critical');
  f.editor.update(queryId, 'query', 'host:evil');
  const value = '  "quoted" | -value:\\path\n18446744073709551615  ';
  assert.equal(f.editor.addCell('source column:"', value), queryId, 'a second Add returns the existing draft');
  assert.equal(get(f.editor.state).entries.length, 2);
  assert.equal(get(f.editor.state).entries.at(-1)?.query, 'host:evil');
  f.editor.discard();
  const cellId = f.editor.addCell('source column:"', value);
  f.editor.update(cellId, 'tag', 'triage');
  assert.deepEqual(get(f.editor.state).entries.at(-1)?.cell, { column: 'source column:"', value });
  f.editor.updateCell(cellId, { column: '__proto__', value: '' });
  assert.deepEqual(get(f.editor.state).entries.at(-1)?.cell, { column: '__proto__', value: '' });
  assert.equal(f.editor.hasUnsavedChanges(), true);
  assert.deepEqual(f.calls, [], 'creating or changing a rule must never annotate or save implicitly');
  f.editor.discard();
  assert.deepEqual(definitions(get(f.editor.state).entries), [stored]);
  assert.equal(f.editor.hasUnsavedChanges(), false);
  f.editor.dispose();
});

test('Save normalizes existing definitions without reapplying them', async () => {
  const f = fixture();
  const id = get(f.editor.state).entries[0].id!;
  f.editor.update(id, 'query', ' host:evil ');
  f.editor.update(id, 'tag', ' investigated ');
  assert.equal(await f.editor.save(), true);
  const entries = [{ ...stored, query: 'host:evil', tag: 'investigated' }];
  assert.deepEqual(f.calls, [{ name: 'save', args: { projectId: 'case-a', entries, expected: [stored] } }]);
  assert.deepEqual(f.saved, [{ projectId: 'case-a', entries }]);
  assert.equal(f.editor.hasUnsavedChanges(), false);
  assert.equal(get(f.editor.state).notice, 'Rules saved.');
  f.editor.update(get(f.editor.state).entries[0].id!, 'tag', 'new draft');
  assert.deepEqual(f.saved[0].entries, entries, 'subsequent drafts cannot mutate the saved snapshot');
  f.editor.dispose();
});

test('saving padding-only changes clears the draft without rewriting or applying the rule', async () => {
  const f = fixture();
  const id = get(f.editor.state).entries[0].id!;
  f.editor.update(id, 'tag', stored.tag + ' ');
  f.editor.update(id, 'query', ' ' + stored.query);
  assert.equal(await f.editor.save(), true);
  assert.equal(f.editor.hasUnsavedChanges(), false);
  assert.deepEqual(get(f.editor.state).entries, [{ ...stored, id }]);
  assert.deepEqual(f.calls, []);
  f.editor.dispose();
});

test('blanking a saved untagged rule cannot delete it during Save or omit it from Export', async () => {
  const untagged = { ...stored, tag: '' };
  const f = fixture({}, [untagged]);
  f.editor.update(get(f.editor.state).entries[0].id!, 'query', '');
  assert.equal(await f.editor.save(), false);
  assert.equal(await f.editor.exportFile('/rules.csv'), false);
  assert.match(get(f.editor.state).error, /IOC rule 1: Enter a query first/);
  assert.deepEqual(f.calls, []);
  assert.deepEqual(f.project.iocs, [untagged]);
  f.editor.discard();
  assert.deepEqual(definitions(get(f.editor.state).entries), [untagged]);
  f.editor.dispose();
});

test('a blank new draft does not prevent exporting the saved rules', async () => {
  const f = fixture();
  f.editor.add();
  assert.equal(await f.editor.exportFile('/rules.csv'), true);
  assert.deepEqual(f.calls, [{ name: 'export', args: {
    projectId: 'case-a', destination: '/rules.csv', entries: [stored], allowOverwrite: true,
  } }]);
  assert.equal(f.editor.hasUnsavedChanges(), true);
  f.editor.dispose();
});

test('Save & apply persists the new rule before applying just that rule, then clears its pending status', async () => {
  const f = fixture();
  const value = ' "full source"\n ';
  f.editor.addCell('c000001', value);
  assert.equal(await f.editor.save(), true);
  const newRule = { flag: 'critical', tag: '', query: '', cell: { column: 'c000001', value } };
  assert.deepEqual(f.calls.map(call => call.name), ['save', 'apply', 'save']);
  assert.deepEqual(f.calls[0].args, { projectId: 'case-a', expected: [stored], entries: [stored, { ...newRule, pendingApply: true }] });
  assert.deepEqual((f.calls[1].args as BulkAnnotateArgs).condition,
    { column: 'c000001', op: 'eq', values: [value], negated: false });
  assert.deepEqual(f.calls[2].args, { projectId: 'case-a', entries: [stored, newRule], expected: [stored, { ...newRule, pendingApply: true }] });
  assert.equal(f.editor.hasUnsavedChanges(), false);
  assert.equal(get(f.editor.state).notice, 'Rules saved. 2 rows annotated.');
  f.editor.dispose();
});

test('Export includes unsaved definitions while Import replaces the saved baseline without applying them', async () => {
  const exact = '  "quoted", C:\\Temp\\証拠\nsecond line  ';
  const imported: IocEntry[] = [
    { ...stored, tag: 'query,"調査"', query: 'c1:beacon', pendingApply: true },
    { flag: 'suspicious', tag: 'cell,"証拠"', query: '', cell: { column: 'c1', value: exact }, pendingApply: true },
  ];
  const f = fixture({ importIocs: async () => structuredClone(imported) });
  f.editor.addCell('c1', '');
  assert.equal(await f.editor.exportFile('/export.csv'), true);
  assert.equal(f.editor.hasUnsavedChanges(), true);
  assert.deepEqual(f.calls[0], { name: 'export', args: { projectId: 'case-a', destination: '/export.csv',
    entries: [stored, { flag: 'critical', tag: '', query: '', cell: { column: 'c1', value: '' } }], allowOverwrite: true } });
  assert.deepEqual(f.project.iocs, [stored]);
  assert.equal(await f.editor.importFile('/import.csv'), true);
  assert.deepEqual(definitions(get(f.editor.state).entries), imported);
  assert.equal(get(f.editor.state).applyId, null);
  assert.equal(f.editor.hasUnsavedChanges(), false);
  assert.deepEqual(f.saved[0], { projectId: 'case-a', entries: imported });
  f.editor.updateCell(get(f.editor.state).entries[1].id!, { column: 'c1', value: 'changed after restore' });
  f.editor.discard();
  assert.deepEqual(definitions(get(f.editor.state).entries), imported, 'Discard restores the imported mixed rule baseline and full exact text');
  assert.deepEqual(f.project.iocs, imported);
  f.editor.dispose();
});

test('a whitespace-only IOC cannot start a bulk change, even with a pasted next-line character', async () => {
  const f = fixture();
  const id = f.editor.add();
  for (const query of ['\u0085', ' \t\u0085 \uFEFF\u0085 ']) {
    f.editor.update(id, 'query', query);
    assert.equal(await f.editor.save(), false);
    assert.match(get(f.editor.state).error, /query/i);
    assert.deepEqual(f.calls, []);
  }
  f.editor.dispose();
});

test('an accepted Save & apply freezes its case and full literal through panel teardown and save drain', async () => {
  await flushAllSaves().catch(() => {});
  const reply = deferred<{ updated: number }>();
  const started = deferred<void>();
  let target: BulkAnnotateArgs | undefined;
  let permits: (() => boolean) | undefined;
  const f = fixture({ bulkApply: async (args, isCurrent) => {
    target = structuredClone(args); permits = isCurrent; started.resolve(); return reply.promise;
  } });
  const id = f.editor.addCell('c000001', '"literal" | -x:\\y\n');
  const applying = f.editor.save();
  assert.equal(f.editor.isBusy(), true);
  assert.equal(await f.editor.save(), false, 'a busy rule operation admits no second write');
  f.editor.updateCell(id, { column: 'different', value: 'changed' });
  await started.promise;
  f.editor.dispose();
  assert.equal(permits?.(), true, 'an accepted Apply survives panel/case disposal');
  assert.equal(target?.projectId, 'case-a');
  assert.equal(target?.flag, 'critical');
  assert.equal(target?.search, '');
  assert.deepEqual(target?.condition, { column: 'c000001', op: 'eq', values: ['"literal" | -x:\\y\n'], negated: false });
  let drained = false;
  const draining = flushAllSaves().then(() => { drained = true; });
  await Promise.resolve();
  assert.equal(drained, false);
  reply.resolve({ updated: 2 });
  assert.equal(await applying, true);
  await draining;
  assert.deepEqual(get(f.editor.state).entries, []);
});

test('late IOC saves and errors cannot replace another case draft or its saved definitions', async () => {
  for (const fails of [false, true]) {
    const reply = deferred<void>();
    const f = fixture({ saveIocs: () => reply.promise });
    f.editor.update(get(f.editor.state).entries[0].id!, 'tag', 'old draft');
    const saving = f.editor.save();
    f.switchCase();
    const nextId = f.editor.add();
    f.editor.update(nextId, 'query', 'new-case-only');
    if (fails) reply.reject(new Error('old case write failed')); else reply.resolve();
    assert.equal(await saving, !fails);
    assert.deepEqual(f.saved, []);
    assert.equal(get(f.editor.state).entries[0].query, 'new-case-only');
    assert.equal(get(f.editor.state).error, '');
    assert.equal(f.editor.isBusy(), false);
    f.editor.dispose();
  }
});

test('failed rule saves keep the editable draft for retry and invalid rules never start a write', async () => {
  const f = fixture({ saveIocs: async () => { throw new Error('disk full'); } });
  const id = get(f.editor.state).entries[0].id!;
  f.editor.update(id, 'tag', 'draft');
  assert.equal(await f.editor.save(), false);
  assert.equal(f.editor.hasUnsavedChanges(), true);
  assert.equal(get(f.editor.state).error, 'disk full');
  f.editor.discard();
  assert.deepEqual(definitions(get(f.editor.state).entries), [stored]);
  const invalid = f.editor.add();
  f.editor.update(invalid, 'query', '|');
  assert.equal(await f.editor.save(), false);
  assert.deepEqual(f.calls, []);
  assert.equal(f.saved.length, 0);
  f.editor.dispose();
});

test('unavailable cell columns cannot be saved, exported or applied until corrected', async () => {
  const f = fixture();
  const id = f.editor.addCell('other-case-column', 'source value');
  assert.equal(await f.editor.save(), false);
  assert.equal(await f.editor.exportFile('/rules.csv'), false);
  assert.match(get(f.editor.state).error, /column is unavailable/);
  assert.deepEqual(f.calls, []);
  f.editor.updateCell(id, { column: 'c1', value: 'source value' });
  assert.equal(await f.editor.save(), true);
  assert.deepEqual(f.saved[0].entries[1].cell, { column: 'c1', value: 'source value' });
  f.editor.dispose();
});

test('Save & apply runs exactly one selected imported rule, and Undo restores its annotations', async () => {
  const imported = [{ ...stored, pendingApply: true }, { ...stored, tag: 'chosen', pendingApply: true }];
  const f = fixture({ importIocs: async () => imported });
  assert.equal(await f.editor.importFile('/import.csv'), true);
  const [first, second] = get(f.editor.state).entries;
  assert.equal(get(f.editor.state).applyId, null);
  f.editor.selectForApply(first.id!, true);
  f.editor.selectForApply(second.id!, true);
  assert.equal(get(f.editor.state).applyId, second.id);
  assert.equal(f.editor.hasUnsavedChanges(), true);
  assert.equal(await f.editor.save(), true);
  assert.equal(await f.editor.undo(), true);
  assert.deepEqual(f.calls.map(call => call.name), ['save', 'apply', 'save', 'undo']);
  const args = f.calls[1].args as BulkAnnotateArgs;
  assert.equal(args.target, 'filtered');
  assert.equal(args.projectId, 'case-a');
  assert.equal(args.search, stored.query);
  assert.deepEqual(args.searchColumns, []);
  assert.equal(args.flagFilter, 'all');
  assert.deepEqual(args.add_tags, ['chosen']);
  assert.equal(f.editor.hasUnsavedChanges(), false);
  const [unapplied, applied] = get(f.editor.state).entries;
  assert.equal(unapplied.pendingApply, true);
  assert.equal(applied.pendingApply, undefined);
  assert.equal(get(f.editor.state).applyId, null, 'Undo does not automatically rearm the registered rule');
  f.editor.dispose();
});

test('reapplying saved definitions ignores field order and does not report an edit', async () => {
  const f = fixture({}, [{ query: stored.query, tag: stored.tag, flag: stored.flag }]);
  const existing = get(f.editor.state).entries[0];
  assert.equal(existing.pendingApply, undefined);
  assert.equal(get(f.editor.state).applyId, null);
  f.editor.selectForApply(existing.id!, true);
  assert.equal(get(f.editor.state).applyId, existing.id);
  assert.equal(await f.editor.save(), true);
  assert.deepEqual(f.calls.map(call => call.name), ['save', 'apply']);
  assert.equal(get(f.editor.state).notice, '2 rows annotated.');
  assert.equal(get(f.editor.state).entries[0].pendingApply, undefined);
  assert.equal(get(f.editor.state).applyId, null);
  f.editor.dispose();
});

test('saving with the new rule unchecked retains a pending rule without annotating', async () => {
  const f = fixture();
  const newId = f.editor.addCell('c000001', 'literal');
  assert.equal(get(f.editor.state).applyId, newId);
  f.editor.selectForApply(newId, false);
  assert.equal(await f.editor.save(), true);
  assert.deepEqual(f.calls.map(call => call.name), ['save']);
  const pending = get(f.editor.state).entries.at(-1)!;
  assert.equal(pending.pendingApply, true);
  f.editor.remove(pending.id!);
  const restored = f.editor.addCell('c000001', 'literal');
  f.editor.selectForApply(restored, false);
  assert.equal(await f.editor.save(), true);
  assert.equal(f.editor.hasUnsavedChanges(), false);
  assert.equal(get(f.editor.state).entries.at(-1)?.pendingApply, true);
  assert.equal(f.calls.length, 1);
  f.editor.dispose();
});

test('if automatic application fails, the saved pending rule remains selectable for retry', async () => {
  const f = fixture({ bulkApply: async () => { throw new Error('target unavailable'); } });
  f.editor.addCell('c000001', 'literal');
  assert.equal(await f.editor.save(), false);
  assert.match(get(f.editor.state).error, /Rules saved\. Apply failed: target unavailable/);
  const pending = get(f.editor.state).entries.at(-1)!;
  assert.equal(pending.pendingApply, true);
  assert.equal(f.editor.hasUnsavedChanges(), false);
  f.editor.selectForApply(pending.id!, true);
  f.api.bulkApply = async () => ({ updated: 1 });
  assert.equal(await f.editor.save(), true);
  assert.equal(get(f.editor.state).entries.at(-1)?.pendingApply, undefined);
  f.editor.dispose();
});

test('stale pending rules fail before annotating and keep the draft', async () => {
  const f = fixture({ saveIocs: async () => { throw new Error('IOC rules changed.'); } }, [{ ...stored, pendingApply: true }]);
  const id = get(f.editor.state).entries[0].id!;
  f.editor.selectForApply(id, true);
  assert.equal(await f.editor.save(), false);
  assert.deepEqual(f.calls, []);
  assert.equal(get(f.editor.state).applyId, id);
  assert.match(get(f.editor.state).error, /IOC rules changed/);
  f.editor.dispose();
});

test('a failed apply-status write reports committed annotations without leaving the rule armed', async () => {
  const f = fixture({ saveIocs: async ({ entries }) => {
    if (!entries[0].pendingApply) throw new Error('disk full');
  } }, [{ ...stored, pendingApply: true }]);
  const id = get(f.editor.state).entries[0].id!;
  f.editor.selectForApply(id, true);
  assert.equal(await f.editor.save(), false);
  assert.deepEqual(f.calls.map(call => call.name), ['apply']);
  assert.match(get(f.editor.state).error, /2 rows annotated\. Could not save the rule's apply status: disk full/);
  assert.equal(get(f.editor.state).applyId, null);
  assert.equal(get(f.editor.state).entries[0].pendingApply, true);
  assert.equal(f.editor.hasUnsavedChanges(), false);
  f.editor.dispose();
});

test('a rejected apply-status save remains an expected storage rejection', async () => {
  await flushAllSaves().catch(() => {});
  const f = fixture({ saveIocs: async ({ entries }) => {
    if (!entries[0].pendingApply) throw { rejection: 'Project not found.' };
  } }, [{ ...stored, pendingApply: true }]);
  const id = get(f.editor.state).entries[0].id!;
  f.editor.selectForApply(id, true);
  assert.equal(await f.editor.save(), false);
  assert.match(get(f.editor.state).error,
    /2 rows annotated\. Could not save the rule's apply status: Project not found\./);
  assert.equal(get(f.editor.state).applyId, null);
  await flushAllSaves();
  f.editor.dispose();
});

test('IOC actions report zero changed rows', async () => {
  const f = fixture({ bulkApply: async () => ({ updated: 0 }), bulkUndo: async () => ({ updated: 0 }) });
  f.editor.addCell('c000001', '');
  assert.equal(await f.editor.save(), true);
  assert.equal(get(f.editor.state).notice, 'Rules saved. 0 rows annotated.');
  assert.equal(await f.editor.undo(), true);
  assert.equal(get(f.editor.state).notice, '0 rows restored.');
  f.editor.dispose();
});
