import assert from 'node:assert/strict';
import { test } from 'node:test';
import { get } from 'svelte/store';
import { createFileDrop, DATA_PICKER_EXTENSIONS, UNSUPPORTED_DROP } from './fileDrop.ts';

function fixture() {
  let blocked: string | null = null;
  const selected: string[][] = [], notices: string[] = [];
  const decisions: [string, boolean][] = [];
  const drop = createFileDrop({ blocked: () => blocked,
    resolve: async (batch, accept) => { decisions.push([batch, accept]); return accept; },
    select: paths => selected.push(paths), notify: message => notices.push(message) });
  return { drop, selected, notices, decisions, block: (message: string | null) => { blocked = message; } };
}

test('native drops stage exactly the paths accepted by the native file check', async () => {
  const { drop, selected, notices } = fixture();
  const paths = ['/tmp/調査 one.CSV', 'C:\\logs\\two.JSONL', '/tmp/three.ndjson', '/tmp/four.json'];
  drop.handle({ type: 'enter', supported: 4, ignored: 0 });
  assert.deepEqual(get(drop.state), { supported: 4, ignored: 0, nonUtf8: 0, blocked: null });
  assert.deepEqual(selected, []);
  await drop.handle({ type: 'drop', batch: 'first', paths, ignored: 0 });
  assert.equal(get(drop.state), null);
  assert.deepEqual(selected, [paths]);
  assert.deepEqual(notices, []);
});

test('leave, Escape-style clear and disposal never change the pending selection', async () => {
  const { drop, selected } = fixture();
  for (const cancel of [() => drop.handle({ type: 'leave' }), () => drop.clear()]) {
    drop.handle({ type: 'enter', supported: 1, ignored: 0 });
    cancel(); assert.equal(get(drop.state), null);
  }
  drop.handle({ type: 'enter', supported: 1, ignored: 0 });
  drop.dispose();
  await drop.handle({ type: 'drop', batch: 'first', paths: ['one.csv'], ignored: 0 });
  assert.equal(get(drop.state), null);
  assert.deepEqual(selected, []);
});

test('unsupported files are reported and mixed drops stage only supported paths', async () => {
  const { drop, selected, notices } = fixture();
  drop.handle({ type: 'enter', supported: 0, ignored: 1 });
  assert.deepEqual(get(drop.state), { supported: 0, ignored: 1, nonUtf8: 0, blocked: null });
  await drop.handle({ type: 'drop', batch: 'first', paths: [], ignored: 1 });
  assert.deepEqual(selected, []);
  assert.equal(notices[0], UNSUPPORTED_DROP);
  await drop.handle({ type: 'drop', batch: 'first', paths: ['one.csv'], ignored: 1 });
  assert.deepEqual(selected, [['one.csv']]);
  assert.equal(notices[1], `1 unsupported item skipped. ${UNSUPPORTED_DROP}`);
});

test('non-UTF-8 dropped paths are reported separately from unsupported files', async () => {
  const { drop, selected, notices } = fixture();
  drop.handle({ type: 'enter', supported: 1, ignored: 0, nonUtf8: 1 });
  assert.deepEqual(get(drop.state), { supported: 1, ignored: 0, nonUtf8: 1, blocked: null });
  await drop.handle({ type: 'drop', batch: 'first', paths: ['one.csv'], ignored: 0, nonUtf8: 1 });
  assert.deepEqual(selected, [['one.csv']]);
  assert.equal(notices[0], '1 item has a path that cannot be represented as UTF-8 and will be skipped.');
  await drop.handle({ type: 'drop', batch: 'second', paths: [], ignored: 0, nonUtf8: 2 });
  assert.deepEqual(selected, [['one.csv']]);
  assert.equal(notices[1], '2 items have paths that cannot be represented as UTF-8 and will be skipped.');
});

test('the case-sensitive picker admits supported data extensions in mixed case', () => {
  const extensions = ['CsV', 'jSoN', 'JsOnL', 'NdJsOn'];
  for (const extension of extensions) assert.ok(DATA_PICKER_EXTENSIONS.includes(extension));
  assert.equal(new Set(DATA_PICKER_EXTENSIONS).size, 8 + 16 + 32 + 64);
  assert.deepEqual(new Set(DATA_PICKER_EXTENSIONS.map(extension => extension.toLowerCase())),
    new Set(['csv', 'json', 'jsonl', 'ndjson']));
});

test('busy, closing or dialog state is checked again at drop time', async () => {
  const { drop, selected, notices, decisions, block } = fixture();
  drop.handle({ type: 'enter', supported: 1, ignored: 0 });
  block('An import is already running.');
  drop.handle({ type: 'over' });
  assert.equal(get(drop.state)?.blocked, 'An import is already running.');
  block('Close the dialog before adding files.');
  await drop.handle({ type: 'drop', batch: 'first', paths: ['one.csv'], ignored: 0 });
  assert.deepEqual(notices, ['Close the dialog before adding files.']);
  assert.deepEqual(selected, []);
  assert.equal(get(drop.state), null);
  block(null);
  await drop.handle({ type: 'drop', batch: 'second', paths: ['one.csv'], ignored: 0 });
  assert.deepEqual(selected, [['one.csv']]);
  drop.release();
  assert.deepEqual(decisions, [['first', false], ['second', true], ['second', false]]);
});

test('a superseded approval cannot stage files or unlock a newer drop', async () => {
  const { drop, selected, decisions } = fixture();
  const first = drop.handle({ type: 'drop', batch: 'first', paths: ['old.csv'], ignored: 0 });
  const second = drop.handle({ type: 'drop', batch: 'second', paths: ['new.csv'], ignored: 0 });
  assert.equal(get(drop.pending), 'second');
  await Promise.all([first, second]);
  assert.deepEqual(selected, [['new.csv']]);
  assert.equal(get(drop.pending), null);
  assert.deepEqual(decisions, [['first', true], ['second', true], ['first', false]]);
});

test('a delayed drop approval cannot replace a picker selection or outlive disposal', async () => {
  for (const end of ['release', 'dispose'] as const) {
    const { drop, selected, decisions } = fixture();
    const pending = drop.handle({ type: 'drop', batch: 'first', paths: ['old.csv'], ignored: 0 });
    drop[end]();
    await pending;
    assert.deepEqual(selected, []);
    assert.equal(get(drop.pending), null);
    assert.deepEqual(decisions, [['first', true], ['first', false]]);
  }
});

test('over events neither activate an internal drag nor publish every mouse movement', () => {
  const { drop, block } = fixture();
  let changes = 0;
  const stop = drop.state.subscribe(() => changes++);
  drop.handle({ type: 'over' });
  drop.handle({ type: 'enter', supported: 0, ignored: 0 });
  assert.equal(changes, 1);
  drop.handle({ type: 'enter', supported: 1, ignored: 0 });
  for (let i = 0; i < 100; i++) drop.handle({ type: 'over' });
  assert.equal(changes, 2);
  block('Saving…');
  drop.handle({ type: 'over' });
  assert.equal(changes, 3);
  stop(); drop.dispose();
});
