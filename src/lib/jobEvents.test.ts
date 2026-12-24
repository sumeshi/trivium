import { test } from 'node:test';
import { runSvelteTest } from '../../tests/ui/headlessSvelte.ts';

test('job event listeners deliver started, progress, and finished payloads until disposed', () => runSvelteTest(String.raw`
const { mockIPC, clearMocks } = await import('@tauri-apps/api/mocks');
const { emit } = await import('@tauri-apps/api/event');
const { listenToJobEvents } = await import('./src/lib/jobEvents.ts');
const events = [];
mockIPC(command => { throw Error('Unexpected IPC ' + command); }, { shouldMockEvents: true });
const dispose = await listenToJobEvents({
  onStarted: job => events.push(['started', job.id, job.requestId]),
  onProgress: progress => events.push(['progress', progress.id, progress.done, progress.total, progress.message]),
  onFinished: job => events.push(['finished', job.id]),
});
const job = { id: 7, kind: 'extract', projectId: 'case', requestId: 'owner' };
await emit('trivium:job-started', job);
await emit('trivium:job-progress', { id: 7, kind: 'extract', done: 2, total: 5, message: 'Scanning' });
await emit('trivium:job-finished', job);
assert.deepEqual(events, [
  ['started', 7, 'owner'],
  ['progress', 7, 2, 5, 'Scanning'],
  ['finished', 7],
]);
dispose();
await emit('trivium:job-progress', { id: 7, kind: 'extract', done: 3, total: 5, message: null });
assert.equal(events.length, 3, 'disposed listeners must not receive later events');
clearMocks();
`));

test('mounting App installs close, job progress, and file drop listeners before projects load', () => runSvelteTest(String.raw`
const { get } = await import('svelte/store');
const { mockIPC, mockWindows, clearMocks } = await import('@tauri-apps/api/mocks');
const { emit } = await import('@tauri-apps/api/event');
const { toast } = await import('./src/lib/utils/toast.ts');
const commands = [];
mockWindows('main');
mockIPC((command, args) => {
  commands.push(command);
  if (command === 'list_projects') return { projects: [], warnings: [] };
  if (command === 'app_close_requested') return false;
  if (command === 'extract_values') return new Promise(() => {});
  if (command === 'cancel_request_jobs') return 0;
  if (command === 'load_wallpaper') return null;
  if (command.startsWith('plugin:')) return null;
  throw Error('Unexpected IPC ' + command);
}, { shouldMockEvents: true });
globalThis.__annotations = (await import('./src/lib/annotations/annotationVersions.ts')).annotationVersions;
const App = await compileHeadless('../../App');
const app = await mountHeadless(App);
const settle = async () => {
  for (let step = 0; step < 8; step += 1) {
    await new Promise(resolve => setImmediate(resolve));
    await tick();
  }
};
await settle();
const state = app.$capture_state();
assert.equal(state.closeReady, true, 'the close listener enables the mounted app');
assert.equal(state.closeListenerError, '');
assert.deepEqual(commands.filter(command => command === 'app_close_requested').length, 1);
assert.deepEqual(commands.filter(command => command === 'list_projects').length, 1);
assert.equal(get(toast), null, 'all mount-time listeners registered without an error toast');

const extraction = state.startExtraction({
  sourceName: 'source.csv',
  request: {
    projectId: 'case', columns: ['c1'], scope: 'filtered',
    format: { schemaVersion: 1, id: 'ipv4', name: 'IPv4', pattern: '[0-9.]+' },
  },
});
await settle();
const pending = get(state.extractState).pending;
assert.ok(pending, 'the started extraction owns pending progress');
assert.ok(commands.includes('extract_values'));
await emit('trivium:job-started', { id: 42, kind: 'extract', projectId: 'case', requestId: pending.requestId });
await tick();
assert.equal(get(state.extractState).pending.jobId, 42, 'App routes started events into the active extraction');
await emit('trivium:job-progress', { id: 42, kind: 'extract', done: 3, total: 10, message: 'Halfway' });
await tick();
const progress = get(state.extractState).pending;
assert.deepEqual([progress.jobId, progress.done, progress.total, progress.message], [42, 3, 10, 'Halfway']);
app.$destroy();
void extraction;
clearMocks();
`));
