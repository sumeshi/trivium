import assert from 'node:assert/strict';
import { test } from 'node:test';
import { get } from 'svelte/store';
import { createProjectController } from '../stores/projects.ts';
import { isSourceLog } from '../analysis/logs.ts';
import type { Backend } from '../backend.ts';
import type { ProjectSummary, LoadProjectResponse } from '../types.ts';

function summary(id: string): ProjectSummary {
  return { meta: { description: null, source_sha256: null, source_format: null, source_size: null, source_path: null, created_with_version: "0.8.0", has_json_types: false, columns: [], id, name: id, source_file_name: `${id}.csv`, created_at: '2026-11-16',
    total_records: 3, flagged_records: 0 } };
}
function detail(id: string): LoadProjectResponse {
  return { project: summary(id), columns: ['c1'], column_max_chars: {}, column_kinds: {},
    iocs: [] };
}
function fixture(overrides: Partial<Backend> = {}) {
  const loaded: string[] = [], deleted: string[] = [];
  const backend = { listProjects: async () => ({ projects: [summary('source')], warnings: [] }),
    loadProject: async (id: string) => { loaded.push(id); return detail(id); },
    deleteProject: async (id: string) => { deleted.push(id); }, ...overrides } as Backend;
  const controller = createProjectController(backend);
  const temporaryIds = () => get(controller.state).projects.filter(project => project.temporary).map(project => project.meta.id);
  return { controller, loaded, deleted, temporaryIds };
}

test('generated CSVs open in the ordinary controller and survive Recent refreshes', async () => {
  const f = fixture();
  await f.controller.loadProjects(); await f.controller.selectProject('source');
  await f.controller.adoptTemporaryProject(summary('extract'), true);
  f.controller.updateSummary({ projectId: 'extract', flagged: 2 });
  await f.controller.loadProjects(true);
  const state = get(f.controller.state);
  assert.equal(state.selectedProjectId, 'extract');
  assert.equal(state.projectDetail!.project.meta.id, 'extract');
  assert.equal(state.projects.find(project => project.meta.id === 'extract')?.meta.flagged_records, 2);
  assert.deepEqual(state.openProjectIds, ['source', 'extract']);
  assert.deepEqual(state.projects.filter(isSourceLog).map(project => project.meta.id), ['source']);
  assert.deepEqual(f.loaded, ['source', 'extract']);
  await f.controller.closeProject('source');
  const { projects, openProjectIds } = get(f.controller.state);
  assert.equal(projects.filter(project => openProjectIds.includes(project.meta.id)).some(isSourceLog), false);
  f.controller.dispose();
});

test('inactive generated CSVs retain only summaries and do not steal the current tab', async () => {
  const f = fixture();
  await f.controller.selectProject('source');
  const original = summary('extract');
  await f.controller.adoptTemporaryProject(original, false);
  original.meta.name = 'changed outside';
  assert.equal(get(f.controller.state).selectedProjectId, 'source');
  assert.deepEqual(f.loaded, ['source']);
  assert.equal(get(f.controller.state).projects.find(project => project.meta.id === 'extract')!.meta.name, 'extract');
  f.controller.dispose();
});

test('deleting a generated tab waits for teardown and forgets it only after successful deletion', async () => {
  let succeeds = false, teardown = false;
  const f = fixture({ deleteProject: async id => {
    assert.equal(id, 'extract'); assert.ok(teardown);
    if (!succeeds) throw new Error('Could not remove generated data.');
  } });
  await f.controller.selectProject('source');
  await f.controller.adoptTemporaryProject(summary('extract'), true);
  await assert.rejects(f.controller.deleteProject('extract', async () => { teardown = true; }), /Could not remove/);
  assert.deepEqual(f.temporaryIds(), ['extract']);
  assert.ok(get(f.controller.state).openProjectIds.includes('extract'));
  assert.equal(get(f.controller.state).selectedProjectId, 'extract');
  succeeds = true;
  await f.controller.deleteProject('extract', async () => { teardown = true; });
  await f.controller.loadProjects(true);
  assert.deepEqual(f.temporaryIds(), []);
  assert.deepEqual(get(f.controller.state).openProjectIds, ['source']);
  assert.ok(!get(f.controller.state).projects.some(project => project.meta.id === 'extract'));
  f.controller.dispose();
});

test('normal close removes inactive generated CSVs before the flushed active one without loading a new case', async () => {
  const f = fixture();
  await f.controller.selectProject('source');
  await f.controller.adoptTemporaryProject(summary('active'), true);
  await f.controller.adoptTemporaryProject(summary('inactive'), false);
  const loads = [...f.loaded];
  await f.controller.cleanupTemporaryProjects(async () => {});
  assert.deepEqual(f.deleted, ['inactive', 'active']);
  assert.deepEqual(f.loaded, loads);
  assert.deepEqual(f.temporaryIds(), []);
  assert.deepEqual(get(f.controller.state).openProjectIds, ['source']);
  assert.equal(get(f.controller.state).selectedProjectId, null);
  f.controller.dispose();
});

test('failed close cleanup retains its generated case and tab for a later retry', async () => {
  const f = fixture({ deleteProject: async () => { throw new Error('Storage is unavailable.'); } });
  await f.controller.adoptTemporaryProject(summary('extract'), true);
  await assert.rejects(f.controller.cleanupTemporaryProjects(), /Storage is unavailable/);
  assert.deepEqual(f.temporaryIds(), ['extract']);
  assert.equal(get(f.controller.state).selectedProjectId, 'extract');
  assert.ok(get(f.controller.state).openProjectIds.includes('extract'));
  f.controller.dispose();
});

test('normal close retries an unpublished generated result without opening a tab', async () => {
  let storageAvailable = false;
  const attempts: string[] = [];
  const f = fixture({ deleteProject: async id => {
    attempts.push(id);
    if (!storageAvailable) throw new Error('Storage is unavailable.');
  } });
  await f.controller.loadProjects();
  await f.controller.selectProject('source');
  await assert.rejects(f.controller.discardTemporaryProject('late'), /Storage is unavailable/);
  assert.deepEqual(get(f.controller.state).openProjectIds, ['source']);
  assert.deepEqual(get(f.controller.state).projects.map(project => project.meta.id), ['source']);
  await assert.rejects(f.controller.cleanupTemporaryProjects(), /Storage is unavailable/);
  storageAvailable = true;
  await f.controller.cleanupTemporaryProjects();
  await f.controller.cleanupTemporaryProjects();
  assert.deepEqual(attempts, ['late', 'late', 'late']);
  assert.deepEqual(get(f.controller.state).openProjectIds, ['source']);
  assert.equal(get(f.controller.state).selectedProjectId, 'source');
  f.controller.dispose();
});
