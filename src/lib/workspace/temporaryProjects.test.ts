import assert from 'node:assert/strict';
import { test } from 'node:test';
import { get } from 'svelte/store';
import { createProjectController } from '../stores/projects.ts';
import { isSourceLog } from '../analysis/logs.ts';
import type { Backend } from '../backend.ts';
import { workspaceDetail } from '../../../tests/ui/projectFixture.ts';

const detail = (id: string) => workspaceDetail(id, 3, `${id}.csv`);
const summary = (id: string) => detail(id).project;

function fixture(overrides: Partial<Backend> = {}) {
  const loaded: string[] = [];
  const backend = { listProjects: async () => ({ projects: [summary('source')], warnings: [] }),
    loadProject: async (id: string) => { loaded.push(id); return detail(id); },
    ...overrides } as Backend;
  const controller = createProjectController(backend);
  const temporaryIds = () => get(controller.state).projects.filter(project => project.temporary).map(project => project.meta.id);
  return { controller, loaded, temporaryIds };
}

test('generated CSVs open in the ordinary controller and survive Recent refreshes', async () => {
  const f = fixture();
  await f.controller.loadProjects(); await f.controller.selectProject('source');
  await f.controller.adoptTemporaryProject(summary('extract'));
  await f.controller.selectProject('extract');
  f.controller.updateFlagCount('extract', 2);
  await f.controller.loadProjects(true);
  const state = get(f.controller.state);
  assert.equal(state.selectedProjectId, 'extract');
  assert.equal(state.projectDetail!.project.meta.id, 'extract');
  assert.equal(state.projects.find(project => project.meta.id === 'extract')?.meta.flagged_records, 2);
  assert.deepEqual(state.openProjectIds, ['source', 'extract']);
  assert.deepEqual(state.projects.filter(isSourceLog).map(project => project.meta.id), ['source']);
  assert.deepEqual(f.loaded, ['source', 'extract']);
  await f.controller.closeProjects(['source']);
  const { projects, openProjectIds } = get(f.controller.state);
  assert.equal(projects.filter(project => openProjectIds.includes(project.meta.id)).some(isSourceLog), false);
  f.controller.dispose();
});

test('inactive generated CSVs retain only summaries without interrupting Recent or switching tabs', async () => {
  const f = fixture();
  await f.controller.selectProject('source');
  const original = summary('extract');
  const refreshing = f.controller.loadProjects();
  await f.controller.adoptTemporaryProject(original);
  original.meta.name = 'changed outside';
  await refreshing;
  assert.deepEqual(get(f.controller.state).projects.filter(isSourceLog).map(project => project.meta.id), ['source']);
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
  await f.controller.adoptTemporaryProject(summary('extract'));
  await f.controller.selectProject('extract');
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
