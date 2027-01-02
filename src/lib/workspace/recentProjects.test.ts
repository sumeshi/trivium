import assert from 'node:assert/strict';
import { test } from 'node:test';
import { logLabels, logTitle } from '../utils/logLabels.ts';
import { renderTemplate, runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('recent and tab titles keep identity suffixes outside escaped filenames', () => {
  const logs = ['first', 'second'].map(id => ({ id, name: 'au\u200bdit.csv' }));
  logs.push({ id: 'third', name: 'audit.csv' });
  const labels = logLabels(logs);
  assert.deepEqual(logTitle(logs[0], labels), {
    name: '"au\\u200bdit.csv"', suffix: ' [first]', label: '"au\\u200bdit.csv" [first]',
  });
  assert.equal(logTitle(logs[2], labels).label, 'audit.csv');
  assert.equal(labels.get('first'), 'au\u200bdit.csv [first]');
});

test('recent project cards use valid phrasing content inside the action button', async () => {
  const render = await renderTemplate('app/RecentProjects', source => source.replace(/import (PanelAction|ReloadAction|ResultPager) from [^;]+;/g,
    'const $1 = ($renderer, props) => { $renderer.push(`<button class="icon-button" aria-label="${props.label}"></button>`); };'));
  const html = render({
    projects: [{ meta: {
      id: 'case-1', name: 'case.csv', total_records: 3, flagged_records: 1,
      created_at: '2026-01-01T00:00:00Z', description: 'Network capture ' + 'x'.repeat(53) + '🔑',
    } }],
    recentLabels: new Map(), selectedProjectId: null, deleteErrors: new Map(),
    deletingProjectIds: new Set(), isLoadingProjects: false, projectsError: '',
  });
  const button = html.match(/<button[^>]*class="project-card[^"]*"[^>]*>([\s\S]*?)<\/button>/)?.[1];
  assert.ok(button, 'a project card button is rendered');
  assert.match(button, /case\.csv/);
  assert.match(button, /<span class="project-desc[^"]*">Network capture x{53}…<\/span>/);
  assert.doesNotMatch(button, /<(?:button|a|input|select|textarea|div|p|section|ul|ol|li|h[1-6])\b/i);
});

test('Recent pages only the cards and retains checked projects after a partial deletion', () => runSvelteTest(String.raw`
const Recent = await compileHeadless('app/RecentProjects');
const projects = Array.from({ length: 201 }, (_, i) => ({ meta: { id: String(i) } }));
const recent = await mountHeadless(Recent, { projects, deletingProjectIds: new Set() });
const state = () => recent.$capture_state();
try {
  assert.equal(state().page.length, 100);
  recent.$set({ selected: new Set(state().available) });
  await state().movePage(1);
  state().toggle('100', false);
  await state().movePage(1);
  assert.deepEqual(state().page, projects.slice(200));
  assert.equal(state().checked.length, 200);
  assert.ok(!state().checked.includes('100'));

  recent.$set({ deletingProjectIds: new Set(state().checked) });
  await tick();
  assert.deepEqual(state().available, ['100']);
  recent.$set({ projects: [projects[1], projects[100]], deletingProjectIds: new Set() });
  await tick();
  assert.equal(state().offset, 0);
  assert.deepEqual(state().checked, ['1']);
  recent.$set({ projects });
  await tick();
  assert.equal(state().offset, 0, 'a refresh stays on the clamped page');
  assert.deepEqual(state().checked, ['1'], 'removed projects cannot regain a check on refresh');
} finally { recent.$destroy(); }
`));
