import assert from 'node:assert/strict';
import { test } from 'node:test';
import { logLabels, logTitle } from '../utils/logLabels.ts';
import { renderTemplate } from '../../../tests/ui/headlessSvelte.ts';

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
  const render = await renderTemplate('app/RecentProjects', source => source.replace(/import (PanelAction|ReloadAction) from [^;]+;/g,
    'const $1 = ($renderer, props) => { $renderer.push(`<button class="icon-button" aria-label="${props.label}"></button>`); };'));
  const html = render({
    projects: [{ meta: {
      id: 'case-1', name: 'case.csv', total_records: 3, flagged_records: 1,
      created_at: '2026-01-01T00:00:00Z', description: 'Network capture',
    } }],
    recentLabels: new Map(), selectedProjectId: null, deleteErrors: new Map(),
    deletingProjectIds: new Set(), isLoadingProjects: false, projectsError: '',
  });
  const button = html.match(/<button[^>]*class="project-card[^"]*"[^>]*>([\s\S]*?)<\/button>/)?.[1];
  assert.ok(button, 'a project card button is rendered');
  assert.match(button, /case\.csv/);
  assert.match(button, /<span class="project-desc[^"]*">Network capture<\/span>/);
  assert.doesNotMatch(button, /<(?:button|a|input|select|textarea|div|p|section|ul|ol|li|h[1-6])\b/i);
});
