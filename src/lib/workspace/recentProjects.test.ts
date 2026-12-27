import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, extname, resolve } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { compile } from 'svelte/compiler';
import { render } from 'svelte/server';

const root = fileURLToPath(new URL('../../../', import.meta.url));
const filename = resolve(root, 'src/lib/components/app/RecentProjects.svelte');

test('recent project cards use valid phrasing content inside the action button', async () => {
  let source = readFileSync(filename, 'utf8');
  source = source.replace(/import PanelAction from [^;]+;/,
    'const PanelAction = ($renderer, props) => { $renderer.push(`<button class="icon-button" aria-label="${props.label}"></button>`); };');
  let code = compile(source, { filename, generate: 'server', css: 'external' }).js.code;
  code = code.replace(/((?:^|\n)import(?:\s+[^;]+?\s+from)?\s*)(['"])([^'"]+)\2/g, (_all, prefix, _quote, specifier: string) => {
    const url = specifier === 'svelte'
      ? new URL('./src/index-server.js', import.meta.resolve('svelte/package.json')).href
      : specifier.startsWith('.')
        ? pathToFileURL(resolve(dirname(filename), specifier + (extname(specifier) ? '' : '.ts'))).href
        : import.meta.resolve(specifier);
    return prefix + JSON.stringify(url);
  });
  const { default: Rendered } = await import('data:text/javascript;base64,' + Buffer.from(code).toString('base64'));
  const html = render(Rendered, { props: {
    projects: [{ meta: {
      id: 'case-1', name: 'case.csv', total_records: 3, flagged_records: 1,
      created_at: '2026-01-01T00:00:00Z', description: 'Network capture',
    } }],
    recentLabels: new Map(), selectedProjectId: null, deleteErrors: new Map(),
    deletingProjectIds: new Set(), isLoadingProjects: false, projectsError: '',
  } }).body;
  const button = html.match(/<button[^>]*class="project-card[^"]*"[^>]*>([\s\S]*?)<\/button>/)?.[1];
  assert.ok(button, 'a project card button is rendered');
  assert.match(button, /case\.csv/);
  assert.match(button, /<span class="project-desc[^"]*">Network capture<\/span>/);
  assert.doesNotMatch(button, /<(?:button|a|input|select|textarea|div|p|section|ul|ol|li|h[1-6])\b/i);
});
