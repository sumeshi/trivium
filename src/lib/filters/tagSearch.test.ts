import assert from 'node:assert/strict';
import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';
import { tagLabel, tagSearch } from './tagSearch.ts';

test('tag labels expose edge whitespace and keep adjacent labels distinguishable', () => {
  assert.equal(tagLabel('review'), 'review');
  assert.equal(tagLabel(' review '), '" review "');
  assert.equal(tagLabel('  '), '"  "');
  assert.equal(tagLabel('line\nbreak'), '"line\\nbreak"');
  assert.notEqual(tagLabel('" review "'), tagLabel(' review '));
  assert.notEqual(tagLabel('(empty tag)'), tagLabel(''));
});

test('tag searches quote readable labels without interpreting search operators', () => {
  assert.equal(tagSearch('needs review'), '@tag:"needs review"');
  assert.equal(tagSearch('a|b:blue'), '@tag:"a|b:blue"');
  assert.equal(tagSearch('-skip'), '@tag:"-skip"');
  assert.equal(tagSearch('*'), '@tag:"*"');
  assert.equal(tagSearch('調査中'), '@tag:"調査中"');
});

test('tag labels unsupported by the quote syntax use literal percent encoding', () => {
  for (const tag of ['say "review"', 'C:\\triage\\', '%20', ' spaced ', 'a\nb']) {
    const query = tagSearch(tag);
    assert.ok(query);
    assert.ok(!query.includes('"'));
    assert.equal(decodeURIComponent(query.slice('@tag:'.length)), tag);
  }
});

test('empty tags and searches over 64 KiB after encoding require an exact rule', () => {
  assert.equal(tagSearch(''), null);
  const boundary = '例'.repeat((64 * 1024 - '@tag:""'.length) / 3);
  assert.equal(tagSearch(boundary), `@tag:"${boundary}"`);
  assert.equal(tagSearch(boundary + 'a'), null);
  const tag = '例'.repeat(7300);
  assert.equal(tagSearch(tag), `@tag:"${tag}"`);
  assert.equal(tagSearch(tag + '%'), null);
});

test('choosing an oversized tag on a row adds the exact rule and keeps the search', () => runSvelteTest(String.raw`
const { get } = await import('svelte/store');
const { createWorkspaceController } = await import('./src/lib/workspace/controller.ts');
const { tagSearch } = await import('./src/lib/filters/tagSearch.ts');
const workspace = globalThis.__workspace = createWorkspaceController();
workspace.search.set('previous');
const tag = '例'.repeat(7300) + '%';
const row = await mountHeadless(await compileHeadless('table/TableRow'), {
  projectId: 'case', row: { row_index: 0, tags: [tag], cells: {} },
});
row.$set({ tagButton: { focus() {} } });
row.$capture_state().toggleTags();
row.$capture_state().chooseTag({ tag, query: tagSearch(tag) });
assert.equal(get(workspace.search), 'previous');
assert.deepEqual(get(workspace.conditionPayload), { tag, negated: false });
row.$destroy();
workspace.dispose();
`));
