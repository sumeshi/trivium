import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { generateThemes } from './generate-themes.mjs';

test('adding one JSON registers its ID, label, order and stylesheet without a manual options list', () => {
  const root = mkdtempSync(path.join(tmpdir(), 'trivium-themes-'));
  try {
    const directory = path.join(root, 'themes'); mkdirSync(directory);
    const light = JSON.parse(readFileSync(new URL('../definitions/themes/light.json', import.meta.url), 'utf8'));
    writeFileSync(path.join(directory, 'light.json'), JSON.stringify(light));
    const writeTheme = changes => writeFileSync(path.join(directory, 'future.json'), JSON.stringify({
      ...light, id: 'future', name: 'Future', order: 99, tokens: { accent: '#234567' }, ...changes,
    }));
    writeTheme();
    const options = { directory, typescriptPath: path.join(root, 'catalog.ts'), cssPath: path.join(root, 'catalog.css') };
    assert.deepEqual(generateThemes(options).map(definition => definition.id), ['light', 'future']);
    assert.match(readFileSync(options.typescriptPath, 'utf8'), /"name": "Future"/);
    const cssText = readFileSync(options.cssPath, 'utf8');
    const futureBlock = /\[data-theme="future"\]\s*\{([^}]*)\}/.exec(cssText)?.[1] ?? '';
    assert.match(futureBlock, /--accent: #234567/);
    assert.equal(cssText.match(/--flag-safe-selected-border:/g)?.length, 1);
    assert.doesNotMatch(cssText, /--bookmark-soft:|--overlay:|--heading:|--shadow-soft:/);
    generateThemes({ ...options, check: true });
    writeTheme({ name: 'Changed' });
    assert.throws(() => generateThemes({ ...options, check: true }), /stale/);
    writeTheme({ id: 'mismatch' });
    assert.throws(() => generateThemes(options), /ID must match its filename/);
    writeTheme({ tokens: { bg: 'rgba(0,0,0,.5)' } });
    assert.throws(() => generateThemes(options), /surface bg must be opaque/);
    for (const tokens of [true, [], { accent: ' ' }, { unknown: '#123456' }]) {
      writeTheme({ tokens });
      assert.throws(() => generateThemes(options), /Invalid palette.*future\.json/);
    }
  } finally { rmSync(root, { recursive: true, force: true }); }
});
