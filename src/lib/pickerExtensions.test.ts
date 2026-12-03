import assert from 'node:assert/strict';
import { test } from 'node:test';
import { caseInsensitivePickerExtensions } from './pickerExtensions.ts';

test('native auxiliary file pickers accept every case spelling of their extensions', () => {
  const extensions = ['json', 'csv', 'png', 'jpg', 'jpeg', 'webp'];
  const variants = caseInsensitivePickerExtensions(extensions);
  for (const extension of extensions) {
    const spellings = variants.filter(value => value.toLowerCase() === extension);
    assert.equal(new Set(spellings).size, 2 ** extension.length, extension);
  }
  for (const spelling of ['JSON', 'JsOn', 'CSV', 'CsV', 'PnG', 'JpG', 'jPeG', 'WeBp']) {
    assert.ok(variants.includes(spelling), spelling);
  }
  assert.deepEqual(new Set(variants.map(value => value.toLowerCase())), new Set(extensions));
});
