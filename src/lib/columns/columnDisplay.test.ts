import { test } from 'node:test';
import assert from 'node:assert/strict';
import { columnUtcOffset, formatDateTimeInColumn, formatColumnCell, isColumnDisplayFormat, UTC_OFFSETS } from './columnDisplay.ts';
import { parseTimelineNanos } from '../analysis/timelineRange.ts';
import { copyText, displayText } from '../ipcValues.ts';
import type { Cell } from '../types';

const cell = (text: string, extra: Partial<Cell> = {}): Cell => ({ text, kind: 'string', truncated: false, length: text.length, ...extra });

test('decoded JSON strings stay distinct from literals in preview and detail while copying the source', () => {
  for (const [decoded, quote] of [
    ['true', true], ['-1.2e3', true], ['9007199254740993', true], ['[1]', true], ['{"id":1}', true],
    ['192.0.2.1', false], ['https://example.test/', false], ['[error]', false], ['001', false],
  ] as const) {
    const source = btoa(decoded);
    const value = cell(source, { jsonString: true });
    const text = quote ? JSON.stringify(decoded) : decoded;
    assert.deepEqual(formatColumnCell(value, 'base64'), { text, decoded });
    assert.equal(displayText(value, 'detail', decoded), text);
    assert.equal(copyText(value), source);
  }
  assert.equal(formatColumnCell(cell('%34%32'), 'percent').text, '42');
  assert.equal(formatColumnCell(cell('%34%32', { jsonString: true }), 'percent').text, '"42"');
  assert.equal(formatColumnCell(cell('a%E2%80%8Bb'), 'percent').text, '"a\\u200bb"');
});

test('ISO display uses the recognized datetime key for padded source text without changing copy text', () => {
  const source = `${'\u2002'.repeat(80)}2026/11/14\t03:04:05,123456789 UTC${' '.repeat(80)}`;
  const value = cell(source, { datetime_nanos: '1794625445123456789' });
  const before = structuredClone(value);
  assert.deepEqual(formatColumnCell(value), { text: '2026-11-14T03:04:05.123456789Z' });
  assert.equal(copyText(value), source);
  assert.deepEqual(value, before);
});

test('ISO display uses a recognized datetime key even when the source preview is truncated', () => {
  const source = `${' '.repeat(200)}2026/11/14 03:04:05,123456789 UTC`;
  const value = cell(source.slice(0, 64), { datetime_nanos: '1794625445123456789', truncated: true, length: source.length });
  const before = structuredClone(value);
  assert.deepEqual(formatColumnCell(value), { text: '2026-11-14T03:04:05.123456789Z' });
  assert.deepEqual(value, before);
  const full = cell(source, { datetime_nanos: '1794625445123456789' });
  assert.equal(copyText(full), source);
});

test('ISO display formats exact engine datetime keys without changing source or copy text', () => {
  for (const [source, datetime_nanos, expected] of [
    ['2026-11-14 01:02:03.123456789', '1794618123123456789', '2026-11-14T01:02:03.123456789Z'],
    ['2026-11-14T00:00:00.000000001+09:00', '1794582000000000001', '2026-11-13T15:00:00.000000001Z'],
    ['1969-12-31T23:59:59.999999999Z', '-1', '1969-12-31T23:59:59.999999999Z'],
    ['1970-01-01', '0', '1970-01-01T00:00:00Z'],
    ['2024/02/29', '1709164800000000000', '2024-02-29T00:00:00Z'],
    ['1677-09-21T00:12:43.145224192Z', '-9223372036854775808', '1677-09-21T00:12:43.145224192Z'],
    ['2262-04-11T23:47:16.854775807Z', '9223372036854775807', '2262-04-11T23:47:16.854775807Z'],
  ]) {
    const value = Object.freeze(cell(source, { datetime_nanos })), before = structuredClone(value);
    assert.deepEqual(formatColumnCell(value), { text: expected });
    assert.equal(copyText(value), source);
    assert.deepEqual(value, before);
    assert.equal(formatColumnCell(value), formatColumnCell(value));
  }
});

test('ISO and offset display retain source fractional precision, including all-zero seconds', () => {
  for (let digits = 1; digits <= 9; digits++) {
    const fraction = '0'.repeat(digits);
    const source = `2026-11-14T12:04:05.${fraction}+09:00`;
    const value = Object.freeze(cell(source, { datetime_nanos: '1794625445000000000' }));
    assert.deepEqual(formatColumnCell(value), { text: `2026-11-14T03:04:05.${fraction}Z` });
    assert.deepEqual(formatColumnCell(value, '+05:45'), { text: `2026-11-14T08:49:05.${fraction}+05:45` });
    assert.equal(formatDateTimeInColumn(source, 'iso'), `2026-11-14T03:04:05.${fraction}Z`);
    assert.equal(formatDateTimeInColumn(source, '-03:30'), `2026-11-13T23:34:05.${fraction}-03:30`);
    assert.equal(copyText(value), source);
  }
  for (const source of ['2026/11/14 03:04:05,1200000 UTC', 'Sat, 14 Nov 2026 03:04:05.1200000 GMT']) {
    const value = cell(source, { datetime_nanos: '1794625445120000000' });
    assert.deepEqual(formatColumnCell(value), { text: '2026-11-14T03:04:05.1200000Z' });
    assert.deepEqual(formatColumnCell(value, '+09:00'), { text: '2026-11-14T12:04:05.1200000+09:00' });
    assert.equal(copyText(value), source);
  }
});

test('a truncated timestamp retains its fractional precision from the full-source metadata', () => {
  const source = `${' '.repeat(300)}2026-11-14T03:04:05.0000000Z`;
  const value = Object.freeze(cell(source.slice(0, 256), {
    datetime_nanos: '1794625445000000000', datetime_fraction_digits: 7, truncated: true, length: source.length,
  }));
  assert.deepEqual(formatColumnCell(value), { text: '2026-11-14T03:04:05.0000000Z' });
  assert.deepEqual(formatColumnCell(value, '+09:00'), { text: '2026-11-14T12:04:05.0000000+09:00' });
  const full = cell(source, { datetime_nanos: value.datetime_nanos });
  assert.deepEqual(formatColumnCell(full), formatColumnCell(value));
  assert.equal(copyText(full), source);
});

test('fixed offsets preserve the exact instant across dates and display format changes', () => {
  const source = '1970-01-01T00:29:59.999999999+00:30';
  const value = Object.freeze(cell(source, { datetime_nanos: '-1' }));
  for (const [format, text] of [
    ['+05:45', '1970-01-01T05:44:59.999999999+05:45'],
    ['-03:30', '1969-12-31T20:29:59.999999999-03:30'],
    ['+00:00', '1969-12-31T23:59:59.999999999+00:00'],
    ['iso', '1969-12-31T23:59:59.999999999Z'],
  ] as const) {
    assert.deepEqual(formatColumnCell(value, format), { text });
    assert.equal(formatColumnCell(value, format), formatColumnCell(value, format));
    assert.equal(formatDateTimeInColumn('1969-12-31T23:59:59.999999999', format), text);
    assert.equal(columnUtcOffset(format), format === 'iso' ? null : format);
    assert.equal(parseTimelineNanos(text), -1n);
    assert.equal(copyText(value), source);
  }
  for (const format of [undefined, 'percent', 'base64', 'base64-parts'] as const) {
    assert.equal(columnUtcOffset(format), null);
    assert.equal(formatDateTimeInColumn(source, format), source);
  }
  assert.equal(columnUtcOffset('original'), null);
  assert.equal(formatDateTimeInColumn('N/A', '+05:45'), 'N/A');
});

test('display formats accept canonical UTC offsets and reject malformed settings', () => {
  assert.ok(UTC_OFFSETS.includes('-02:30'));
  assert.ok(UTC_OFFSETS.includes('+05:45'));
  assert.ok(UTC_OFFSETS.every(isColumnDisplayFormat));
  assert.equal(new Set(UTC_OFFSETS).size, UTC_OFFSETS.length);
  for (const value of ['iso', '+00:00', '+05:35', '-12:00', '+14:00']) {
    assert.equal(isColumnDisplayFormat(value), true, value);
  }
  for (const value of [null, 330, '-00:00', '+05:60', '+05:30\n', '+5:30', '-12:01', '+14:01', 'UTC+00:00']) {
    assert.equal(isColumnDisplayFormat(value), false, String(value));
  }
});

test('ISO display does not infer datetime recognition from source text when metadata is absent', () => {
  for (const source of ['2026-11-14T03:04:05.123456789Z', '2026/11/14 03:04:05 UTC', '11/12/2026', '18446744073709551615', 'ordinary text']) {
    const value = cell(source), before = structuredClone(value);
    assert.deepEqual(formatColumnCell(value), { text: source, error: 'Unrecognized timestamp.' });
    assert.equal(copyText(value), source);
    assert.deepEqual(value, before);
  }
});

test('truncated source previews without a datetime key keep the preview error', () => {
  for (const [source, preview] of [['2026-11-14', '2026-11-14…'], ['   ', '"   "…']]) {
    const value = cell(source, { truncated: true, length: source.length + 8 });
    assert.deepEqual(formatColumnCell(value), { text: preview, error: 'Timestamp preview is truncated.' });
    assert.equal(value.text, source);
  }
});

test('datetime display uses the original preview for null, missing, empty and whitespace values', () => {
  assert.deepEqual(formatColumnCell(null), { text: '' });
  assert.deepEqual(formatColumnCell(cell('\u0085')), { text: '"\\u0085"' });
  assert.deepEqual(formatColumnCell(undefined), { text: '' });
  assert.deepEqual(formatColumnCell(cell('', { truncated: false, length: null,  kind: 'null', text: null })), { text: 'null' });
  assert.deepEqual(formatColumnCell(cell('', { truncated: false, length: null,  kind: 'missing', text: null })), { text: '—' });
  for (const source of ['', '  ', '\t\r\n\u2002']) {
    const value = cell(source);
    assert.deepEqual(formatColumnCell(value), { text: displayText(value) });
    assert.deepEqual(formatColumnCell(value, '+09:00'), { text: displayText(value) });
    assert.equal(copyText(value), source);
  }
});
