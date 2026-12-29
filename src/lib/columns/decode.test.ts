import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeText, isDecodeFormat } from './decode.ts';

const encode = (text: string, encoding: BufferEncoding = 'utf8') => Buffer.from(text, encoding).toString('base64');

test('only known decode modes are accepted', () => {
  for (const mode of ['base64', 'base64-parts', 'percent']) assert.equal(isDecodeFormat(mode), true);
  for (const mode of ['Base64', 'iso', 'original', 'percent ', 1, null, undefined, {}]) {
    assert.equal(isDecodeFormat(mode), false);
  }
});

test('whole Base64 preserves whitespace and accepts canonical padded or unpadded text', () => {
  assert.equal(decodeText('  SGVsbG8=\t', 'base64'), '  Hello\t');
  assert.equal(decodeText('SGVsbG8', 'base64'), 'Hello');
  assert.equal(decodeText('Zg', 'base64'), 'f');
  assert.equal(decodeText('Pz8/Pj4+', 'base64'), '???>>>');
  const text = '  $&\r\n日本語 🦦\t';
  assert.equal(decodeText(encode(text), 'base64'), text);
  for (const invalid of ['', ' ', 'payload=SGVsbG8=', 'Zh==', 'Zh', 'Zg=', 'Zg===', 'Zg==A', 'Z g==',
    '/w==', 'AA==', encode('a\u0000b'), encode('\u0085'), encode('\u000b')]) {
    assert.equal(decodeText(invalid, 'base64'), null, invalid);
  }
});

test('UTF-16LE needs a BOM or a strong byte pattern and complete code units', () => {
  assert.equal(decodeText(encode('\ufeff日本語', 'utf16le'), 'base64'), '日本語');
  assert.equal(decodeText('pwsh -enc dwBoAG8AYQBtAGkA', 'base64-parts'), 'pwsh -enc whoami');
  assert.equal(decodeText(encode('A\0'), 'base64'), null);
  assert.equal(decodeText(encode('A\0B\0C'), 'base64'), null);
  assert.equal(decodeText(encode('text\ud800', 'utf16le'), 'base64'), null);
});

test('embedded Base64 preserves log delimiters, keys, literal words, paths and invalid values', () => {
  const message = 'User\tkey=SGVsbG8=, data="V29ybGQ="; [SGVsbG8] /tmp/file\n';
  assert.equal(decodeText(message, 'base64-parts'), 'User\tkey=Hello, data="World"; [Hello] /tmp/file\n');
  const bad = 'SGVsbG8=== /w== AAAAAAAA SGVsbG9= SGVsbG8=_tail';
  assert.equal(decodeText(bad + ' valid=Zm9v', 'base64-parts'), bad + ' valid=foo');
  for (const plain of ['User logged in. INFO', 'GET /folder/file HTTP/1.1', 'C:\\logs\\SGVsbG8=.txt',
    'prefix_SGVsbG8= and SGVsbG8=-suffix', 'SGVsbG8=plain']) {
    assert.equal(decodeText(plain, 'base64-parts'), null, plain);
  }
});

test('percent decoding is one pass per UTF-8 run and leaves plus and invalid bytes intact', () => {
  assert.equal(decodeText('https://例.jp/a%2Fb?q=caf%c3%A9+%26%20tea%2520', 'percent'),
    'https://例.jp/a/b?q=café+& tea%20');
  assert.equal(decodeText('%F0%9F%A6%A6 %ff %00 %2x %09%0A %', 'percent'), '🦦 %ff %00 %2x \t\n %');
  assert.equal(decodeText('plain+text %E3%81 % %7F %QQ', 'percent'), null);
});

test('previews decode complete characters at a cut without relaxing validation of complete values', () => {
  const prefix = 'a'.repeat(191);
  const preview = encode(prefix + '🦦').slice(0, 256);
  assert.equal(decodeText(preview, 'base64', true), prefix);
  assert.equal(decodeText(preview, 'base64'), null);
  assert.equal(decodeText('payload=' + preview, 'base64-parts', true), 'payload=' + prefix);
  assert.equal(decodeText('SGVsbG8gd', 'base64', true), 'Hello ');
  assert.equal(decodeText('Zm9vZg=', 'base64', true), 'foof');
  assert.equal(decodeText('dwBoAG8AYQBt', 'base64', true), 'whoa');
  assert.equal(decodeText('SGVsbG8gd', 'base64'), null);
  assert.equal(decodeText('SGVsbG8gd end', 'base64-parts', true), null);
  assert.equal(decodeText('a%20b%E3%81%', 'percent', true), 'a b%E3%81%');
});

test('URL previews keep every complete character when the last escape or UTF-8 sequence is cut', () => {
  const url = 'https://example.test/?q=';
  const unit = encodeURIComponent('雪');
  const source = url + unit.repeat(40);
  for (let end = 250; end <= 260; end++) {
    const complete = Math.floor((end - url.length) / unit.length);
    assert.equal(decodeText(source.slice(0, end), 'percent', true), url + '雪'.repeat(complete));
  }
  assert.equal(decodeText(source.slice(0, 256), 'percent'), null);
  assert.equal(decodeText(url + '%41%FF', 'percent', true), null);
  assert.equal(decodeText(url + '%2520%2B%', 'percent', true), url + '%20+');
});

test('long row details show a bounded decoded preview and mark the cutoff', () => {
  const limit = 64 * 1024;
  const token = 'YWJj'.repeat(limit / 4);
  assert.equal(decodeText(token, 'base64'), 'abc'.repeat(limit / 4));
  assert.equal(decodeText(token + 'YWJj', 'base64'), 'abc'.repeat(limit / 4) + '…');
  assert.ok(decodeText('key=SGVsbG8= ' + token, 'base64-parts')?.startsWith('key=Hello abc'));
  assert.equal(decodeText('%20' + token, 'percent'), ' ' + token.slice(0, limit - 3) + '…');
  const prefix = 'a'.repeat(limit - 4);
  assert.equal(decodeText('%41' + prefix + '😃z', 'percent'), 'A' + prefix + '…');
  assert.equal(decodeText('%41' + prefix.slice(1) + '😃z', 'percent'), 'A' + prefix.slice(1) + '😃…');
});
