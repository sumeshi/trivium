import assert from 'node:assert/strict';
import { test } from 'node:test';
import { get } from 'svelte/store';
import { beginCopy, copyWithFeedback, readClipboardText } from './clipboard.ts';
import { clearToasts, toast } from './toast.ts';

const writeClipboard = (text: string) => beginCopy()(text);

async function environment(
  write: ((text: string) => Promise<void>) | undefined,
  fallback: boolean | Error,
  run: (state: { copied: string[]; pasted: string[]; removed: number; restored: number }) => Promise<void>,
) {
  const previous = new Map(['navigator', 'document', 'HTMLElement'].map(key =>
    [key, Object.getOwnPropertyDescriptor(globalThis, key)]));
  const state = { copied: [] as string[], pasted: [] as string[], removed: 0, restored: 0 };
  class Element {
    isConnected = true;
    focus() { state.restored++; }
  }
  const textarea = { value: '', style: {}, readOnly: false, oncopy: null as ((event: ClipboardEvent) => void) | null,
    select() {}, remove() { state.removed++; } };
  Object.defineProperty(globalThis, 'HTMLElement', { configurable: true, value: Element });
  Object.defineProperty(globalThis, 'navigator', { configurable: true, value: { clipboard: write ? { writeText: write } : undefined } });
  Object.defineProperty(globalThis, 'document', { configurable: true, value: {
    activeElement: new Element(), createElement: () => textarea, body: { append() {} },
    execCommand: (command: string) => {
      assert.equal(command, 'copy');
      assert.equal(textarea.readOnly, true);
      if (fallback instanceof Error) throw fallback;
      if (fallback) {
        const formats = new Map<string, string>();
        const event = Object.assign(new Event('copy', { cancelable: true }), {
          clipboardData: { setData(type: string, data: string) { formats.set(type, data); } },
        });
        textarea.oncopy?.(event as ClipboardEvent);
        assert.equal(event.defaultPrevented, true);
        const plain = formats.get('text/plain')!;
        state.copied.push(plain);
        formats.set('text/plain', plain.replace(/\r\n?/g, '\n').split('\0')[0]);
        state.pasted.push(readClipboardText({ getData: (type: string) => formats.get(type) ?? '' } as DataTransfer));
      }
      return fallback;
    },
  } });
  try { await run(state); }
  finally {
    for (const [key, descriptor] of previous) {
      if (descriptor) Object.defineProperty(globalThis, key, descriptor);
      else Reflect.deleteProperty(globalThis, key);
    }
  }
}

test('ordinary text uses the Clipboard API without a temporary field', async () => {
  const copied: string[] = [];
  await environment(async text => { copied.push(text); }, false, async state => {
    await writeClipboard('<CommandLine>\n日本語\t</CommandLine>');
    assert.deepEqual(copied, ['<CommandLine>\n日本語\t</CommandLine>']);
    assert.equal(state.removed, 0);
  });
});

test('cell copies preserve exact values across native clipboard normalization', async () => {
  const values = ['a\r\nb', 'a\rb', 'first\0second', '\0'];
  const native: string[] = [];
  await environment(async text => { native.push(text); }, true, async state => {
    for (const value of values) await writeClipboard(value);
    assert.deepEqual(native, []);
    assert.deepEqual(state.pasted, values);
    assert.deepEqual(state.copied, ['a\r\nb', 'a\rb', 'first␀second', '␀']);
  });
});

test('a denied or absent Clipboard API falls back and restores focus', async () => {
  for (const write of [undefined, async () => { throw new Error('Permission denied'); }]) {
    await environment(write, true, async state => {
      await writeClipboard('ordinary');
      await writeClipboard('');
      assert.deepEqual(state.copied, ['ordinary', '']);
      assert.equal(state.removed, 2);
      assert.equal(state.restored, 2);
    });
  }
});

test('a superseded write cannot retry or report stale clipboard feedback', async () => {
  for (const denied of [true, false]) {
    const pending = Promise.withResolvers<void>();
    await environment(() => pending.promise, true, async state => {
      try {
        const previous = copyWithFeedback('old', 'Previous');
        await copyWithFeedback('new\r\nfield', 'Latest');
        if (denied) pending.reject(new Error('Permission denied'));
        else pending.resolve();
        await previous;
        assert.deepEqual(state.pasted, ['new\r\nfield']);
        assert.equal(get(toast)?.message, 'Latest copied.');
      } finally { clearToasts(); }
    });
  }
});

test('failed fallback rejects instead of reporting success and always removes the temporary field', async () => {
  for (const fallback of [false, new Error('Copy failed')]) {
    await environment(undefined, fallback, async state => {
      await assert.rejects(writeClipboard('not copied'), /denied|Copy failed/);
      assert.deepEqual(state.copied, []);
      assert.equal(state.removed, 1);
      assert.equal(state.restored, 1);
    });
  }
});
