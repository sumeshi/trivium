import { showToast } from './toast.ts';

const rawTextMime = 'application/x-trivium-raw-text';
let copyRevision = 0;

export function cancelPendingCopy() {
  copyRevision++;
}

export const needsRawText = (text: string) => /[\r\0]/.test(text);
export const textForTextarea = (text: string) => plainText(text).replace(/\r\n?/g, '\n');

// Use a single visible character for NUL so native paste keeps the same selection offsets.
function plainText(text: string) {
  return text.replaceAll('\0', '␀');
}

export function setClipboardText(event: ClipboardEvent, text: string): void {
  if (!event.clipboardData) return;
  event.clipboardData.setData('text/plain', plainText(text));
  if (needsRawText(text)) event.clipboardData.setData(rawTextMime, JSON.stringify(text));
  event.preventDefault();
}

export function readClipboardText(clipboard: DataTransfer): string {
  const plain = clipboard.getData('text/plain');
  const exact = clipboard.getData(rawTextMime);
  if (exact) {
    try {
      const raw: unknown = JSON.parse(exact);
      if (typeof raw === 'string' && textForTextarea(raw) === textForTextarea(plain)) return raw;
    } catch { /* Fall back to the native clipboard text. */ }
  }
  return plain;
}

export async function copyWithFeedback(value: string, label: string) {
  const copy = beginCopy();
  try {
    if (await copy(value)) showToast(`${label} copied.`);
  } catch {
    showToast(`Could not copy ${label}.`, 'error');
  }
}

/** Reserve the clipboard before loading a full cell or row. */
export function beginCopy() {
  const revision = ++copyRevision;
  return async (text: string, current = () => true): Promise<boolean> => {
    const active = () => revision === copyRevision && current();
    if (!active()) return false;
    try {
      if (!needsRawText(text) && navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
        return active();
      }
    } catch {
      // Some WebViews expose the API without granting permission.
      if (!active()) return false;
    }
    copyUsingSelection(text);
    return true;
  };
}

function copyUsingSelection(text: string) {
  const textarea = document.createElement('textarea');
  const focused = document.activeElement;
  textarea.value = plainText(text);
  textarea.readOnly = true;
  textarea.style.position = 'fixed';
  textarea.style.opacity = '0';
  textarea.oncopy = event => setClipboardText(event, text);
  document.body.append(textarea);
  try {
    textarea.select();
    if (!document.execCommand('copy')) throw new Error('Clipboard access was denied.');
  } finally {
    textarea.remove();
    if (focused instanceof HTMLElement && focused.isConnected) focused.focus({ preventScroll: true });
  }
}
