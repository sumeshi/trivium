function rawOffset(value: string, offset: number): number {
  let raw = 0;
  for (let index = 0; index < offset; index++) {
    raw += value[raw] === "\r" && value[raw + 1] === "\n" ? 2 : 1;
  }
  return raw;
}

export function textForTextarea(value: string): string {
  return value.replace(/\r\n?/g, "\n");
}

export function replaceTextareaRange(value: string, start: number, end: number, inserted: string): string {
  return value.slice(0, rawOffset(value, start)) + inserted + value.slice(rawOffset(value, end));
}

/** Textarea offsets count CR and CRLF as LF. Keep raw line endings outside the edit. */
export function editedTextareaText(value: string, edited: string, caret = edited.length): string {
  if (!value.includes("\r")) return edited;
  const displayed = textForTextarea(value);
  let start = 0;
  const common = Math.min(caret, displayed.length, edited.length);
  while (start < common && displayed[start] === edited[start]) start++;
  let end = displayed.length, after = edited.length;
  while (end > start && after > start && displayed[end - 1] === edited[after - 1]) {
    end--;
    after--;
  }
  return replaceTextareaRange(value, start, end, edited.slice(start, after));
}

/** Handle a paste explicitly when the input event would lose carriage returns. */
export function pastedTextareaText(
  value: string, event: ClipboardEvent & { currentTarget: HTMLTextAreaElement },
): string | undefined {
  const pasted = event.clipboardData?.getData("text/plain");
  if (!pasted || (!pasted.includes("\r") && !value.includes("\r"))) return;
  event.preventDefault();
  const { selectionStart, selectionEnd } = event.currentTarget;
  event.currentTarget.setRangeText(textForTextarea(pasted), selectionStart, selectionEnd, "end");
  return replaceTextareaRange(value, selectionStart, selectionEnd, pasted);
}
