import { on } from "svelte/events";
import { trackTextHistory, type TextSelection, type TextState } from "./textHistory.ts";
import { needsRawText, readClipboardText, setClipboardText, textForTextarea } from "./clipboard.ts";

export { textForTextarea };

function rawOffset(value: string, offset: number): number {
  let raw = 0;
  for (let index = 0; index < offset; index++) {
    raw += value[raw] === "\r" && value[raw + 1] === "\n" ? 2 : 1;
  }
  return raw;
}

function joinTextareaText(left: string, right: string): string {
  // A CR and LF from separate parts of an edit represent two visible breaks.
  return left.endsWith("\r") && right.startsWith("\n") ? left + "\n" + right : left + right;
}

export function replaceTextareaRange(value: string, start: number, end: number, inserted: string): string {
  const prefix = value.slice(0, rawOffset(value, start));
  const suffix = value.slice(rawOffset(value, end));
  return joinTextareaText(joinTextareaText(prefix, inserted), suffix);
}

type TextareaRange = Omit<TextSelection, "value">;

function rawSelection(value: string, { selectionStart, selectionEnd }: TextareaRange): string | undefined {
  if (!needsRawText(value)) return;
  const selected = value.slice(rawOffset(value, selectionStart), rawOffset(value, selectionEnd));
  return needsRawText(selected) ? selected : undefined;
}

/** Textarea offsets count CR and CRLF as LF. Keep raw line endings outside the edit. */
export function editedTextareaText(value: string, edited: string, caret = edited.length, insertion?: TextSelection): string {
  if (!needsRawText(value)) return edited;
  const displayed = textForTextarea(value);
  if (insertion?.value === displayed) {
    const { selectionStart, selectionEnd } = insertion;
    // Confirm the browser replaced the captured selection. Identical visible
    // line breaks on either side of an insertion may have different raw bytes.
    if (caret >= selectionStart && edited.slice(0, selectionStart) === displayed.slice(0, selectionStart)
      && edited.slice(caret) === displayed.slice(selectionEnd)) {
      return replaceTextareaRange(value, selectionStart, selectionEnd, edited.slice(selectionStart, caret));
    }
  }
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

export function copyTextareaText(value: string, event: ClipboardEvent & { currentTarget: HTMLTextAreaElement }): void {
  const selected = rawSelection(value, event.currentTarget);
  if (selected) setClipboardText(event, selected);
}

type TextBinding<T> = TextState<T> & { edit: (value: string, metadata?: T) => void };

/** Live filters must not query or persist an unconfirmed IME candidate. */
export function filterText<T>(input: HTMLTextAreaElement, binding: TextBinding<T>) {
  return rawText(input, binding, true);
}

export function rawText<T>(input: HTMLTextAreaElement, binding: TextBinding<T>, deferComposition = false) {
  let edit = binding.edit;
  let paste: string | undefined;
  const history = trackTextHistory<T>(input, binding, {
    deferComposition,
    display: textForTextarea,
    read(value, selection) {
      const next = paste !== undefined && textForTextarea(paste) === input.value
        ? paste : editedTextareaText(value, input.value, input.selectionStart, selection);
      paste = undefined;
      return next;
    },
    commit({ value, metadata }) { edit(value, metadata); },
  });
  const listeners = [
    on(input, "blur", () => { paste = undefined; }),
    on(input, "dragstart", event => {
      // Native text moves reinsert only the displayed text after deleting the source.
      if (rawSelection(history.value, input)) event.preventDefault();
    }),
    on(input, "copy", event => copyTextareaText(history.value, event)),
    on(input, "cut", event => {
      if (input.readOnly || input.disabled || event.defaultPrevented || input.ownerDocument.activeElement !== input) return;
      copyTextareaText(history.value, event);
      if (event.defaultPrevented) history.deleteSelection();
    }),
    on(input, "paste", event => {
      paste = undefined;
      if (!event.clipboardData || input.readOnly || input.disabled || event.defaultPrevented) return;
      const text = readClipboardText(event.clipboardData);
      if (text && (needsRawText(text) || needsRawText(history.value))) {
        paste = replaceTextareaRange(history.value, input.selectionStart, input.selectionEnd, text);
        setTimeout(() => { paste = undefined; }, 0);
      }
    }),
  ];
  return {
    update(next: TextBinding<T>) {
      if (next.value !== history.value) paste = undefined;
      edit = next.edit;
      history.update(next);
    },
    destroy() {
      history.destroy();
      listeners.forEach(remove => remove());
    },
  };
}
