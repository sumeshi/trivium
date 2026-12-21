import { on } from "svelte/events";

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

function joinTextareaText(left: string, right: string): string {
  // A CR and LF from separate parts of an edit represent two visible breaks.
  return left.endsWith("\r") && right.startsWith("\n") ? left + "\n" + right : left + right;
}

export function replaceTextareaRange(value: string, start: number, end: number, inserted: string): string {
  const prefix = value.slice(0, rawOffset(value, start));
  const suffix = value.slice(rawOffset(value, end));
  return joinTextareaText(joinTextareaText(prefix, inserted), suffix);
}

type TextareaSelection = Pick<HTMLTextAreaElement, "value" | "selectionStart" | "selectionEnd">;
type TextareaRange = Omit<TextareaSelection, "value">;
const rawTextareaMime = "application/x-trivium-raw-text";

function rawSelection(value: string, { selectionStart, selectionEnd }: TextareaRange): string {
  return value.slice(rawOffset(value, selectionStart), rawOffset(value, selectionEnd));
}

/** Textarea offsets count CR and CRLF as LF. Keep raw line endings outside the edit. */
export function editedTextareaText(value: string, edited: string, caret = edited.length, insertion?: TextareaSelection): string {
  if (!value.includes("\r")) return edited;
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

/** Remember the native selection before insertion, without handling the edit ourselves. */
function createTextareaTextEditor() {
  let insertion: (TextareaSelection & { input: HTMLTextAreaElement }) | undefined;
  return {
    beforeInput(event: InputEvent & { currentTarget: HTMLTextAreaElement }) {
      const input = event.currentTarget;
      const { value, selectionStart, selectionEnd } = input;
      insertion = event.inputType.startsWith("insert") ? { input, value, selectionStart, selectionEnd } : undefined;
    },
    edit(value: string, input: HTMLTextAreaElement): string {
      const selection = insertion?.input === input ? insertion : undefined;
      insertion = undefined;
      return editedTextareaText(value, input.value, input.selectionStart, selection);
    },
  };
}

/** Copy the original selection where the textarea's displayed text differs. */
export function copyTextareaText(value: string, event: ClipboardEvent & { currentTarget: HTMLTextAreaElement }): void {
  if (!event.clipboardData || !value.includes("\r")) return;
  const text = rawSelection(value, event.currentTarget);
  if (!text.includes("\r")) return;
  event.clipboardData.setData("text/plain", text);
  event.preventDefault();
  // Some WebViews normalize carriage returns when reading plain clipboard text.
  event.clipboardData.setData(rawTextareaMime, JSON.stringify(text));
}

/** Keep native paste history unless the displayed text cannot identify the raw change. */
function pastedTextareaText(
  value: string, event: ClipboardEvent & { currentTarget: HTMLTextAreaElement },
): string | undefined {
  const clipboard = event.clipboardData;
  if (!clipboard) return;
  let pasted = clipboard.getData("text/plain");
  if (!pasted) return;
  const exact = clipboard.getData(rawTextareaMime);
  if (exact) {
    try {
      const raw: unknown = JSON.parse(exact);
      if (typeof raw === "string" && textForTextarea(raw) === textForTextarea(pasted)) pasted = raw;
    } catch { /* Use the plain representation if the exact text is malformed. */ }
  }
  if (!pasted.includes("\r")) {
    if (!value.includes("\r")) return;
    const selected = rawSelection(value, event.currentTarget);
    if (selected === pasted || textForTextarea(selected) !== pasted) return;
  }
  event.preventDefault();
  const { selectionStart, selectionEnd } = event.currentTarget;
  event.currentTarget.setRangeText(textForTextarea(pasted), selectionStart, selectionEnd, "end");
  return replaceTextareaRange(value, selectionStart, selectionEnd, pasted);
}

type TextBinding = { value: string; edit: (value: string) => void };

/** Bind a textarea without letting the WebView normalize stored line endings. */
export function rawText(input: HTMLTextAreaElement, binding: TextBinding) {
  const editor = createTextareaTextEditor();
  function update(next: TextBinding) {
    binding = next;
    const displayed = textForTextarea(next.value);
    if (input.value !== displayed) input.value = displayed;
  }
  update(binding);
  const listeners = [
    on(input, "beforeinput", editor.beforeInput),
    on(input, "input", () => binding.edit(editor.edit(binding.value, input))),
    on(input, "copy", event => copyTextareaText(binding.value, event)),
    on(input, "paste", event => {
      const value = pastedTextareaText(binding.value, event);
      if (value !== undefined) binding.edit(value);
    }),
  ];
  return { update, destroy: () => listeners.forEach(remove => remove()) };
}
