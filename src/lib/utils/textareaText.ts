import { on } from "svelte/events";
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

type TextareaSelection = Pick<HTMLTextAreaElement, "value" | "selectionStart" | "selectionEnd">;
type TextareaRange = Omit<TextareaSelection, "value">;

function rawSelection(value: string, { selectionStart, selectionEnd }: TextareaRange): string {
  return value.slice(rawOffset(value, selectionStart), rawOffset(value, selectionEnd));
}

/** Textarea offsets count CR and CRLF as LF. Keep raw line endings outside the edit. */
export function editedTextareaText(value: string, edited: string, caret = edited.length, insertion?: TextareaSelection): string {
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
  if (!needsRawText(value)) return;
  const selected = rawSelection(value, event.currentTarget);
  if (needsRawText(selected)) setClipboardText(event, selected);
}

type TextState<T> = { value: string; metadata?: T };
type TextBinding<T> = TextState<T> & { edit: (value: string, metadata?: T) => void };

type Checkpoint<T> = TextState<T> & { displayed: string };

function remember<T>(history: Checkpoint<T>[], { value, metadata }: TextState<T>, next: TextState<T>) {
  // Plain text needs a checkpoint only at a transition or when it looks like a saved literal.
  if (metadata === undefined && next.metadata === undefined && !needsRawText(value)
    && !needsRawText(next.value) && !history.some(state => state.displayed === value)) return;
  history.push({ value, metadata, displayed: textForTextarea(value) });
  let size = value.length;
  for (let i = history.length - 2; i >= 0; i--) {
    size += history[i].value.length;
    if (size > 1024 * 1024 || history.length - i > 100) {
      // Keep the draft's starting state even when native undo outlives recent edits.
      history.splice(1, i);
      break;
    }
  }
}

/** Keep the information a native textarea cannot restore from its displayed text. */
export function rawText<T>(input: HTMLTextAreaElement, binding: TextBinding<T>) {
  let selection: TextareaSelection | undefined;
  let paste: string | undefined;
  const undo: Checkpoint<T>[] = [], redo: Checkpoint<T>[] = [];

  function update(next: TextBinding<T>) {
    if (binding.value !== next.value) {
      undo.length = redo.length = 0;
      selection = undefined;
      paste = undefined;
    }
    binding = next;
    const displayed = textForTextarea(next.value);
    if (input.value !== displayed) input.value = displayed;
  }

  function commit(value: string, type?: string) {
    const previous = binding;
    let next: TextState<T> = { value };
    if (type === "historyUndo" || type === "historyRedo") {
      const from = type === "historyUndo" ? undo : redo;
      const index = from.findLastIndex(state => state.displayed === input.value);
      if (index >= 0) {
        next = from[index];
        from.length = index;
      }
    } else redo.length = 0;
    remember(type === "historyUndo" ? redo : undo, previous, next);
    binding = { value: next.value, metadata: next.metadata, edit: previous.edit };
    binding.edit(next.value, next.metadata);
  }

  update(binding);
  const listeners = [
    on(input, "beforeinput", event => {
      const { value, selectionStart, selectionEnd } = input;
      selection = event.inputType.startsWith("insert") ? { value, selectionStart, selectionEnd } : undefined;
    }),
    on(input, "input", (event: Event & { inputType?: string }) => {
      const next = paste !== undefined && textForTextarea(paste) === input.value
        ? paste : editedTextareaText(binding.value, input.value, input.selectionStart, selection);
      selection = undefined;
      paste = undefined;
      commit(next, event.inputType);
    }),
    on(input, "copy", event => copyTextareaText(binding.value, event)),
    on(input, "cut", event => {
      if (input.readOnly || input.disabled || event.defaultPrevented || input.ownerDocument.activeElement !== input) return;
      copyTextareaText(binding.value, event);
      if (event.defaultPrevented) input.ownerDocument.execCommand("delete");
    }),
    on(input, "paste", event => {
      paste = undefined;
      if (!event.clipboardData || input.readOnly || input.disabled || event.defaultPrevented) return;
      const text = readClipboardText(event.clipboardData);
      if (text && (needsRawText(text) || needsRawText(binding.value))) {
        paste = replaceTextareaRange(binding.value, input.selectionStart, input.selectionEnd, text);
        setTimeout(() => { paste = undefined; }, 0);
      }
    }),
  ];
  return { update, destroy: () => listeners.forEach(remove => remove()) };
}
