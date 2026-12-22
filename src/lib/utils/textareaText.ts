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

type Checkpoint<T> = TextState<T> & TextareaRange;

// Native history can target the last edit even when focus has moved.
const historyFor = new WeakMap<Element, (forward: boolean) => void>();

function editGroup(type: string | undefined) {
  switch (type) {
    case "insertText":
    case "insertLineBreak":
    case "insertParagraph": return "typing";
    case "insertCompositionText":
    case "deleteContentBackward":
    case "deleteContentForward": return type;
  }
}

/** Undo restores one complete edit. Different raw values can have identical textarea text. */
export function rawText<T>(input: HTMLTextAreaElement, binding: TextBinding<T>) {
  let selection: TextareaSelection | undefined;
  let paste: string | undefined;
  let group: ReturnType<typeof editGroup>;
  let lastRange: TextareaRange = input;
  let nativeStep: Checkpoint<T> | undefined;
  let historyTarget: Element | undefined;
  const undo: Checkpoint<T>[] = [], redo: Checkpoint<T>[] = [];

  function update(next: TextBinding<T>) {
    if (binding.value !== next.value) {
      undo.length = redo.length = 0;
      lastRange = input;
      historyTarget = nativeStep = group = selection = paste = undefined;
    }
    binding = next;
    const displayed = textForTextarea(next.value);
    if (input.value !== displayed) input.value = displayed;
  }

  const range = () => ({ selectionStart: input.selectionStart, selectionEnd: input.selectionEnd });
  const capture = () => { selection = { value: input.value, ...range() }; };

  function snapshot({ selectionStart, selectionEnd }: TextareaRange): Checkpoint<T> {
    return { value: binding.value, metadata: binding.metadata, selectionStart, selectionEnd };
  }

  function commit({ value, metadata }: TextState<T>) {
    binding = { value, metadata, edit: binding.edit };
    binding.edit(value, metadata);
  }

  function syncInput(next?: TextareaRange) {
    group = selection = paste = undefined;
    update(binding);
    if (next) {
      input.selectionStart = next.selectionStart;
      input.selectionEnd = next.selectionEnd;
      lastRange = range();
    }
  }

  function restore(forward: boolean) {
    if (input.disabled || input.readOnly) return;
    if (input.ownerDocument && input.ownerDocument.activeElement !== input) input.focus({ preventScroll: true });
    const next = (forward ? redo : undo).pop();
    if (next) {
      // Some native commands fire only input, after moving the selection.
      (forward ? undo : redo).push(snapshot(selection ?? lastRange));
      commit(next);
    }
    syncInput(next);
  }

  function record(type: string | undefined) {
    const kind = editGroup(type);
    const continues = kind && kind === group && (kind === "insertCompositionText"
      || (selection?.selectionStart === lastRange.selectionStart && selection.selectionEnd === lastRange.selectionStart));
    group = kind;
    lastRange = range();
    redo.length = 0;
    if (continues) return;

    undo.push(snapshot(selection ?? input));
    let size = binding.value.length;
    for (let i = undo.length - 2; i >= 0; i--) {
      size += undo[i].value.length;
      if (size > 1024 * 1024 || undo.length - i > 100) {
        undo.splice(0, i + 1);
        break;
      }
    }
  }

  function history(event: Event & { inputType?: string }) {
    const active = input.ownerDocument?.activeElement ?? input;
    const target = historyTarget ?? active;
    historyTarget = undefined;
    if (event.inputType !== "historyUndo" && event.inputType !== "historyRedo") return false;
    if (event.type === "beforeinput") {
      // Let the browser advance its menu history. It may move focus before input.
      if (historyFor.has(active)) historyTarget = active;
      else event.preventDefault();
      return true;
    }
    if (target !== input) syncInput(selection ?? lastRange);
    historyFor.get(target)?.(event.inputType === "historyRedo");
    return true;
  }

  update(binding);
  historyFor.set(input, restore);
  const forgetNativeStep = () => { nativeStep = undefined; };
  const listeners = [
    on(input, "blur", () => { group = selection = paste = undefined; }),
    on(input, "compositionstart", () => { group = undefined; }),
    on(input, "keydown", event => {
      if (event.defaultPrevented || event.isComposing || event.altKey || !(event.ctrlKey || event.metaKey)
        || input.readOnly || input.disabled) return;
      const key = event.key.toLowerCase();
      if (key !== "z" && key !== "y") return;
      event.preventDefault();
      const forward = key === "y" || event.shiftKey;
      const stack = forward ? redo : undo;
      const step = stack.at(-1);
      if (!step) return;
      capture();
      // Browser history can merge edits or switch fields. Only the latest
      // native edit and its inverse are known to belong to this control.
      if (step === nativeStep) {
        input.ownerDocument?.execCommand?.(forward ? "redo" : "undo");
        if (stack.at(-1) !== step) return;
        nativeStep = undefined;
      }
      restore(forward);
    }),
    on(input, "beforeinput", event => {
      capture();
      history(event);
    }),
    on(input, "input", (event: Event & { inputType?: string }) => {
      if (!history(event)) {
        const next = paste !== undefined && textForTextarea(paste) === input.value
          ? paste : editedTextareaText(binding.value, input.value, input.selectionStart, selection);
        record(event.inputType);
        selection = paste = undefined;
        commit({ value: next });
      }
      nativeStep = (event.inputType === "historyUndo" ? redo : undo).at(-1);
      input.ownerDocument?.addEventListener?.("input", forgetNativeStep, { capture: true, once: true });
    }),
    on(input, "copy", event => copyTextareaText(binding.value, event)),
    on(input, "cut", event => {
      if (input.readOnly || input.disabled || event.defaultPrevented || input.ownerDocument.activeElement !== input) return;
      copyTextareaText(binding.value, event);
      if (event.defaultPrevented) {
        input.ownerDocument.execCommand("delete");
        // End WebKit's delete run as well as our own before the next backspace.
        input.setSelectionRange(input.selectionStart, input.selectionStart);
        group = undefined;
      }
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
  return {
    update,
    destroy() {
      input.ownerDocument?.removeEventListener?.("input", forgetNativeStep, true);
      historyFor.delete(input);
      listeners.forEach(remove => remove());
    },
  };
}
