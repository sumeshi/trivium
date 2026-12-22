import { on } from "svelte/events";

type Field = HTMLInputElement | HTMLTextAreaElement;
type Range = { selectionStart: number; selectionEnd: number };
export type TextSelection = Range & { value: string };
export type TextState<T> = { value: string; metadata?: T };
type Checkpoint<T> = TextState<T> & Range;

interface ExactText<T> {
  display: (value: string) => string;
  read: (value: string, selection?: TextSelection) => string;
  commit: (state: TextState<T>) => void;
}

// A native command can edit the last field in the document and move focus to it.
const historyFor = new WeakMap<Element, (forward: boolean) => void>();
// Chromium can emit input before focusin, without a preceding beforeinput.
const focused = new WeakMap<Document, Field>();

export function installTextHistory(doc: Document) {
  return on(doc, "focusin", () => {
    const input = doc.activeElement;
    if (input instanceof HTMLTextAreaElement || (input instanceof HTMLInputElement
      && ["text", "search", "number"].includes(input.type))) {
      if (!historyFor.has(input)) trackTextHistory(input, { value: input.value });
      focused.set(doc, input);
    } else focused.delete(doc);
  }, { capture: true });
}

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

/** Each field owns its edits, including values with identical display text. */
export function trackTextHistory<T>(input: Field, state: TextState<T>, exact?: ExactText<T>) {
  const undo: Checkpoint<T>[] = [], redo: Checkpoint<T>[] = [];
  const range = () => ({ selectionStart: input.selectionStart ?? 0, selectionEnd: input.selectionEnd ?? 0 });
  let lastRange = range();
  let selection: TextSelection | undefined;
  let group: ReturnType<typeof editGroup>;
  let menuTarget: Element | undefined;
  let notifying = false;

  function sync(next?: Range) {
    group = selection = undefined;
    const displayed = exact ? exact.display(state.value) : state.value;
    if (input.value !== displayed) input.value = displayed;
    if (next && input.selectionStart !== null) {
      input.selectionStart = next.selectionStart;
      input.selectionEnd = next.selectionEnd;
      lastRange = range();
    }
  }

  function update(next: TextState<T>) {
    const changed = next.value !== state.value;
    state = next;
    if (!changed) return;
    undo.length = redo.length = 0;
    menuTarget = undefined;
    sync();
    lastRange = range();
  }

  function syncPlainValue() {
    if (!exact && !menuTarget) update({ value: input.value });
  }

  function capture() {
    syncPlainValue();
    selection = { value: input.value, ...range() };
  }

  function snapshot({ selectionStart, selectionEnd }: Range): Checkpoint<T> {
    return { value: state.value, metadata: state.metadata, selectionStart, selectionEnd };
  }

  function restore(forward: boolean) {
    if (input.disabled || input.readOnly) return;
    if (input.ownerDocument && input.ownerDocument.activeElement !== input) input.focus({ preventScroll: true });
    const next = (forward ? redo : undo).pop();
    if (!next) { sync(); return; }
    (forward ? undo : redo).push(snapshot(selection ?? lastRange));
    state = next;
    sync(next);
    if (exact) exact.commit(next);
    else {
      // Plain bindings listen for input on the focused control, even after a redirected command.
      notifying = true;
      try { input.dispatchEvent(new Event("input", { bubbles: true })); }
      finally { notifying = false; }
    }
  }

  function record(type: string | undefined) {
    const kind = editGroup(type);
    const continues = kind && kind === group && (kind === "insertCompositionText"
      || (selection?.selectionStart === lastRange.selectionStart && selection.selectionEnd === lastRange.selectionStart));
    group = kind;
    lastRange = range();
    redo.length = 0;
    if (continues) return;

    undo.push(snapshot(selection ?? lastRange));
    let size = state.value.length;
    for (let i = undo.length - 2; i >= 0; i--) {
      size += undo[i].value.length;
      if (size > 1024 * 1024 || undo.length - i > 100) {
        undo.splice(0, i + 1);
        break;
      }
    }
  }

  function history(event: Event & { inputType?: string }) {
    if (event.inputType !== "historyUndo" && event.inputType !== "historyRedo") return false;
    const active = input.ownerDocument?.activeElement ?? input;
    if (event.type === "beforeinput") {
      if (historyFor.has(active)) menuTarget = active;
      else event.preventDefault();
    } else {
      event.stopImmediatePropagation();
      const target = menuTarget ?? focused.get(input.ownerDocument) ?? active;
      menuTarget = undefined;
      if (input !== target) sync(selection ?? lastRange);
      historyFor.get(target)?.(event.inputType === "historyRedo");
    }
    return true;
  }

  sync();
  historyFor.set(input, restore);
  const listeners = [
    on(input, "focusin", syncPlainValue),
    on(input, "blur", () => { group = selection = undefined; }),
    on(input, "compositionstart", () => { group = undefined; }),
    on(input, "keydown", (event: KeyboardEvent) => {
      if (event.defaultPrevented || event.isComposing || event.altKey || !(event.ctrlKey || event.metaKey)
        || input.readOnly || input.disabled) return;
      const key = event.key.toLowerCase();
      if (key !== "z" && key !== "y") return;
      event.preventDefault();
      capture();
      const forward = key === "y" || event.shiftKey;
      const stack = forward ? redo : undo;
      const step = stack.at(-1);
      if (!step) return;
      // Advance the native menu for every command. Some engines merge multiple edits.
      input.ownerDocument?.execCommand?.(forward ? "redo" : "undo");
      if (stack.at(-1) === step) restore(forward);
    }),
    on(input, "beforeinput", event => {
      capture();
      history(event);
    }),
    on(input, "input", (event: Event & { inputType?: string }) => {
      if (notifying || history(event)) return;
      record(event.inputType);
      state = { value: exact ? exact.read(state.value, selection) : input.value };
      selection = undefined;
      exact?.commit(state);
    }, { capture: true }),
  ];
  return {
    update,
    get value() { return state.value; },
    breakGroup() { group = undefined; },
    destroy() {
      if (focused.get(input.ownerDocument) === input) focused.delete(input.ownerDocument);
      historyFor.delete(input);
      listeners.forEach(remove => remove());
    },
  };
}
