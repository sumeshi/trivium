import { on } from "svelte/events";
import { cancelPendingCopy } from "./clipboard.ts";

type Field = HTMLInputElement | HTMLTextAreaElement;
type Range = { selectionStart: number; selectionEnd: number };
export type TextSelection = Range & { value: string };
export type TextState<T> = { value: string; metadata?: T };
type Checkpoint<T> = TextState<T> & Range;
type Edit<T> = { before: Checkpoint<T>; after: Checkpoint<T> };

interface ExactText<T> {
  deferComposition: boolean;
  display: (value: string) => string;
  read: (value: string, selection?: TextSelection) => string;
  commit: (state: TextState<T>) => void;
}

type EditMenu = {
  x: number;
  y: number;
  undo: boolean;
  redo: boolean;
};

const histories = new WeakMap<Element, {
  restore: (forward: boolean) => void;
  available: () => Pick<EditMenu, "undo" | "redo">;
}>();

export function applyTextHistory(doc: Pick<Document, "activeElement">, forward: boolean) {
  if (doc.activeElement) histories.get(doc.activeElement)?.restore(forward);
}

/** Button edits need the same selection snapshot and input notification as typing. */
export function replaceFieldText(input: Field, range: "selection" | "all", text: string) {
  if (input.disabled || input.readOnly) return;
  input.focus({ preventScroll: true });
  const { selectionStart, selectionEnd } = input;
  if (selectionStart === null || selectionEnd === null) return;
  const edit = { bubbles: true, inputType: "insertReplacementText", data: text };
  if (!input.dispatchEvent(new InputEvent("beforeinput", { ...edit, cancelable: true }))) return;
  input.setRangeText(text, range === "all" ? 0 : selectionStart, range === "all" ? input.value.length : selectionEnd, "end");
  input.dispatchEvent(new InputEvent("input", edit));
}

export function installTextHistory(doc: Document, showMenu?: (menu: EditMenu) => void) {
  const copy = on(doc, "copy", cancelPendingCopy, { capture: true });
  const cut = on(doc, "cut", cancelPendingCopy, { capture: true });
  const focus = on(doc, "focusin", () => {
    const input = doc.activeElement;
    if (input instanceof HTMLTextAreaElement || (input instanceof HTMLInputElement
      && ["text", "search", "number"].includes(input.type))) {
      if (!histories.has(input)) trackTextHistory(input, { value: input.value });
    }
  }, { capture: true });
  const menu = on(doc, "contextmenu", event => {
    if (!showMenu || event.defaultPrevented) return;
    const input = event.target;
    if (!(input instanceof HTMLInputElement || input instanceof HTMLTextAreaElement)
      || input.disabled || input.readOnly) return;
    if (doc.activeElement !== input) input.focus({ preventScroll: true });
    const history = histories.get(input);
    if (!history || doc.activeElement !== input) return;
    event.preventDefault();
    showMenu({ x: event.clientX, y: event.clientY, ...history.available() });
  });
  return () => { focus(); menu(); copy(); cut(); };
}

function editGroup(type: string | undefined) {
  switch (type) {
    case "insertText":
    case "insertLineBreak":
    case "insertParagraph": return "typing";
    case "deleteContentBackward":
    case "deleteContentForward": return type;
  }
}

/** Each field owns its edits, including values with identical display text. */
export function trackTextHistory<T>(input: Field, state: TextState<T>, exact?: ExactText<T>) {
  const undo: Edit<T>[] = [], redo: Edit<T>[] = [];
  const range = () => ({ selectionStart: input.selectionStart ?? 0, selectionEnd: input.selectionEnd ?? 0 });
  let lastRange = range();
  let selection: TextSelection | undefined;
  let composition: Checkpoint<T> | undefined;
  let group: ReturnType<typeof editGroup>;
  let notifying = false;

  function sync(next?: Range) {
    group = selection = undefined;
    const displayed = exact ? exact.display(state.value) : state.value;
    // An incomplete number such as "1e" has an empty value but still contains text.
    if (input.value !== displayed || input.validity?.badInput) input.value = displayed;
    if (next && input.selectionStart !== null) {
      input.selectionStart = next.selectionStart;
      input.selectionEnd = next.selectionEnd;
    }
    lastRange = range();
  }

  function update(next: TextState<T>) {
    const pending = exact?.deferComposition && composition;
    if (pending && next.value === pending.value) {
      pending.metadata = next.metadata;
      return;
    }
    const changed = pending || next.value !== state.value;
    state = next;
    if (!changed) return;
    undo.length = redo.length = 0;
    composition = undefined;
    sync();
  }

  function syncPlainValue() {
    if (!exact) update({ value: input.value });
  }

  function captureSelection() {
    syncPlainValue();
    selection = { value: input.value, ...range() };
  }

  function snapshot({ selectionStart, selectionEnd }: Range): Checkpoint<T> {
    return { value: state.value, metadata: state.metadata, selectionStart, selectionEnd };
  }

  function restore(forward: boolean) {
    if (input.disabled || input.readOnly || composition) return;
    syncPlainValue();
    const edit = (forward ? redo : undo).pop();
    if (!edit) return;
    if (!input.validity?.badInput) (forward ? undo : redo).push(edit);
    const next = forward ? edit.after : edit.before;
    state = next;
    sync(next);
    if (exact) exact.commit(next);
    else {
      notifying = true;
      try { input.dispatchEvent(new Event("input", { bubbles: true })); }
      finally { notifying = false; }
    }
  }

  function handleNativeHistory(event: Event & { inputType?: string }) {
    if (event.inputType !== "historyUndo" && event.inputType !== "historyRedo") return false;
    // A WebView may target the last edited field or skip cancelable beforeinput.
    if (event.type === "beforeinput") {
      if (!event.cancelable) return true;
      event.preventDefault();
    } else {
      event.stopImmediatePropagation();
      sync(lastRange);
    }
    applyTextHistory(input.ownerDocument, event.inputType === "historyRedo");
    return true;
  }

  function record(previous: Checkpoint<T>) {
    redo.length = 0;
    undo.push({ before: previous, after: snapshot(lastRange) });
    let size = previous.value.length;
    for (let i = undo.length - 2; i >= 0; i--) {
      size += undo[i].before.value.length;
      if (size > 1024 * 1024 || undo.length - i > 100) {
        undo.splice(0, i + 1);
        break;
      }
    }
  }

  function finishComposition() {
    const previous = composition;
    if (!previous) return;
    composition = undefined;
    if (previous.value !== state.value) {
      record(previous);
      if (exact?.deferComposition) exact.commit(state);
    } else {
      state = previous;
      if (previous.metadata !== undefined && !exact?.deferComposition) exact?.commit(state);
    }
  }

  sync();
  histories.set(input, {
    restore,
    available() {
      syncPlainValue();
      return { undo: !composition && !!undo.length, redo: !composition && !!redo.length };
    },
  });
  const listeners = [
    on(input, "focusin", syncPlainValue),
    on(input, "blur", () => { finishComposition(); group = selection = undefined; }),
    on(input, "compositionstart", () => {
      syncPlainValue();
      group = undefined;
      composition = snapshot(range());
    }),
    on(input, "compositionend", finishComposition),
    on(input, "pointerdown", () => { group = undefined; }),
    on(input, "keydown", (event: KeyboardEvent) => {
      // Number fields don't expose the selection, even after Select All.
      if (input.selectionStart === null && (event.key.startsWith("Arrow") || event.key === "Home"
        || event.key === "End" || ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "a"))) {
        group = undefined;
      }
      if (event.defaultPrevented || event.isComposing || event.altKey || !(event.ctrlKey || event.metaKey)
        || input.readOnly || input.disabled) return;
      const key = event.key.toLowerCase();
      if (key !== "z" && key !== "y") return;
      event.preventDefault();
      restore(key === "y" || event.shiftKey);
    }),
    on(input, "beforeinput", event => {
      if (handleNativeHistory(event)) return;
      captureSelection();
    }),
    on(input, "input", (event: Event & { inputType?: string }) => {
      if (notifying || handleNativeHistory(event)) return;
      const kind = editGroup(event.inputType);
      const continues = kind && kind === group && selection?.selectionStart === lastRange.selectionStart
        && selection.selectionEnd === lastRange.selectionStart;
      const previous = !composition && !continues ? snapshot(selection ?? lastRange) : undefined;
      group = composition ? undefined : kind;
      lastRange = range();
      state = { value: exact ? exact.read(state.value, selection) : input.value };
      selection = undefined;
      if (previous) record(previous);
      else if (continues) undo[undo.length - 1].after = snapshot(lastRange);
      if (!composition || !exact?.deferComposition) exact?.commit(state);
    }, { capture: true }),
  ];
  return {
    update,
    get value() { return state.value; },
    deleteSelection() {
      // Chromium may dispatch input without beforeinput for a scripted cut.
      captureSelection();
      try { input.ownerDocument.execCommand("delete"); }
      finally { group = selection = undefined; }
    },
    destroy() {
      histories.delete(input);
      listeners.forEach(remove => remove());
    },
  };
}
