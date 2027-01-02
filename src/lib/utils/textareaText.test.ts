import assert from "node:assert/strict";
import test from "node:test";
import { applyTextHistory, trackTextHistory } from "./textHistory.ts";
import { textForTextarea } from "./clipboard.ts";
import { editedTextareaText, filterText, rawText, replaceTextareaRange } from "./textareaText.ts";

test("edits and paste retain the original line endings around the changed exact value", () => {
  const raw = "alpha\r\nbeta\rgamma\n";
  assert.equal(textForTextarea(raw), "alpha\nbeta\ngamma\n");
  assert.equal(editedTextareaText(raw, "alpha\nbeta\ngamma\nX"), raw + "X");
  assert.equal(editedTextareaText(raw, "alpha\nB\ngamma\n", 7), "alpha\r\nB\rgamma\n");
  assert.equal(editedTextareaText("a\r\n\rb", "a\nb", 1), "a\rb");
  assert.equal(editedTextareaText("a\r\n\rb", "a\nb", 2), "a\r\nb");
  assert.equal(editedTextareaText("alpha\nbeta", "alpha\nbetaX"), "alpha\nbetaX");
  assert.equal(replaceTextareaRange(raw, 6, 10, "left\r\nright"), "alpha\r\nleft\r\nright\rgamma\n");
  assert.equal(replaceTextareaRange("alpha\r\nbeta", 0, 10, "alpha\nbeta"), "alpha\nbeta");
});

test("deleting, typing or pasting next to a lone CR keeps separate visible line breaks", () => {
  assert.equal(textForTextarea(editedTextareaText("a\rX\nb", "a\n\nb", 2)), "a\n\nb");
  assert.equal(textForTextarea(editedTextareaText("a\rb", "a\n\nb", 3)), "a\n\nb");
  const pasted = replaceTextareaRange("a\rX\nb", 2, 3, "\nleft\r\nright\r");
  assert.equal(textForTextarea(pasted), "a\n\nleft\nright\n\nb");
  assert.ok(pasted.includes("left\r\nright"));
});

test("copy writes original carriage returns only when they are within the selection", () => {
  const raw = "a\r\nb\rc\nd";
  const copied: [string, string][] = [];
  const input = textarea(1, 5);
  input.readOnly = true;
  const field = rawText(input, { value: raw });
  const copy = (start: number, end: number) => {
    input.selectionStart = start;
    input.selectionEnd = end;
    return input.dispatchEvent(Object.assign(new Event("copy", { cancelable: true }), {
      clipboardData: { setData: (format: string, value: string) => copied.push([format, value]) },
    }));
  };
  assert.equal(copy(1, 5), false);
  assert.equal(copy(4, 7), true);
  assert.equal(copy(0, 0), true);
  field.destroy();
  assert.deepEqual(copied, [["text/plain", "\r\nb\rc"], ["application/x-trivium-raw-text", JSON.stringify("\r\nb\rc")]]);
});

function textarea(start: number, end = start): HTMLTextAreaElement {
  const input = Object.assign(new EventTarget(), {
    value: "", selectionStart: start, selectionEnd: end,
  }) as HTMLTextAreaElement;
  return Object.assign(input, { ownerDocument: { activeElement: input } });
}

function menuUndo(input: HTMLTextAreaElement) {
  const event = Object.assign(new Event("beforeinput", { cancelable: true }), { inputType: "historyUndo" });
  assert.equal(input.dispatchEvent(event), false, "cancel the document-wide edit");
}

function typeText(input: HTMLTextAreaElement, text: string) {
  for (const char of text) {
    input.dispatchEvent(Object.assign(new Event("beforeinput"), { inputType: "insertText" }));
    const start = input.selectionStart;
    input.value = input.value.slice(0, start) + char + input.value.slice(input.selectionEnd);
    input.selectionStart = input.selectionEnd = start + char.length;
    input.dispatchEvent(Object.assign(new Event("input"), { inputType: "insertText" }));
  }
}

test("bound fields preserve raw edits, distinguish identical-looking pastes and release listeners", () => {
  const input = textarea(5);
  let value = "first\r\nsecond";
  const edit = (next: string) => { value = next; field.update({ value, edit }); };
  const field = rawText(input, { value, edit });
  assert.equal(input.value, "first\nsecond");
  input.dispatchEvent(Object.assign(new Event("beforeinput"), { inputType: "insertLineBreak" }));
  input.value = "first\n\nsecond";
  input.selectionStart = input.selectionEnd = 6;
  input.dispatchEvent(new Event("input"));
  assert.equal(value, "first\n\r\nsecond");

  const paste = (text: string, exact?: string) => {
    input.selectionStart = 0;
    input.selectionEnd = input.value.length;
    const native = input.dispatchEvent(Object.assign(new Event("paste", { cancelable: true }), {
      clipboardData: { getData: (format: string) => format === "text/plain" ? text : JSON.stringify(exact) },
    }));
    assert.equal(native, true, "the WebView inserts the pasted text");
    input.value = textForTextarea(text);
    input.selectionStart = input.selectionEnd = input.value.length;
    input.dispatchEvent(Object.assign(new Event("input"), { inputType: "insertFromPaste" }));
  };
  paste(input.value);
  assert.equal(value, "first\n\nsecond");
  paste("first\nsecond", "first\r\nsecond");
  assert.equal(value, "first\r\nsecond");
  paste("first␀second", "first\0second");
  assert.equal(value, "first\0second");
  paste("first␀second");
  assert.equal(value, "first␀second");
  paste("ordinary", "different\r\ntext");
  assert.equal(value, "ordinary");
  field.destroy();
  paste("ignored\r\n");
  assert.equal(value, "ordinary");
});

test("undo restores the exact text and selection when cut dispatches only input", () => {
  const input = textarea(7);
  const original = "xyz\r\ng\0i";
  let value = original;
  const field = rawText(input, { value, edit: next => value = next });
  input.selectionStart = 1;
  input.selectionEnd = 6;
  input.ownerDocument.execCommand = command => {
    assert.equal(command, "delete");
    input.value = "xi";
    input.selectionStart = input.selectionEnd = 1;
    return input.dispatchEvent(Object.assign(new Event("input"), { inputType: "deleteContentBackward" }));
  };
  input.dispatchEvent(Object.assign(new Event("cut", { cancelable: true }), { clipboardData: { setData() {} } }));
  assert.equal(value, "xi");
  menuUndo(input);
  assert.equal(value, original);
  assert.deepEqual([input.selectionStart, input.selectionEnd], [1, 6]);
  field.destroy();
});

test("dragging text is allowed unless the selection would lose raw characters", () => {
  const input = textarea(0);
  const field = rawText(input, { value: "a\r\nb\0c␀", edit() {} });
  const drag = (start: number, end: number) => {
    input.selectionStart = start;
    input.selectionEnd = end;
    return input.dispatchEvent(new Event("dragstart", { cancelable: true }));
  };
  assert.equal(drag(1, 2), false);
  assert.equal(drag(3, 4), false);
  assert.equal(drag(4, 6), true);
  field.destroy();
});

test("native undo and redo recover exact line endings without leaking across drafts", () => {
  const input = textarea(5);
  let value = "first\r\nsecond";
  const edit = (next: string) => { value = next; field.update({ value, edit }); };
  const field = rawText(input, { value, edit });
  const change = (inputType: string, text: string) => {
    input.value = text;
    input.dispatchEvent(Object.assign(new Event("input"), { inputType }));
    return value;
  };
  assert.equal(change("deleteContentBackward", "firstsecond"), "firstsecond");
  assert.equal(change("historyUndo", "first\nsecond"), "first\r\nsecond");
  assert.equal(change("historyRedo", "firstsecond"), "firstsecond");
  change("insertFromPaste", "first\nsecond");
  change("insertText", "first\nsecondx");
  assert.equal(change("historyUndo", "first\nsecond"), "first\nsecond");
  assert.equal(change("historyUndo", "firstsecond"), "firstsecond");
  assert.equal(change("historyUndo", "first\nsecond"), "first\r\nsecond");
  edit("another");
  assert.equal(change("historyUndo", "first\nsecond"), "another");
  assert.equal(input.value, "another");
  field.destroy();
});

test("native undo restores exact values across long runs of typing and deletion", () => {
  const input = textarea(0);
  const original = "a".repeat(130) + "\r\nsecond\0";
  let value = original;
  const field = rawText(input, { value, edit: next => value = next });
  const change = (inputType: string, text: string) => {
    input.dispatchEvent(Object.assign(new Event("beforeinput"), { inputType }));
    input.value = text;
    input.selectionStart = input.selectionEnd = text.length;
    input.dispatchEvent(Object.assign(new Event("input"), { inputType }));
  };
  input.selectionEnd = input.value.length;
  const typed = "z".repeat(256);
  typeText(input, typed);
  change("historyUndo", textForTextarea(original));
  assert.equal(value, original);
  change("historyRedo", typed);
  assert.equal(value, typed);
  change("historyUndo", textForTextarea(original));
  assert.equal(value, original);

  const partial = original.slice(0, -7);
  input.selectionStart = input.selectionEnd = input.value.length;
  for (let i = input.value.length - 1; i > 0; i--) {
    if (input.value === textForTextarea(partial)) input.dispatchEvent(new Event("blur"));
    change("deleteContentBackward", input.value.slice(0, i));
  }
  change("historyUndo", textForTextarea(partial));
  assert.equal(value, partial);
  change("historyUndo", textForTextarea(original));
  assert.equal(value, original);
  field.destroy();
});

test("undo restores the edit boundary even when typing passes through the same display text", () => {
  const input = textarea(10, 11);
  const original = { value: "alpha,gamma", metadata: ["alpha", "gamma"] };
  let saved: { value: string; metadata?: string[] } = original;
  const field = rawText(input, {
    ...original, edit: (value, metadata) => { saved = { value, metadata }; },
  });
  const shortcut = (key: string, shiftKey = false) => {
    assert.equal(input.dispatchEvent(Object.assign(new Event("keydown", { cancelable: true }),
      { key, ctrlKey: true, shiftKey })), false);
  };
  typeText(input, "ax");
  shortcut("z");
  assert.deepEqual(saved, original);
  assert.deepEqual([input.selectionStart, input.selectionEnd], [10, 11]);
  shortcut("Z", true);
  assert.deepEqual(saved, { value: "alpha,gammax", metadata: undefined });
  menuUndo(input);
  assert.deepEqual(saved, original);
  typeText(input, "b");
  shortcut("y");
  assert.deepEqual(saved, { value: "alpha,gammb", metadata: undefined });
  field.destroy();
});

test("history commands keep the original field and selection when the browser targets another field", () => {
  const a = textarea(1, 4), b = textarea(0);
  const doc = { activeElement: a };
  const bind = (input: HTMLTextAreaElement, value: string) =>
    rawText(Object.assign(input, { ownerDocument: doc, focus() { doc.activeElement = input; } }), { value, edit() {} });
  const first = bind(a, "first"), second = bind(b, "");
  typeText(a, "abcd");
  a.selectionStart = a.selectionEnd = a.value.length;
  a.dispatchEvent(new Event("blur"));
  doc.activeElement = b;
  typeText(b, "other");
  doc.activeElement = a;
  menuUndo(b);
  assert.equal(doc.activeElement, a);
  assert.deepEqual([a.value, a.selectionStart, a.selectionEnd, b.value], ["first", 1, 4, "other"]);
  a.selectionStart = a.selectionEnd = 0;
  applyTextHistory(doc, true);
  assert.deepEqual([a.value, a.selectionStart, a.selectionEnd, b.value], ["fabcdt", 5, 5, "other"]);
  menuUndo(a);
  typeText(a, "X");
  assert.equal(a.value, "fXt");
  first.destroy();
  second.destroy();
});

test("a native undo over a plain field only notifies the focused binding", () => {
  const search = textarea(0), pattern = textarea(0);
  const doc = { activeElement: search };
  for (const input of [search, pattern]) {
    Object.assign(input, { ownerDocument: doc, focus() { doc.activeElement = input; } });
  }
  let query = "";
  const field = rawText(search, { value: query, edit: value => query = value });
  const plain = trackTextHistory(pattern, { value: "" });
  const changes: string[] = [];
  pattern.addEventListener("input", () => changes.push(pattern.value));
  typeText(search, "a");
  doc.activeElement = pattern;
  typeText(pattern, "b");
  doc.activeElement = search;
  menuUndo(pattern);
  assert.equal(doc.activeElement, search);
  assert.deepEqual([query, pattern.value, changes], ["", "b", ["b"]]);
  doc.activeElement = pattern;
  menuUndo(search);
  assert.equal(doc.activeElement, pattern);
  assert.deepEqual([query, search.value, pattern.value, changes], ["", "", "", ["b", ""]]);
  pattern.value = "reset";
  doc.activeElement = search;
  applyTextHistory(doc, true);
  assert.equal(query, "a");
  assert.equal(pattern.value, "reset", "a programmatic reset survives undo and redo in another field");
  doc.activeElement = pattern;
  applyTextHistory(doc, true);
  assert.equal(pattern.value, "reset", "a reset discards the old field history");
  plain.destroy();
  field.destroy();
});

test("a second long edit keeps the preceding exact value and its selection", () => {
  const input = textarea(18);
  let value = "first\r\nsecond\r\nthird";
  const field = rawText(input, { value, edit: text => value = text });
  typeText(input, "X");
  input.selectionStart = 12;
  typeText(input, "z".repeat(130));
  menuUndo(input);
  assert.equal(value, "first\r\nsecond\r\nthirdX");
  assert.deepEqual([input.selectionStart, input.selectionEnd], [12, 19]);
  field.destroy();
});

test("an IME cancellation keeps undo and redo, and a committed conversion is one edit", () => {
  const input = textarea(0);
  const doc = { activeElement: input };
  const history = trackTextHistory(input, { value: "" });
  const compose = (...updates: string[]) => {
    input.dispatchEvent(new Event("compositionstart"));
    for (const value of updates) {
      input.dispatchEvent(Object.assign(new Event("beforeinput"), { inputType: "insertCompositionText" }));
      input.value = value;
      input.selectionStart = input.selectionEnd = value.length;
      input.dispatchEvent(Object.assign(new Event("input"), { inputType: "insertCompositionText" }));
    }
    input.dispatchEvent(new Event("compositionend"));
  };
  typeText(input, "X");
  compose("Xに", "X");
  applyTextHistory(doc, false);
  assert.equal(input.value, "");
  compose("か", "");
  applyTextHistory(doc, true);
  assert.equal(input.value, "X");
  compose("Xに", "Xにほん", "X日本");
  applyTextHistory(doc, false);
  assert.equal(input.value, "X");
  applyTextHistory(doc, true);
  assert.equal(input.value, "X日本");
  history.destroy();
});

test("live filters publish only committed IME edits and keep literal values on cancellation", () => {
  const input = textarea(1);
  const changes: [string, boolean | undefined][] = [];
  const binding = { value: "A", metadata: true, edit: (text: string, exact?: boolean) => changes.push([text, exact]) };
  const field = filterText(input, binding);
  const candidate = (text: string) => {
    input.value = text;
    input.selectionStart = input.selectionEnd = text.length;
    input.dispatchEvent(new Event("input"));
  };
  input.dispatchEvent(new Event("compositionstart"));
  candidate("A文");
  field.update(binding);
  assert.equal(input.value, "A文");
  candidate("A");
  input.dispatchEvent(new Event("compositionend"));
  assert.deepEqual(changes, []);

  input.dispatchEvent(new Event("compositionstart"));
  candidate("Aに");
  candidate("A日");
  assert.deepEqual(changes, []);
  input.dispatchEvent(new Event("compositionend"));
  menuUndo(input);
  assert.deepEqual(changes, [["A日", undefined], ["A", true]]);

  input.dispatchEvent(new Event("compositionstart"));
  candidate("A本");
  input.dispatchEvent(new Event("blur"));
  input.dispatchEvent(new Event("compositionend"));
  assert.deepEqual(changes.slice(2), [["A本", undefined]]);
  field.destroy();
});
