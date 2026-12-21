import assert from "node:assert/strict";
import test from "node:test";
import { copyTextareaText, editedTextareaText, rawText, replaceTextareaRange, textForTextarea } from "./textareaText.ts";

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
  let prevented = 0;
  const event = (selectionStart: number, selectionEnd: number) => ({
    currentTarget: { selectionStart, selectionEnd },
    clipboardData: { setData: (format: string, value: string) => copied.push([format, value]) },
    preventDefault: () => { prevented++; },
  }) as unknown as ClipboardEvent & { currentTarget: HTMLTextAreaElement };
  copyTextareaText(raw, event(1, 5));
  copyTextareaText(raw, event(4, 7));
  copyTextareaText(raw, event(0, 0));
  assert.deepEqual(copied, [["text/plain", "\r\nb\rc"], ["application/x-trivium-raw-text", JSON.stringify("\r\nb\rc")]]);
  assert.equal(prevented, 1);
});

test("bound fields preserve raw edits, distinguish identical-looking pastes and release listeners", () => {
  const input = Object.assign(new EventTarget(), {
    value: "", selectionStart: 5, selectionEnd: 5,
    setRangeText(text: string, start: number, end: number) {
      this.value = this.value.slice(0, start) + text + this.value.slice(end);
    },
  });
  let value = "first\r\nsecond";
  const edit = (next: string) => { value = next; field.update({ value, edit }); };
  const field = rawText(input as unknown as HTMLTextAreaElement, { value, edit });
  assert.equal(input.value, "first\nsecond");
  input.dispatchEvent(Object.assign(new Event("beforeinput"), { inputType: "insertLineBreak" }));
  input.value = "first\n\nsecond";
  input.selectionStart = input.selectionEnd = 6;
  input.dispatchEvent(new Event("input"));
  assert.equal(value, "first\n\r\nsecond");

  const paste = (text: string, exact?: string) => {
    input.selectionStart = 0;
    input.selectionEnd = input.value.length;
    return input.dispatchEvent(Object.assign(new Event("paste", { cancelable: true }), {
      clipboardData: { getData: (format: string) => format === "text/plain" ? text : JSON.stringify(exact) },
    }));
  };
  assert.equal(paste(input.value), false);
  assert.equal(value, "first\n\nsecond");
  assert.equal(paste("first\nsecond", "first\r\nsecond"), false);
  assert.equal(value, "first\r\nsecond");
  assert.equal(paste("ordinary"), true, "native paste keeps its undo history");
  field.destroy();
  assert.equal(paste("ignored\r\n"), true);
  assert.equal(value, "first\r\nsecond");
});
