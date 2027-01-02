import assert from "node:assert/strict";
import { test } from "node:test";

import {
  buildCellCaches,
  copyText,
  displayText,
  exactKind,
  exactValueLabel,
  previewLabel,
  quoteValue,
} from "./ipcValues.ts";
import type { Cell, ProjectRow } from "./types";

test("typed string decoration never becomes source text", () => {
  const cell: Cell = { text: "1", kind: "string", jsonString: true, quoted: true, truncated: false, length: 1 };
  assert.equal(buildCellCaches({ code: cell }).displayCache.code, '"1"');
  assert.equal(copyText(cell), "1");
  assert.equal(exactKind(cell), "string");
  const plain = { ...cell, quoted: false, text: "alpha" };
  assert.equal(exactKind(plain), "string");
  assert.equal(exactKind({ ...plain, jsonString: false }), undefined);
  assert.equal(displayText({ ...cell, quoted: false }), "1");
});

test("hidden controls are visible in cells and labels without changing text, emoji or script direction", () => {
  for (const [text, shown] of [
    ["Task \u202e123", '"Task \\u202e123"'], ["a\u200bb", '"a\\u200bb"'], ["a\\u200bb", "a\\u200bb"],
    ["a\u00adb", '"a\\u00adb"'], ["a\u2063b", '"a\\u2063b"'],
    ["a\0b", '"a\\u0000b"'], ["مرحبا 👩‍💻", "مرحبا 👩‍💻"], ["می\u200cروم", "می\u200cروم"],
  ]) {
    const value: Cell = { text, kind: "string", truncated: false, length: text.length };
    assert.equal(displayText(value), shown);
    assert.equal(displayText(value, "detail"), shown);
    assert.equal(exactValueLabel(text, "(empty)", undefined, { valueKind: value.kind }), shown);
    assert.equal(copyText(value), text);
  }
  const text = '["a\u2067b"]';
  const array: Cell = { text, kind: "array", truncated: false, length: text.length };
  assert.equal(displayText(array), '["a\\u2067b"]');
  assert.equal(exactValueLabel(text, "(empty)", undefined, { valueKind: array.kind }), displayText(array));
  assert.equal(quoteValue(text), '"[\\"a\\u2067b\\"]"');
});

test("count labels distinguish significant whitespace and literal placeholders", () => {
  const values = ["alice", "alice ", "alice  ", "a b", "a  b", "a\tb", "", "(empty string)"];
  assert.deepEqual(values.map(value => exactValueLabel(value, "(empty string)")), [
    "alice", '"alice "', '"alice  "', "a b", '"a  b"', '"a\\tb"', "(empty string)", '"(empty string)"',
  ]);
});

test("long labels keep both ends without cutting supplementary characters", () => {
  const first = "a".repeat(255), last = "z".repeat(255);
  assert.equal(previewLabel(first + "😀" + last), first + "😀" + last);
  assert.equal(previewLabel(first + "😀hidden😀" + last), first + "…" + last);
});

test("table and detail distinguish padded strings without changing the value or flattening detail lines", () => {
  const cell = (text: string): Cell => ({ text, kind: "string", truncated: false, length: text.length });
  for (const text of ["11 ", "false ", " null", " — ", "a\tb", "  ", "\t\r\n\u2002"]) {
    assert.equal(displayText(cell(text)), JSON.stringify(text));
    assert.equal(displayText(cell(text), "detail"), JSON.stringify(text));
    assert.equal(copyText(cell(text)), text);
  }
  assert.equal(displayText(cell("a  b")), "a  b");
  const lines = cell('"line 1"\nline 2');
  assert.equal(displayText(lines), JSON.stringify(lines.text));
  assert.equal(displayText(lines, "detail"), lines.text);
});

/** Reads a cell exactly as it arrives from the Tauri IPC JSON. */
function fromIpc(json: string): Cell {
  return JSON.parse(json) as Cell;
}

function rowFromIpc(cells: Record<string, unknown>): ProjectRow {
  return JSON.parse(
    JSON.stringify({
      row_index: 0,

      cells,
      flag: "",
      tags: [],
      bookmarked: false,
    })
  ) as ProjectRow;
}

test("long integers stay exact decimal strings", () => {
  const big = fromIpc('{"text":"9007199254740993","kind":"int"}');
  const u64 = fromIpc('{"text":"18446744073709551615","kind":"int"}');

  assert.equal(displayText(big), "9007199254740993");
  assert.equal(copyText(big), "9007199254740993");
  assert.equal(displayText(u64), "18446744073709551615");
  assert.equal(copyText(u64), "18446744073709551615");

  // This is the value a Number conversion would produce; the cell never goes
  // through that path.
  assert.notEqual(copyText(big), String(Number(big.text)));
  assert.equal(String(Number(big.text)), "9007199254740992");
});

test("null, missing, and empty string are distinct", () => {
  const nullCell = fromIpc('{"text":null,"kind":"null"}');
  const missing = fromIpc('{"text":null,"kind":"missing"}');
  const empty = fromIpc('{"text":"","kind":"string"}');

  assert.equal(displayText(nullCell), "null");
  assert.equal(copyText(nullCell), "null");

  assert.equal(displayText(missing), "—");
  assert.equal(copyText(missing), "");

  assert.equal(displayText(empty), "");
  assert.equal(copyText(empty), "");

  for (const text of ["null", "—", '"null"']) {
    const literal = { ...empty, text };
    assert.equal(buildCellCaches({ literal }).displayCache.literal, JSON.stringify(text));
    assert.equal(exactValueLabel(text, "(empty string)", undefined, {}), displayText(literal));
    assert.equal(copyText(literal), text);
    assert.equal(exactKind(literal), undefined);
  }
});

test("bool cells keep their source spelling", () => {
  const truthy = fromIpc('{"text":"true","kind":"string"}');
  const falsy = fromIpc('{"text":"false","kind":"string"}');

  assert.equal(displayText(truthy), "true");
  assert.equal(copyText(falsy), "false");
});

test("table, detail, copy, and filter share the same exact string", () => {
  const row = rowFromIpc({
    c000001: { truncated: false, length: Array.from("9007199254740993").length,  text: "9007199254740993", kind: "int" },
    c000002: { truncated: false, length: null,  text: null, kind: "null" },
    c000003: { truncated: false, length: null,  text: null, kind: "missing" },
    c000004: { truncated: false, length: Array.from("").length,  text: "", kind: "string" },
  });
  const { displayCache } = buildCellCaches(row.cells);

  // Table and detail both read displayCache.
  assert.equal(displayCache.c000001, "9007199254740993");
  // The source cell provides the same hint for an untruncated cell.
  assert.equal(copyText(row.cells.c000001), "9007199254740993");
  assert.equal(copyText(row.cells.c000001), displayCache.c000001);

  assert.equal(displayCache.c000002, "null");
  assert.equal(copyText(row.cells.c000002), "null");
  assert.equal(displayCache.c000003, "—");
  assert.equal(copyText(row.cells.c000003), "");
  assert.equal(displayCache.c000004, "");
  assert.equal(copyText(row.cells.c000004), "");
});

test("a truncated cell is marked as a preview, not shown as the full value", () => {
  const preview = "x".repeat(256);
  const row = rowFromIpc({
    c000001: {
      text: preview,
      kind: "string",
      truncated: true,
      length: 300_000,
    },
  });
  const { displayCache } = buildCellCaches(row.cells);

  // The table ends the preview with an ellipsis; the raw prefix stays
  // available as the dialog's initial hint.
  assert.equal(displayCache.c000001, `${preview}…`);
  assert.equal(copyText(row.cells.c000001), preview);
  assert.notEqual(copyText(row.cells.c000001), displayCache.c000001);
});

test("cell estimates preserve both text views, preview decorations and exact datetime metadata", () => {
  const row = rowFromIpc({
    unicode: { text: "é😀", kind: "string", truncated: false },
    preview: { text: "raw", kind: "string", truncated: true, length: 50_000 },
    null: { text: null, kind: "null", truncated: false },
    missing: { text: null, kind: "missing", truncated: false },
    empty: { text: "", kind: "string", truncated: false },
    datetime: { text: "time", kind: "string", truncated: false, datetime_nanos: "1794625445123456789" },
  });
  const { cellBytes } = buildCellCaches(row.cells);
  // UTF-16 units match the existing page budget: 6 + 7 + 8 + 1 + 0 + 27.
  assert.equal(cellBytes, 49);
});

test("empty cell collections have no retained source-text estimate", () => {
  for (const cells of [null, undefined, {}]) {
    const { cellBytes, displayCache } = buildCellCaches(cells);
    assert.equal(cellBytes, 0);
    assert.deepEqual(Object.keys(displayCache), []);
  }
});
