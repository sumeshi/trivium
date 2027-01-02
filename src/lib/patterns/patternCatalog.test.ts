import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { ensureFormatsLoaded, filterFormats, formats, formatCatalogError, formatCatalogWarnings, formatCatalogLoaded, formatCatalogLoading, saveCustomFormat, deleteCustomFormat } from "./patternCatalog.ts";
import type { FormatCatalogBackend } from "./patternCatalog.ts";
import type { FormatCatalog, FormatCatalogEntry, FormatDefinition } from "./formats.ts";

const definition: FormatDefinition = { id: "ip", name: "IPv4", pattern: "[0-9.]+" };
const entry: FormatCatalogEntry = { definition, builtin: false };
const catalog: FormatCatalog = { entries: [entry], warnings: [] };

test("pattern pickers match literal names with Unicode case folding", () => {
  const custom = { ...entry, definition: { ...definition, name: "[ΟΣ]" } };
  assert.deepEqual(filterFormats([entry, custom], " [οσ] "), [custom]);
  assert.deepEqual(filterFormats([entry, custom], ".*"), []);
});

function backend(overrides: Partial<FormatCatalogBackend> = {}): FormatCatalogBackend {
  return { listFormats: async () => catalog,
    saveFormat: async (format: FormatDefinition) => ({ definition: format, builtin: false }),
    deleteFormat: async () => {}, ...overrides };
}

test("catalog loading is shared and late backend responses cannot replace the current catalog", async () => {
  const first = Promise.withResolvers<FormatCatalog>();
  let calls = 0;
  const a = backend({ listFormats: () => { calls++; return first.promise; } });
  const loading = ensureFormatsLoaded(a);
  assert.equal(ensureFormatsLoaded(a), loading);
  assert.equal(calls, 1);
  const b = backend({ listFormats: async () => ({ entries: [{ ...entry, definition: { ...definition, id: "b", name: "New backend" } }], warnings: ["Ignored broken.json"] }) });
  await ensureFormatsLoaded(b);
  first.resolve(catalog); await loading;
  assert.equal(get(formats)[0].definition.name, "New backend");
  assert.equal(get(formatCatalogError), null);
  assert.deepEqual(get(formatCatalogWarnings), ["Ignored broken.json"]);
});

test("catalog mutations serialize without changing frozen definitions already applied to a case", async () => {
  const first = Promise.withResolvers<FormatCatalogEntry>();
  const order: string[] = [];
  const service = backend({ saveFormat: async format => {
    order.push(`save:${format.name}`);
    return format.name === "first" ? first.promise : { definition: format, builtin: false };
  }, deleteFormat: async expected => { order.push(`delete:${expected.id}`); } });
  await ensureFormatsLoaded(service);
  const frozen = structuredClone(get(formats)[0].definition);
  const saving = saveCustomFormat(service, { ...definition, name: "first" }, definition);
  const deleting = deleteCustomFormat(service, definition);
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(order, ["save:first"]);
  first.resolve({ ...entry, definition: { ...definition, name: "first" } });
  await Promise.all([saving, deleting]);
  assert.deepEqual(order, ["save:first", "delete:ip"]);
  assert.deepEqual(get(formats), []);
  assert.equal(frozen.name, "IPv4");
});

test("a failed reload reports its reason and retains the last valid definitions", async () => {
  let fail = false;
  const service = backend({ listFormats: async () => { if (fail) throw new Error("Invalid pattern regex"); return catalog; } });
  await ensureFormatsLoaded(service);
  fail = true;
  await assert.rejects(ensureFormatsLoaded(service, true), /Invalid pattern regex/);
  assert.equal(get(formats)[0].definition.id, definition.id);
  assert.equal(get(formatCatalogError), "Invalid pattern regex");
  assert.deepEqual(get(formatCatalogWarnings), []);
});

test("successful catalog loads separate warnings from load errors", async () => {
  const warnings = ["broken.json: Invalid JSON", "bad.json: Not ordinary"];
  const service = backend({ listFormats: async () => ({ entries: [entry], warnings }) });
  await ensureFormatsLoaded(service);
  assert.equal(get(formatCatalogError), null);
  assert.deepEqual(get(formatCatalogWarnings), warnings);
  assert.deepEqual(get(formats), [entry]);
  await saveCustomFormat(service, { ...definition, name: "Saved" }, definition);
  assert.deepEqual(get(formatCatalogWarnings), warnings, "a save clears reload errors but keeps unrelated catalog warnings");
  assert.equal(get(formatCatalogError), null);
});

test("catalog loading is shared and clears after success or failure", async () => {
  const pending = Promise.withResolvers<FormatCatalog>();
  const service = backend({ listFormats: () => pending.promise });
  const loading = ensureFormatsLoaded(service);
  assert.equal(ensureFormatsLoaded(service, true), loading);
  assert.equal(get(formatCatalogLoading), true);
  assert.equal(get(formatCatalogLoaded), false);
  pending.resolve(catalog);
  await loading;
  assert.equal(get(formatCatalogLoading), false);
  assert.equal(get(formatCatalogLoaded), true);
  const failing = backend({ listFormats: async () => { throw new Error("offline"); } });
  await assert.rejects(ensureFormatsLoaded(failing), /offline/);
  assert.equal(get(formatCatalogLoading), false);
  assert.equal(get(formatCatalogLoaded), false);
  assert.equal(get(formatCatalogError), "offline");
});

test("imported or retargeted pattern IDs cannot silently replace another definition", async () => {
  const saved: string[] = [];
  const service = backend({ saveFormat: async format => {
    saved.push(format.name);
    return { definition: format, builtin: false };
  } });
  const incoming = { ...definition, name: "Alternative" };
  const decision = Promise.withResolvers<boolean>();
  const asked = Promise.withResolvers<string>();
  const imported = saveCustomFormat(service, incoming, null, name => {
    asked.resolve(name);
    return decision.promise;
  });
  assert.equal(await asked.promise, "IPv4");
  assert.deepEqual(saved, []);
  decision.resolve(false);
  assert.equal(await imported, null);
  assert.deepEqual(get(formats), [entry]);
  const unrelated = { ...definition, id: "other" };
  assert.equal(await saveCustomFormat(service, incoming, unrelated), null);
  assert.equal((await saveCustomFormat(service, incoming, null, async () => true))?.definition.name, "Alternative");
  assert.deepEqual(saved, ["Alternative"]);
});

test("a second editor checks the committed version before replacing a pattern", async () => {
  const service = backend();
  const first = saveCustomFormat(service, { ...definition, name: "First edit" }, definition);
  const second = saveCustomFormat(service, { ...definition, name: "Stale edit" }, definition);
  await first;
  assert.equal(await second, null);
  assert.equal(get(formats)[0].definition.name, "First edit");
});

test("a reload started during a save cannot replace its committed catalog entry", async () => {
  const saved = Promise.withResolvers<FormatCatalogEntry>(), reloaded = Promise.withResolvers<FormatCatalog>();
  let loads = 0;
  const service = backend({ listFormats: () => ++loads === 1 ? Promise.resolve(catalog) : reloaded.promise,
    saveFormat: () => saved.promise });
  await ensureFormatsLoaded(service);
  const saving = saveCustomFormat(service, { ...definition, name: "committed" }, definition);
  await new Promise(resolve => setImmediate(resolve));
  const reload = ensureFormatsLoaded(service, true);
  assert.equal(ensureFormatsLoaded(service, true), reload);
  saved.resolve({ ...entry, definition: { ...definition, name: "committed" } });
  await saving;
  assert.equal(get(formatCatalogLoading), false);
  reloaded.resolve(catalog); await reload;
  assert.equal(get(formatCatalogLoading), false);
  assert.equal(get(formats)[0].definition.name, "committed");
});

test("a successful pattern save or delete clears an earlier catalog reload error", async () => {
  let fail = false;
  const service = backend({ listFormats: async () => {
    if (fail) throw new Error("Catalog unreadable");
    return catalog;
  } });
  await ensureFormatsLoaded(service);
  fail = true;
  await assert.rejects(ensureFormatsLoaded(service, true), /Catalog unreadable/);
  assert.equal(get(formatCatalogError), "Catalog unreadable");
  await saveCustomFormat(service, { ...definition, name: "Saved" }, definition);
  assert.equal(get(formatCatalogError), null);
  await assert.rejects(ensureFormatsLoaded(service, true), /Catalog unreadable/);
  assert.equal(get(formatCatalogError), "Catalog unreadable");
  await deleteCustomFormat(service, get(formats).find(item => item.definition.id === definition.id)!.definition);
  assert.equal(get(formatCatalogError), null);
});
