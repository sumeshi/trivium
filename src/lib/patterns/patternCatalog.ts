import { derived, get, writable } from "svelte/store";
import type { Backend } from "../backend";
import type { FormatCatalogEntry, FormatDefinition } from "./formats";
import { cloneFormat, sameFormatDefinition } from "./formats.ts";
import { acceptSavePreparation } from "../workspace/saveDrain.ts";
import { errorMessage } from "../errors.ts";
import { labelMatcher } from "../ipcValues.ts";

export type FormatCatalogBackend = Pick<Backend, "listFormats" | "saveFormat" | "deleteFormat">;

export const formats = writable<FormatCatalogEntry[]>([]);
export const formatCatalogError = writable<string | null>(null);
export const formatCatalogWarnings = writable<string[]>([]);
const loading = writable<Promise<void> | null>(null);
export const formatCatalogLoading = derived(loading, pending => !!pending);
export const formatCatalogLoaded = writable(false);
let activeBackend: FormatCatalogBackend | null = null;
let revision = 0;
let writes = Promise.resolve();

export function filterFormats(entries: FormatCatalogEntry[], query: string) {
  if (!query) return entries;
  const matches = labelMatcher(query);
  return entries.filter(entry => matches(entry.definition.name));
}

function invalidateRead() {
  revision += 1;
  loading.set(null);
  formatCatalogError.set(null);
}

/** One catalog per app backend; loading a picker never starts a data query. */
export function ensureFormatsLoaded(backend: FormatCatalogBackend, force = false): Promise<void> {
  if (activeBackend !== backend) {
    activeBackend = backend;
    invalidateRead();
    formats.set([]); formatCatalogWarnings.set([]);
    formatCatalogLoaded.set(false);
  }
  const pending = get(loading);
  if (pending) return pending;
  if (!force && get(formatCatalogLoaded)) return Promise.resolve();
  const generation = ++revision;
  const operation = (async () => {
    try {
      const { entries, warnings } = await backend.listFormats();
      if (activeBackend !== backend || revision !== generation) return;
      formats.set(entries.map(entry => ({ ...entry, definition: cloneFormat(entry.definition) })));
      formatCatalogWarnings.set(warnings);
      formatCatalogError.set(null);
      formatCatalogLoaded.set(true);
    } catch (error) {
      if (activeBackend === backend && revision === generation) {
        formatCatalogError.set(errorMessage(error, "Could not load pattern definitions."));
      }
      throw error;
    }
  })();
  loading.set(operation);
  const settled = () => { if (get(loading) === operation) loading.set(null); };
  void operation.then(settled, settled);
  return operation;
}

function enqueue<T>(work: () => Promise<T>): Promise<T> {
  // The queued lookup and replacement prompt must finish before close. The
  // backend tracks the actual storage mutation once the user accepts it.
  return acceptSavePreparation(() => {
    const next = writes.catch(() => {}).then(work);
    writes = next.then(() => {}, () => {});
    return next;
  });
}

export function saveCustomFormat(
  backend: FormatCatalogBackend, definition: FormatDefinition, original: FormatDefinition | null,
  confirmReplace: (name: string) => Promise<boolean> = async () => false,
): Promise<FormatCatalogEntry | null> {
  const snapshot = cloneFormat(definition);
  const previous = original && cloneFormat(original);
  const editing = original?.id === snapshot.id;
  return enqueue(async () => {
    await ensureFormatsLoaded(backend);
    const existing = get(formats).find(entry => entry.definition.id === snapshot.id);
    if (existing && !existing.builtin) {
      if (!sameFormatDefinition(existing.definition, snapshot) && !(previous && sameFormatDefinition(existing.definition, previous))
        && !await confirmReplace(existing.definition.name)) return null;
    }
    if (!existing && editing) throw new Error("This pattern was deleted. Save a copy with another ID.");
    const entry = await backend.saveFormat(snapshot, existing?.definition ?? null);
    if (activeBackend === backend) {
      // A reload may have read the directory before this write committed.
      invalidateRead();
      formats.update(current => {
        const next = current.filter(known => known.definition.id !== entry.definition.id);
        return [...next, { ...entry, definition: cloneFormat(entry.definition) }]
          .sort((a, b) => Number(b.builtin) - Number(a.builtin) || a.definition.name.localeCompare(b.definition.name));
      });
    }
    return entry;
  });
}

export function deleteCustomFormat(backend: FormatCatalogBackend, definition: FormatDefinition): Promise<void> {
  const expected = cloneFormat(definition);
  return enqueue(async () => {
    await ensureFormatsLoaded(backend);
    await backend.deleteFormat(expected);
    if (activeBackend === backend) {
      invalidateRead();
      formats.update(current => current.filter(entry => entry.definition.id !== expected.id));
    }
  });
}
