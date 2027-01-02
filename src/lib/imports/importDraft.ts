import { derived, get, writable, type Writable } from "svelte/store";
import type { Backend, CreateProjectArgs } from "../backend";
import type { ImportOptions } from "../types";
import { createOwnedRequests } from "../workspace/requests.ts";
import { createImportPreview } from "./importPreview.ts";
import {
  columnLayout, createColumnPool, defaultImportOptions, isCsvSource, recheckedSelection,
  withImportColumns, type ImportColumns,
} from "./importOptions.ts";

export interface ImportDraft {
  pendingFilePaths: string[];
  pendingDelimiters: ReadonlyMap<string, string>;
  pendingColumns: ReadonlyMap<string, ImportColumns>;
  pendingRestoreAnnotations: boolean;
  pendingImportOptions: ImportOptions;
  importFailures: ProjectImportFailure[];
}

export interface ProjectImportFailure {
  path: string;
  fileName: string;
  message: string;
}

function retainFiles<T>(settings: ReadonlyMap<string, T>, paths: readonly string[]) {
  const retained = new Map<string, T>();
  for (const path of paths) {
    const value = settings.get(path);
    if (value !== undefined) retained.set(path, value);
  }
  return retained;
}

export function initialImportDraft(pendingFilePaths: string[] = [], pendingDelimiters = new Map<string, string>()): ImportDraft {
  return {
    pendingFilePaths, pendingDelimiters, pendingColumns: new Map<string, ImportColumns>(),
    pendingImportOptions: defaultImportOptions(), pendingRestoreAnnotations: false, importFailures: [],
  };
}

// Draft updates share the project store so tabs and import failures can be published together.
export function createImportDraft<T extends ImportDraft & { creating: boolean }>(
  state: Writable<T>, backend: Pick<Backend, "previewImport" | "cancelRequest">,
) {
  const pendingDescription = writable("");
  const preview = createImportPreview(backend);
  const columnReads = createOwnedRequests();

  const importBlocker = derived([state, preview.match], ([$state, match]) => {
    if (!$state.pendingFilePaths.length) return "Select a CSV, JSON, JSONL, or NDJSON file first.";
    if ($state.creating) return "Files are already being imported.";
    if (match?.checking) return "Wait for the column check to finish.";
    for (const { sources, excluded, check } of $state.pendingColumns.values()) {
      if (check || excluded.length >= sources.length) return "Select at least one column in each file.";
    }
    return "";
  });
  const canCreateProject = derived(importBlocker, message => !message);

  function setPendingDelimiter(path: string, delimiter: string) {
    const current = get(state);
    if (!isCsvSource(path) || !current.pendingFilePaths.includes(path)) return;
    if (delimiter === (current.pendingDelimiters.get(path) ?? "")) return;
    const delimiters = new Map(current.pendingDelimiters).set(path, delimiter);
    setPendingImportOptions(current.pendingImportOptions, current.pendingRestoreAnnotations, delimiters);
  }

  function applyMatchingColumns() {
    const { creating, pendingFilePaths, pendingDelimiters } = get(state);
    if (!creating) return preview.matchingFiles(pendingFilePaths, pendingDelimiters, updateColumns);
  }

  function setPendingColumns(paths: readonly string[], selection: ImportColumns) {
    preview.cancelMatching();
    updateColumns(paths, selection);
  }

  function updateColumns(paths: readonly string[], selection: ImportColumns) {
    state.update(value => {
      if (value.creating) return value;
      const targets = new Set(paths);
      const pendingColumns = new Map(value.pendingColumns);
      for (const path of value.pendingFilePaths) {
        if (!targets.has(path)) continue;
        if (selection.excluded.length) pendingColumns.set(path, selection);
        else pendingColumns.delete(path);
      }
      return { ...value, pendingColumns };
    });
  }

  function setPendingRestoreAnnotations(restore: boolean) {
    setPendingImportOptions(get(state).pendingImportOptions, restore);
  }

  function setPendingImportOptions(options: ImportOptions, restore = get(state).pendingRestoreAnnotations,
    pendingDelimiters = get(state).pendingDelimiters) {
    const current = get(state);
    const previous = current.pendingImportOptions;
    const pendingRestoreAnnotations = restore && options.hasHeaders && current.pendingFilePaths.some(isCsvSource);
    const pendingColumns = new Map(current.pendingColumns);
    columnReads.cancelAll();
    preview.cancelMatching();
    for (const [path, selection] of pendingColumns) {
      const csv = isCsvSource(path);
      if (options.encoding !== previous.encoding || (csv && options.hasHeaders !== previous.hasHeaders)
          || pendingDelimiters.get(path) !== current.pendingDelimiters.get(path)) {
        pendingColumns.set(path, { ...selection, check: "schema" });
      } else if (options.recover !== previous.recover || (csv && pendingRestoreAnnotations !== current.pendingRestoreAnnotations)) {
        pendingColumns.set(path, { ...selection, check: selection.check ?? "width" });
      }
    }
    state.set({ ...current, pendingImportOptions: { ...options }, pendingDelimiters, pendingColumns, pendingRestoreAnnotations });
    void recheckColumns(get(state));
  }

  async function recheckColumns(snapshot: ImportDraft) {
    const { pendingImportOptions: options, pendingRestoreAnnotations, pendingDelimiters } = snapshot;
    const refreshed = new Map<string, ImportColumns>();
    const share = createColumnPool();
    for (const [path, selection] of snapshot.pendingColumns) {
      if (get(state).pendingImportOptions !== options) return;
      if (!selection.check || get(state).pendingColumns.get(path) !== selection) continue;
      const request = {
        path, delimiter: pendingDelimiters.get(path) ?? "", importOptions: withImportColumns(options, selection),
        restoreAnnotations: pendingRestoreAnnotations && isCsvSource(path),
      };
      try {
        const visible = await preview.visibleSample(request);
        if (get(state).pendingImportOptions !== options) return;
        if (get(state).pendingColumns.get(path) !== selection) continue;
        const sample = visible ?? await columnReads.runUntilCancelled("columns", backend, requestId =>
          backend.previewImport({ ...request, requestId, columnsOnly: true, importOptions: options }));
        if (!sample) return;
        const checked = recheckedSelection(selection, columnLayout(sample));
        if (checked) refreshed.set(path, share(checked));
      } catch { /* The preview offers a reset for invalid selections. */ }
    }
    if (!refreshed.size || get(state).pendingImportOptions !== options) return;
    state.update(value => {
      const pendingColumns = new Map(value.pendingColumns);
      for (const [path, current] of pendingColumns) {
        const checked = current === snapshot.pendingColumns.get(path) ? refreshed.get(path) : undefined;
        pendingColumns.set(path, checked ?? share(current));
      }
      return { ...value, pendingColumns };
    });
  }

  function setPendingFiles(paths: string[]) {
    columnReads.cancelAll();
    preview.reset();
    const pendingFilePaths = [...new Set(paths.filter((path) => path.length > 0))];
    state.update((value) => ({
      ...value, ...initialImportDraft(pendingFilePaths, retainFiles(value.pendingDelimiters, pendingFilePaths)),
    }));
  }

  function resetPending() {
    pendingDescription.set("");
    setPendingFiles([]);
  }

  function snapshot() {
    const blocker = get(importBlocker);
    if (blocker) throw new Error(blocker);
    const { pendingFilePaths, pendingImportOptions, pendingColumns, pendingDelimiters, pendingRestoreAnnotations } = get(state);
    const paths = [...pendingFilePaths];
    const options = { ...pendingImportOptions };
    const description = get(pendingDescription) || null;

    function request(path: string, requestId: string): CreateProjectArgs {
      const csv = isCsvSource(path);
      const columns = pendingColumns.get(path);
      const previewToken = preview.sourceToken(path);
      return {
        path, requestId, description,
        ...(previewToken ? { previewToken } : {}),
        delimiter: pendingDelimiters.get(path) ?? "",
        restoreAnnotations: pendingRestoreAnnotations && csv && options.hasHeaders,
        importOptions: {
          ...withImportColumns(options, columns),
          hasHeaders: !csv || options.hasHeaders,
          ...(columns && { expectedColumns: columns.sources, expectedHeaderWidth: columns.csvHeaderWidth }),
        },
      };
    }

    function retainForRetry(remaining: string[]) {
      if (!remaining.length) return resetPending();
      preview.reset(remaining);
      state.update(value => ({
        ...value, pendingFilePaths: remaining,
        pendingDelimiters: retainFiles(pendingDelimiters, remaining),
        pendingColumns: retainFiles(pendingColumns, remaining),
        pendingImportOptions: options,
        pendingRestoreAnnotations: pendingRestoreAnnotations && remaining.some(isCsvSource),
      }));
    }

    return { paths, request, retainForRetry };
  }

  return {
    controls: {
      preview, pendingDescription, canCreateProject, setPendingDelimiter, setPendingColumns, applyMatchingColumns,
      setPendingFiles, setPendingRestoreAnnotations, setPendingImportOptions, resetPending,
    },
    snapshot,
    dispose() {
      preview.dispose();
      columnReads.dispose();
      pendingDescription.set("");
    },
  };
}
