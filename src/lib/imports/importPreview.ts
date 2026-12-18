import { get, writable } from 'svelte/store';
import type { Backend, PreviewImportArgs } from '../backend';
import type { ImportPreview } from '../types';
import { errorMessage } from '../errors.ts';
import { createOwnedRequests } from '../workspace/requests.ts';
import { isCsvSource } from './importOptions.ts';

export interface ImportPreviewState {
  loading: boolean;
  result: ImportPreview | null;
  error: string;
}

/** Only an enabled preview supplies a request; no file reads happen otherwise. */
export function createImportPreview(backend: Pick<Backend, 'previewImport' | 'cancelRequest'>) {
  const state = writable<ImportPreviewState>({ loading: false, result: null, error: '' });
  const reads = createOwnedRequests();
  let signature = '';
  let disposed = false;
  let current: PreviewImportArgs | null = null;

  function configure(request: Omit<PreviewImportArgs, 'requestId'> | null, selectionRevision = 0): void {
    if (disposed) return;
    const snapshot = request ? structuredClone(request) : null;
    const next = JSON.stringify([selectionRevision, snapshot]);
    if (signature === next) return;
    signature = next;
    current = snapshot;
    reads.cancelAll();
    state.set({ loading: snapshot !== null, result: null, error: '' });
    if (!snapshot) return;
    void reads.run('import-preview', backend,
      requestId => backend.previewImport({ ...snapshot, requestId }))
      .then(result => {
        if (!disposed && current === snapshot) state.set({ loading: false, result, error: '' });
      }, error => {
        if (!disposed && current === snapshot) state.set({
          loading: false, result: null, error: errorMessage(error, 'Preview unavailable.'),
        });
      });
  }

  async function matchingFiles(paths: readonly string[], delimiters: ReadonlyMap<string, string>) {
    const source = current;
    const columns = get(state).result?.columnSources;
    if (disposed || !source || !columns?.length) return;
    const matches: string[] = [];
    let failed = 0;
    const csv = isCsvSource(source.path);
    const importOptions = source.importOptions && { ...source.importOptions };
    if (importOptions) delete importOptions.excludedColumns;
    for (const path of paths) {
      if (path === source.path || isCsvSource(path) !== csv) continue;
      try {
        const sample = await reads.run('match-columns', backend, requestId => backend.previewImport({
          path, requestId, columnsOnly: true, delimiter: delimiters.get(path) ?? '', importOptions, restoreAnnotations: source.restoreAnnotations,
        }));
        const other = sample.columnSources;
        if (other?.length === columns.length && columns.every((name, index) => name === other[index])) matches.push(path);
      } catch {
        failed++;
      }
      if (disposed || current !== source) return;
    }
    return { matches, failed };
  }

  return {
    state: { subscribe: state.subscribe },
    configure, matchingFiles,
    dispose() {
      if (disposed) return;
      disposed = true;
      current = null;
      reads.dispose();
    },
  };
}
