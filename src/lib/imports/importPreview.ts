import { get, writable } from 'svelte/store';
import type { Backend, PreviewImportArgs } from '../backend';
import type { ImportPreview } from '../types';
import { errorMessage } from '../errors.ts';
import { createOwnedRequests } from '../workspace/requests.ts';
import { columnLayout, isCsvSource, sameSources, type ImportColumns } from './importOptions.ts';

export interface ImportPreviewState {
  loading: boolean;
  result: ImportPreview | null;
  error: string;
}

export interface ColumnMatch {
  path: string;
  applied: number;
  changed: string[];
  failed: number;
}

export function createImportPreview(backend: Pick<Backend, 'previewImport' | 'cancelRequest'>) {
  const state = writable<ImportPreviewState>({ loading: false, result: null, error: '' });
  const match = writable<{ checking: true; path: string } | (ColumnMatch & { checking: false }) | null>(null);
  const reads = createOwnedRequests();
  let revision = 0;
  let sample: Promise<ImportPreview | undefined> | undefined;
  let signature = '';
  let disposed = false;
  let current: PreviewImportArgs | null = null;
  const sourceTokens = new Map<string, string>();

  function configure(request: Omit<PreviewImportArgs, 'requestId'> | null, selectionRevision = 0): void {
    if (disposed) return;
    const snapshot = request ? structuredClone(request) : null;
    const next = JSON.stringify([selectionRevision, snapshot]);
    if (signature === next) return;
    signature = next;
    revision = selectionRevision;
    sample = undefined;
    current = snapshot;
    reads.cancel('import-preview');
    state.set({ loading: snapshot !== null, result: null, error: '' });
    if (!snapshot) return;
    sample = reads.runUntilCancelled('import-preview', backend,
      requestId => backend.previewImport({ ...snapshot, requestId }));
    void sample.then(result => {
      if (result && !disposed && current === snapshot) {
        if (result.previewToken) sourceTokens.set(snapshot.path, result.previewToken);
        else sourceTokens.delete(snapshot.path);
        state.set({ loading: false, result, error: '' });
      }
    }, error => {
      if (!disposed && current === snapshot) {
        // Keep any earlier token for this path: a failed refresh must not
        // turn a changed source into an unbound import.
        state.set({
          loading: false, result: null, error: errorMessage(error, 'Preview unavailable.'),
        });
      }
    });
  }

  async function visibleSample(request: PreviewImportArgs) {
    if (current?.path !== request.path) return;
    configure(request, revision);
    const visible = sample;
    try {
      return await visible;
    } catch (error) {
      // Closing the preview still allows a background schema check.
      if (visible === sample) throw error;
    }
  }

  function cancelMatching() {
    reads.cancel('match-columns');
    match.set(null);
  }

  async function matchingFiles(paths: readonly string[], delimiters: ReadonlyMap<string, string>,
    apply: (paths: string[], selection: ImportColumns) => void) {
    const source = current;
    const result = get(state).result;
    if (disposed || get(match)?.checking || !source || !result?.columnSources?.length || !paths.includes(source.path)) return;
    const layout = columnLayout(result);
    const excluded = source.importOptions?.excludedColumns ?? [];
    if (excluded.length >= layout.sources.length) return;
    const batch = { checking: true, path: source.path } as const;
    match.set(batch);
    const matches = new Map<string, string>();
    const changed: string[] = [];
    let failed = 0;
    const csv = isCsvSource(source.path);
    const importOptions = source.importOptions && { ...source.importOptions };
    if (importOptions) delete importOptions.excludedColumns;
    for (const path of paths) {
      if (path === source.path || isCsvSource(path) !== csv) continue;
      try {
        const sample = await reads.runUntilCancelled('match-columns', backend, requestId => backend.previewImport({
          path, requestId, columnsOnly: true, delimiter: delimiters.get(path) ?? '', importOptions, restoreAnnotations: source.restoreAnnotations,
        }));
        if (!sample) return;
        const expected = sourceTokens.get(path);
        if (expected !== undefined && expected !== sample.previewToken) changed.push(path);
        else if (sameSources(layout, columnLayout(sample))) matches.set(path, sample.previewToken);
      } catch {
        failed++;
      }
      if (get(match) !== batch) return;
    }
    // Only a visible preview can replace a token. Bind new files once the batch completes.
    for (const [path, token] of matches) if (!sourceTokens.has(path)) sourceTokens.set(path, token);
    if (matches.size) apply([...matches.keys()], { ...layout, excluded });
    match.set({ checking: false, path: source.path, applied: matches.size, changed, failed });
  }

  return {
    state: { subscribe: state.subscribe },
    match: { subscribe: match.subscribe },
    configure, matchingFiles, cancelMatching, visibleSample,
    reset(retryPaths?: readonly string[]) {
      cancelMatching();
      configure(null);
      if (!retryPaths || !sourceTokens.size) return sourceTokens.clear();
      const retained = new Set(retryPaths);
      for (const path of sourceTokens.keys()) if (!retained.has(path)) sourceTokens.delete(path);
    },
    sourceToken(path: string): string | undefined {
      return sourceTokens.get(path);
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      current = null;
      match.set(null);
      sourceTokens.clear();
      reads.dispose();
    },
  };
}
