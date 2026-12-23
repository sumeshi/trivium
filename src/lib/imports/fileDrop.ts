import { writable } from 'svelte/store';
import { caseInsensitivePickerExtensions } from '../utils/pickerExtensions.ts';

export type FileDropEvent =
  | { type: 'enter'; supported: number; ignored: number }
  | { type: 'drop'; batch: string; paths: string[]; ignored: number }
  | { type: 'over' }
  | { type: 'leave' };
export type FileDropState = { supported: number; ignored: number; blocked: string | null };
const dataExtensions = ['csv', 'json', 'jsonl', 'ndjson'];
export const DATA_FILE_TYPES = dataExtensions.map(extension => extension.toUpperCase()).join(' / ');
export const DATA_PICKER_EXTENSIONS = caseInsensitivePickerExtensions(dataExtensions);
export const UNSUPPORTED_DROP = `Only ${DATA_FILE_TYPES} files are supported.`;

/** Native file paths stay on disk. Dropping only stages the import form. */
export function createFileDrop(options: {
  blocked: () => string | null;
  select: (paths: string[]) => void;
  resolve: (batch: string, accept: boolean) => Promise<boolean>;
  notify: (message: string) => void;
}) {
  const state = writable<FileDropState | null>(null);
  let hover: FileDropState | null = null;
  let selected: string | null = null;
  let pending: string | null = null;
  const release = () => {
    pending = null;
    if (selected) void options.resolve(selected, false);
    selected = null;
  };
  let disposed = false;
  const clear = () => { if (hover) { hover = null; state.set(null); } };
  return {
    state: { subscribe: state.subscribe },
    clear, release,
    async handle(event: FileDropEvent) {
      if (disposed) return;
      if (event.type === 'leave') { clear(); return; }
      if (event.type === 'over') {
        if (!hover) return;
        const blocked = options.blocked();
        if (blocked !== hover.blocked) { hover = { ...hover, blocked }; state.set(hover); }
        return;
      }
      if (event.type === 'enter') {
        const { supported, ignored } = event;
        if (!supported && !ignored) { clear(); return; }
        hover = { supported, ignored, blocked: options.blocked() };
        state.set(hover);
        return;
      }
      clear();
      const blocked = options.blocked();
      const { batch, paths, ignored } = event;
      if (blocked) {
        if (paths.length) void options.resolve(batch, false);
        options.notify(blocked);
        return;
      }
      if (paths.length) {
        pending = batch;
        const accepted = await options.resolve(batch, true);
        if (pending !== batch) {
          if (accepted) void options.resolve(batch, false);
          return;
        }
        pending = null;
        if (!accepted) return;
        selected = batch;
        options.select(paths);
      }
      if (ignored) options.notify(paths.length
        ? `${ignored} unsupported item${ignored === 1 ? '' : 's'} skipped. ${UNSUPPORTED_DROP}`
        : UNSUPPORTED_DROP);
    },
    dispose() { clear(); release(); disposed = true; },
  };
}
