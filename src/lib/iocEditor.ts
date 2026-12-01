import { get, writable } from 'svelte/store';
import type { Backend } from './backend';
import type { IocEntry, LoadProjectResponse } from './types';
import { createCellIocEntry, iocBulkArgs, iocEntryError, prepareIocEntry } from './iocRules.ts';
import { errorMessage } from './errors.ts';
import { acceptSave } from './saveDrain.ts';

export interface IocEditorState {
  entries: IocEntry[];
  draftId: string | null;
  applyId: string | null;
  busy: boolean;
  error: string;
  notice: string;
}

interface EditorOptions {
  backend: () => Backend | null;
  project: () => LoadProjectResponse | null;
  annotationsChanged: () => void;
  saved: (projectId: string, entries: IocEntry[]) => void;
}

/** A case owns its drafts and accepted operations independently of the drawer. */
export function createIocEditor(options: EditorOptions) {
  const state = writable<IocEditorState>({ entries: [], draftId: null, applyId: null, busy: false, error: '', notice: '' });
  let owner = '';
  let generation = 0;
  let disposed = false;
  let baseline: IocEntry[] = [];
  const definitions = (entries: readonly IocEntry[]) => entries.map(({ id: _, ...entry }) => structuredClone(entry));
  const withIds = (entries: readonly IocEntry[]) => definitions(entries).map(entry => ({ ...entry,
    flag: entry.flag, id: crypto.randomUUID() }));
  const publishEntries = (entries: IocEntry[], draftId = get(state).draftId, applyId = get(state).applyId) =>
    state.update(current => ({ ...current, entries, draftId, applyId, error: '', notice: '' }));
  const editable = () => !disposed && !get(state).busy;
  const report = (error: unknown) => state.update(current => ({ ...current, error: errorMessage(error), notice: '' }));
  const replaceSaved = (entries: IocEntry[]) => {
    const next = withIds(entries);
    baseline = definitions(next);
    state.update(current => ({ ...current, entries: next, draftId: null, applyId: null }));
    options.saved(owner, definitions(next));
  };
  const changedDefinitions = (entries: IocEntry[]) => JSON.stringify(entries) !== JSON.stringify(baseline);
  const hasUnsavedChanges = () => {
    const { entries, applyId } = get(state);
    return !disposed && (applyId !== null || changedDefinitions(definitions(entries)));
  };
  const validated = (requireDraft = false): IocEntry[] | null => {
    if (!editable()) return null;
    try {
      const { entries, draftId } = get(state);
      const columns = options.project()?.columns ?? [];
      return entries.flatMap((entry, index) => {
        const prepared = prepareIocEntry(entry, index + 1);
        if (!prepared && (requireDraft || entry.id !== draftId)) {
          throw new Error(`IOC rule ${index + 1}: Enter a query first.`);
        }
        if (!prepared) return [];
        const error = iocEntryError(prepared, columns);
        if (error) throw new Error(`IOC rule ${index + 1}: ${error}`);
        return [{ ...prepared, id: entry.id }];
      });
    }
    catch (error) { report(error); return null; }
  };

  async function run(work: (api: Backend, projectId: string, current: () => boolean) => Promise<void>): Promise<boolean> {
    if (!editable()) return false;
    const api = options.backend(), projectId = owner;
    if (!api || !projectId || options.project()?.project.meta.id !== projectId) {
      report(new Error('Investigation is unavailable.'));
      return false;
    }
    const ticket = generation;
    const current = () => !disposed && generation === ticket && owner === projectId;
    state.update(value => ({ ...value, busy: true, error: '', notice: '' }));
    try {
      // The complete accepted flow survives hiding or disposing its panel.
      await acceptSave(() => work(api, projectId, current));
      return true;
    } catch (error) {
      if (current()) report(error);
      return false;
    } finally {
      if (current()) state.update(value => ({ ...value, busy: false }));
    }
  }

  const notice = (message: string) => state.update(current => ({ ...current, notice: message }));
  const append = (create: () => IocEntry): string => {
    if (!editable()) return '';
    const { entries, draftId } = get(state);
    if (draftId) return draftId;
    const entry = create();
    const id = crypto.randomUUID();
    publishEntries([...entries, { ...entry, id }], id, id);
    return id;
  };

  async function applySavedRule(
    api: Backend, projectId: string, rules: IocEntry[], index: number, current: () => boolean, definitionsSaved: boolean,
  ): Promise<void> {
    let result;
    try {
      result = await api.bulkApply(iocBulkArgs(projectId, rules[index]), () => true);
      if (!result) throw new Error('The rule application did not complete.');
    } catch (error) {
      const prefix = definitionsSaved ? 'Rules saved. ' : '';
      throw new Error(`${prefix}Apply failed: ${errorMessage(error)}`);
    }
    if (result.updated > 0 && current()) options.annotationsChanged();
    const completed = rules.map((rule, position) => {
      if (position !== index) return rule;
      const { pendingApply: _, ...definition } = rule;
      return definition;
    });
    try { await api.saveIocs({ projectId, entries: completed }); }
    catch (error) { throw new Error(`Could not save the rule's apply status: ${errorMessage(error)}`); }
    if (current()) {
      replaceSaved(completed);
      notice(`${definitionsSaved ? 'Rules saved. ' : ''}${result.updated.toLocaleString()} rows annotated.`);
    }
  }

  return {
    state: { subscribe: state.subscribe },
    initialize(projectId: string, entries: readonly IocEntry[]) {
      if (disposed) return;
      generation += 1;
      owner = projectId;
      const next = withIds(entries);
      baseline = definitions(next);
      state.set({ entries: next, draftId: null, applyId: null, busy: false, error: '', notice: '' });
    },
    add: () => append(() => ({ flag: 'critical', tag: '', query: '' })),
    addCell: (column: string, value: string) => append(() => createCellIocEntry(column, value)),
    selectForApply(id: string, selected: boolean) {
      if (!editable()) return;
      const { entries, draftId, applyId } = get(state);
      if (!selected) {
        if (id === applyId) publishEntries(entries, draftId, null);
        return;
      }
      const entry = entries.find(rule => rule.id === id);
      if (!entry || (id !== draftId && !entry.pendingApply)) return;
      if (iocEntryError(entry, options.project()?.columns ?? [])) return;
      publishEntries(entries, draftId, id);
    },
    update(id: string, field: 'flag' | 'tag' | 'query', value: string) {
      if (!editable()) return;
      publishEntries(get(state).entries.map(entry => entry.id !== id ? entry
        : { ...entry, [field]: value }));
    },
    updateCell(id: string, column: string, value: string) {
      if (!editable()) return;
      publishEntries(get(state).entries.map(entry => entry.id !== id ? entry
        : { ...entry, cell: { column, value } }));
    },
    remove(id: string) {
      if (!editable()) return;
      const { entries, draftId, applyId } = get(state);
      publishEntries(entries.filter(entry => entry.id !== id), draftId === id ? null : draftId, applyId === id ? null : applyId);
    },
    discard() {
      if (editable()) publishEntries(withIds(baseline), null, null);
    },
    hasUnsavedChanges,
    isBusy: () => !disposed && get(state).busy,
    save(): Promise<boolean> {
      const drafts = validated(true);
      if (!drafts) return Promise.resolve(false);
      const { draftId, applyId } = get(state);
      const index = drafts.findIndex(entry => entry.id === applyId);
      if (applyId && index < 0) {
        report(new Error('Enter a query before applying the selected rule.'));
        return Promise.resolve(false);
      }
      const entries = definitions(drafts.map(entry => entry.id === draftId ? { ...entry, pendingApply: true } : entry));
      const saveDefinitions = changedDefinitions(entries);
      if (!saveDefinitions && index < 0) return Promise.resolve(false);
      return run(async (api, projectId, current) => {
        if (saveDefinitions) {
          await api.saveIocs({ projectId, entries });
          if (current()) replaceSaved(entries);
        }
        if (index >= 0) await applySavedRule(api, projectId, entries, index, current, saveDefinitions);
        else if (current()) notice('Rules saved.');
      });
    },
    importFile(path: string): Promise<boolean> {
      return run(async (api, projectId, current) => {
        const entries = await api.importIocs({ projectId, path });
        if (current()) { replaceSaved(entries); notice('Rules imported.'); }
      });
    },
    exportFile(destination: string): Promise<boolean> {
      const drafts = validated();
      if (!drafts) return Promise.resolve(false);
      if (!drafts.length) { report(new Error('No rules to export.')); return Promise.resolve(false); }
      return run(async (api, projectId, current) => {
        await api.exportIocs({ projectId, destination, entries: definitions(drafts), allowOverwrite: true });
        if (current()) notice('Rules exported.');
      });
    },
    undo(): Promise<boolean> {
      return run(async (api, projectId, current) => {
        const result = await api.bulkUndo({ projectId });
        if (current()) {
          notice(`${result.updated.toLocaleString()} rows restored.`);
          if (result.updated > 0) options.annotationsChanged();
        }
      });
    },
    dispose() {
      disposed = true;
      generation += 1;
      owner = '';
      baseline = [];
      state.set({ entries: [], draftId: null, applyId: null, busy: false, error: '', notice: '' });
    },
  };
}
