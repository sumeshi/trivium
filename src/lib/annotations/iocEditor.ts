import { formatCount } from '../utils/formatCount.ts';
import { get, writable } from 'svelte/store';
import type { Backend } from '../backend';
import type { IocCellMatch } from '../generated/engine';
import type { CellKind, IocEntry, LoadProjectResponse } from '../types';
import { createCellIocEntry, iocEntryError, IocRuleSourceError, isIocRuleSourceError, prepareIocEntry } from './iocRules.ts';
import { errorMessage, isResultChanged } from '../errors.ts';
import { acceptSave, acceptSavePreparation } from '../workspace/saveDrain.ts';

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
  notifyFailure?: (meta: LoadProjectResponse['project']['meta'], message: string) => void;
  saved: (projectId: string, entries: IocEntry[]) => void;
}

function copyDefinition({ id: _, ...rule }: IocEntry) {
  if (rule.cell) rule.cell = { ...rule.cell };
  return rule;
}

/** A case owns its drafts and accepted operations independently of the drawer. */
export function createIocEditor(options: EditorOptions) {
  const state = writable<IocEditorState>({ entries: [], draftId: null, applyId: null, busy: false, error: '', notice: '' });
  let owner = '';
  let generation = 0;
  let disposed = false;
  let panelOpen = false;
  let baseline: IocEntry[] = [];
  const expectedRules = () => options.project()?.ioc_error?.revision ?? baseline;
  const draftsFromBaseline = () => baseline.map(entry => ({ ...copyDefinition(entry), id: crypto.randomUUID() }));
  const loadDefinitions = (entries: readonly IocEntry[]) => {
    baseline = entries.map(copyDefinition);
    return { entries: draftsFromBaseline(), draftId: null, applyId: null };
  };
  const publishEntries = (entries: IocEntry[], draftId = get(state).draftId, applyId = get(state).applyId) =>
    state.update(current => ({ ...current, entries, draftId, applyId, error: '', notice: '' }));
  const editable = () => !disposed && !get(state).busy;
  const report = (error: unknown) => state.update(current => ({ ...current, error: errorMessage(error), notice: '' }));
  const replaceSaved = (entries: IocEntry[]) => {
    const next = loadDefinitions(entries);
    state.update(current => ({ ...current, ...next }));
    options.saved(owner, baseline.map(copyDefinition));
  };
  const changedDefinitions = (entries: IocEntry[]) => entries.length !== baseline.length || entries.some((entry, index) => {
    const saved = baseline[index];
    return entry.flag !== saved.flag || entry.tag !== saved.tag || entry.query !== saved.query
      || !!entry.pendingApply !== !!saved.pendingApply || entry.cell?.column !== saved.cell?.column
      || entry.cell?.value !== saved.cell?.value || entry.cell?.kind !== saved.cell?.kind;
  });
  const hasUnsavedChanges = () => {
    const { entries, applyId } = get(state);
    return !disposed && (applyId !== null || changedDefinitions(entries));
  };
  const validated = (saving = false): IocEntry[] | null => {
    if (!editable()) return null;
    try {
      const { entries, draftId } = get(state);
      const columns = new Set(options.project()?.columns);
      return entries.flatMap((entry, index) => {
        const prepared = prepareIocEntry(entry, index + 1, columns);
        if (!prepared && (saving || entry.id !== draftId)) {
          throw new Error(`IOC rule ${index + 1}: Enter a query first.`);
        }
        if (!prepared) return [];
        if (saving && entry.id === draftId) prepared.pendingApply = true;
        return [{ ...prepared, id: entry.id }];
      });
    }
    catch (error) { report(error); return null; }
  };

  async function run(
    work: (api: Backend, projectId: string, current: () => boolean) => Promise<void>,
    expectedFailure = isIocRuleSourceError,
  ): Promise<boolean> {
    if (!editable()) return false;
    const api = options.backend(), projectId = owner, meta = options.project()?.project.meta;
    if (!api || !projectId || meta?.id !== projectId) {
      report(new Error('Investigation is unavailable.'));
      return false;
    }
    const ticket = generation;
    const current = () => !disposed && generation === ticket && owner === projectId;
    state.update(value => ({ ...value, busy: true, error: '', notice: '' }));
    try {
      // The complete accepted flow survives hiding or disposing its panel.
      await acceptSave(() => work(api, projectId, current), expectedFailure);
      return true;
    } catch (error) {
      if (current()) report(error);
      if (!current() || !panelOpen) options.notifyFailure?.(meta, errorMessage(error));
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

  return {
    state: { subscribe: state.subscribe },
    attachPanel() {
      panelOpen = true;
      return () => { panelOpen = false; };
    },
    initialize(projectId: string, entries: readonly IocEntry[]) {
      if (disposed) return;
      generation += 1;
      owner = projectId;
      state.set({ ...loadDefinitions(entries), busy: false, error: '', notice: '' });
    },
    add: () => append(() => ({ flag: 'critical', tag: '', query: '' })),
    addCell: (column: string, value: string, kind?: CellKind) => append(() => createCellIocEntry(column, value, kind)),
    selectForApply(id: string, selected: boolean) {
      if (!editable()) return;
      const { entries, draftId, applyId } = get(state);
      if (!selected) {
        if (id === applyId) publishEntries(entries, draftId, null);
        return;
      }
      const entry = entries.find(rule => rule.id === id);
      if (!entry || iocEntryError(entry, new Set(options.project()?.columns))) return;
      publishEntries(entries, draftId, id);
    },
    update(id: string, field: 'flag' | 'tag' | 'query', value: string) {
      if (!editable()) return;
      publishEntries(get(state).entries.map(entry => entry.id !== id ? entry
        : { ...entry, [field]: value }));
    },
    updateCell(id: string, patch: Partial<IocCellMatch>) {
      if (!editable()) return;
      publishEntries(get(state).entries.map(entry => entry.id !== id || !entry.cell ? entry
        : { ...entry, cell: { ...entry.cell, ...patch } }));
    },
    remove(id: string) {
      if (!editable()) return;
      const { entries, draftId, applyId } = get(state);
      publishEntries(entries.filter(entry => entry.id !== id), draftId === id ? null : draftId, applyId === id ? null : applyId);
    },
    discard() {
      if (editable()) publishEntries(draftsFromBaseline(), null, null);
    },
    hasUnsavedChanges,
    isBusy: () => !disposed && get(state).busy,
    async prepareFile(choose: () => Promise<void>) {
      if (!editable()) return;
      const ticket = generation;
      state.update(value => ({ ...value, error: '', notice: '' }));
      try {
        await acceptSavePreparation(choose);
      } catch (error) {
        if (ticket === generation) report(error);
      }
    },
    save(): Promise<boolean> {
      const drafts = validated(true);
      if (!drafts) return Promise.resolve(false);
      const { applyId } = get(state);
      const index = drafts.findIndex(entry => entry.id === applyId);
      if (applyId && index < 0) {
        report(new Error('Enter a query before applying the selected rule.'));
        return Promise.resolve(false);
      }
      const entries = drafts.map(copyDefinition);
      const saveDefinitions = changedDefinitions(entries);
      if (!saveDefinitions && index < 0) {
        publishEntries(drafts, null, null);
        notice('Rules saved.');
        return Promise.resolve(true);
      }
      return run(async (api, projectId, current) => {
        if (index < 0) {
          await api.saveIocs({ projectId, entries, expected: expectedRules() });
          if (current()) { replaceSaved(entries); notice('Rules saved.'); }
          return;
        }
        const result = await api.applyIocRule({ projectId, entries, expected: expectedRules(), index, saveDefinitions }, step => {
          if (!current()) return;
          if (step === 'definitions-saved') replaceSaved(entries);
          else {
            // The row update is complete even when its final pending-state save fails.
            state.update(value => ({ ...value, applyId: null }));
          }
        });
        if ('statusError' in result) {
          const message = `${formatCount(result.updated, 'row')} annotated. Could not save the rule's apply status: ${errorMessage(result.statusError)}`;
          const Failure = isIocRuleSourceError(result.statusError) ? IocRuleSourceError : Error;
          throw new Failure(message, { cause: result.statusError });
        }
        if (current()) {
          replaceSaved(result.entries);
          notice(`${saveDefinitions ? 'Rules saved. ' : ''}${formatCount(result.updated, 'row')} annotated.`);
        }
      }, error => isIocRuleSourceError(error) || isResultChanged(error));
    },
    importFile(path: string): Promise<boolean> {
      return run(async (api, projectId, current) => {
        const entries = await api.importIocs({ projectId, path, expected: expectedRules() });
        if (current()) { replaceSaved(entries); notice('Rules imported.'); }
      });
    },
    exportFile(destination: string): Promise<boolean> {
      const drafts = validated();
      if (!drafts) return Promise.resolve(false);
      if (!drafts.length) { report(new Error('No rules to export.')); return Promise.resolve(false); }
      return run(async (api, projectId, current) => {
        await api.exportIocs({ projectId, destination, entries: drafts.map(copyDefinition), allowOverwrite: true });
        if (current()) notice('Rules exported.');
      });
    },
    undo(): Promise<boolean> {
      return run(async (api, projectId, current) => {
        const result = await api.bulkUndo({ projectId });
        if (current()) {
          notice(`${formatCount(result.updated, 'row')} restored.`);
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
