import { derived, get, writable } from "svelte/store";
import type { AnnotationPatch, Backend, BulkAnnotateArgs } from "../backend";
import type { BulkApplied, QueryFilters } from "../types";
import { selectionTarget, type RowSelection } from "../table/selection.ts";
import { BulkPreviewStaleError, isBulkPreviewStale } from "../errors.ts";

export type BulkTarget = "selection" | "filtered" | "all";
export type BulkFlag = "keep" | NonNullable<AnnotationPatch["flag"]>;
export type BulkTagOperation = "add" | "remove" | "clear";

export interface BulkDraft {
  target: BulkTarget;
  flag: BulkFlag;
  memo: string;
  clearMemo: boolean;
  tag: string;
  tagOperation: BulkTagOperation;
}

const EMPTY_BULK_DRAFT: Readonly<BulkDraft> = {
  target: "filtered", flag: "keep", memo: "", clearMemo: false, tag: "", tagOperation: "add",
};

type BulkOperation = "apply" | "undo";

interface BulkEditorState {
  form: BulkDraft;
  applied: BulkDraft | null;
  busy: boolean;
}

function sameEdit(form: BulkDraft, applied: BulkDraft | null): boolean {
  return applied !== null && form.target === applied.target && form.flag === applied.flag
    && form.memo === applied.memo && form.clearMemo === applied.clearMemo
    && form.tag === applied.tag && form.tagOperation === applied.tagOperation;
}

/** Each tab owns its form. Reapplying a saved edit is optional. */
export function createBulkEditor() {
  const empty: BulkEditorState = { form: EMPTY_BULK_DRAFT, applied: null, busy: false };
  const state = writable(empty);
  const editor = derived(state, ({ form, applied, busy }) => {
    const patch = buildBulkPatch(form);
    const hasPatch = Object.keys(patch).length > 0;
    const dirty = hasPatch && !sameEdit(form, applied);
    return { form, patch, hasPatch, draft: dirty ? form : null, busy };
  });
  return {
    subscribe: editor.subscribe,
    edit(change: Partial<BulkDraft>) {
      const current = get(state);
      if (!current.busy) state.set({ ...current, form: { ...current.form, ...change } });
    },
    discard() {
      if (!get(state).busy) state.set(empty);
    },
    retainDraft(affected?: (target: BulkTarget) => boolean) {
      const { form, busy, applied } = get(state);
      if (affected ? !applied || !affected(applied.target) : busy) return;
      const target = affected ? form.target : empty.form.target;
      state.set({ busy, applied: null, form: get(editor).draft ?? { ...empty.form, target } });
    },
    async run(operation: BulkOperation, write: () => Promise<BulkApplied | null>) {
      const { form, applied, busy } = get(state);
      if (busy) return;
      // A repeat Apply can target different rows. Protect it until this write succeeds.
      const baseline = operation === "apply" && sameEdit(form, applied) ? null : applied;
      state.set({ form, applied: baseline, busy: true });
      let result: BulkApplied | null = null;
      try {
        result = await write();
        if (!result) throw new Error("Target changed. Apply again.");
        return result;
      } finally {
        state.update(current => ({
          ...current, busy: false, applied: operation === "apply" && result ? form : current.applied,
        }));
      }
    },
  };
}

/** Omitted fields stay unchanged; tag text is one exact label, including commas. */
export function buildBulkPatch(input: Omit<BulkDraft, "target">): AnnotationPatch {
  const patch: AnnotationPatch = {};
  if (input.flag !== "keep") patch.flag = input.flag;
  if (input.clearMemo) patch.memo = null;
  else if (input.memo.trim()) patch.memo = input.memo;
  const tag = input.tagOperation === "remove" ? input.tag : input.tag.trim();
  if (input.tagOperation === "clear") patch.tags = [];
  else if (tag) patch[input.tagOperation === "remove" ? "remove_tags" : "add_tags"] = [tag];
  return patch;
}

/** Only filtered results and table selection depend on the applied query. */
export function buildBulkAnnotateArgs(input: {
  projectId: string;
  target: BulkTarget;
  selection: RowSelection;
  resultToken?: string;
  filters: QueryFilters;
  sortKey: string | null;
  sortDirection: "asc" | "desc";
  patch: AnnotationPatch;
}): BulkAnnotateArgs {
  const { projectId, target, patch } = input;
  if (target === "all") return { projectId, target, ...patch };
  const { scope, ...rows } = selectionTarget(target, input.selection, input.resultToken);
  return {
    projectId,
    target: scope,
    ...rows,
    ...input.filters,
    search: input.filters.search.trim() || undefined,
    searchColumns: [...input.filters.searchColumns],
    sortKey: input.sortKey,
    sortDirection: input.sortDirection,
    ...patch,
  };
}

/** One checked transaction; the backend reserves its per-case queue before calling. */
export async function applyBulkAnnotation(
  api: Pick<Backend, "bulkPreview" | "bulkUpdate">,
  args: BulkAnnotateArgs,
  options: {
    isCurrent: () => boolean;
  },
): Promise<BulkApplied | null> {
  if (!options.isCurrent()) return null;
  const snapshot = structuredClone(args);
  try {
    const preview = await api.bulkPreview(snapshot);
    if (!options.isCurrent()) return null;
    // An empty operation must not replace the last useful undo record.
    if (preview.count === 0) return { updated: 0 };
    return await api.bulkUpdate({ ...snapshot, previewToken: preview.previewToken });
  } catch (error) {
    if (isBulkPreviewStale(error)) {
      throw new BulkPreviewStaleError("Target changed. Apply again.");
    }
    throw error;
  }
}
