import { get, writable } from "svelte/store";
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

export const EMPTY_BULK_DRAFT: Readonly<BulkDraft> = {
  target: "filtered", flag: "keep", memo: "", clearMemo: false, tag: "", tagOperation: "add",
};

/** A tab keeps its edit and pending operation across panel and view remounts. */
export function createBulkEditor() {
  const state = writable<{ draft: BulkDraft | null; busy: boolean }>({ draft: null, busy: false });
  return {
    subscribe: state.subscribe,
    edit(draft: BulkDraft | null) {
      if (!get(state).busy) state.set({ draft, busy: false });
    },
    async run(submitted: BulkDraft | null, write: () => Promise<BulkApplied | null>) {
      const current = get(state);
      if (current.busy) return;
      let draft = submitted ?? current.draft;
      state.set({ draft, busy: true });
      try {
        const result = await write();
        if (!result) throw new Error("Target changed. Apply again.");
        if (submitted) draft = null;
        return result;
      } finally {
        state.set({ draft, busy: false });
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
