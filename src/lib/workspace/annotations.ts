import { get } from "svelte/store";
import { annotationChanges, conditionTags, type RowChange } from "../annotations/annotationVersions.ts";
import type { QueryFilters } from "../types";
import { FLAG_FILTER_VALUES, parseFlagFilter } from "../filters/flagFilters.ts";
import { normalizeFlag } from "../table/state.ts";
import type { WorkspaceController } from "./controller";

export function annotationChangeAffectsResult(
  filters: QueryFilters,
  change?: RowChange,
  // Until the first page arrives, conservatively cover possible tag operands.
  readsTags = /@tag/i.test(filters.search) || conditionTags(filters.condition) !== null,
): boolean {
  const selected = parseFlagFilter(filters.flagFilter) ?? [];
  if (!selected.length) return false;
  if (!change) return filters.bookmarkedOnly || readsTags || selected.length < FLAG_FILTER_VALUES.length;

  const matches = (flag: string, bookmarked: boolean) =>
    (!filters.bookmarkedOnly || bookmarked) && selected.includes(normalizeFlag(flag) || "none");
  const before = matches(change.previousFlag, change.bookmarkChanged ? !change.bookmarked : change.bookmarked);
  const after = matches(change.flag, change.bookmarked);
  return before !== after || (after && readsTags && change.tagsChanged && change.unchangedTagsFor !== filters);
}

/** Observe only the active case's commits after setup. */
export function createWorkspaceAnnotationObserver(workspace: WorkspaceController, refresh: (resultChanged: boolean) => void) {
  let active = false;
  let disposed = false;
  const unsubscribe = annotationChanges.subscribe(event => {
    if (!active || !event || event.projectId !== get(workspace.currentProjectId)) return;
    const resultChanged = workspace.observeResultChange(event.kind === "single" ? event.change : undefined);
    if (resultChanged || event.kind === "bulk") refresh(resultChanged);
  });
  workspace.onDispose(() => {
    disposed = true;
    active = false;
    unsubscribe();
  });
  return {
    initialize() { if (!disposed) active = true; },
    suspend() { active = false; },
  };
}
