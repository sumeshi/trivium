import { get } from "svelte/store";
import { annotationChanges } from "../annotations/annotationVersions.ts";
import type { AnnotationChange } from "../generated/engine";
import type { ConditionNode, QueryFilters } from "../types";
import { FLAG_FILTER_VALUES, parseFlagFilter } from "../filters/flagFilters.ts";
import { normalizeFlag } from "../table/state.ts";
import type { WorkspaceController } from "./controller";

function conditionReadsTags(node: ConditionNode | null): boolean {
  if (!node) return false;
  return "tag" in node || ("children" in node && node.children.some(conditionReadsTags));
}

export function annotationChangeAffectsResult(
  filters: QueryFilters,
  change?: AnnotationChange,
  // Until the first page arrives, conservatively cover possible tag operands.
  readsTags = /@tag/i.test(filters.search) || conditionReadsTags(filters.condition),
): boolean {
  const selected = parseFlagFilter(filters.flagFilter) ?? [];
  if (!selected.length) return false;
  if (!change) return filters.bookmarkedOnly || readsTags || selected.length < FLAG_FILTER_VALUES.length;

  const matches = (flag: string, bookmarked: boolean) =>
    (!filters.bookmarkedOnly || bookmarked) && selected.includes(normalizeFlag(flag) || "none");
  const before = matches(change.previousFlag, change.bookmarkChanged ? !change.bookmarked : change.bookmarked);
  const after = matches(change.flag, change.bookmarked);
  return before !== after || (after && readsTags && change.tagsChanged);
}

/** Observe only the active case's commits after setup. */
export function createWorkspaceAnnotationObserver(workspace: WorkspaceController, refresh: () => void) {
  let active = false;
  let disposed = false;
  const unsubscribe = annotationChanges.subscribe(event => {
    if (!active || !event || event.projectId !== get(workspace.currentProjectId)) return;
    const resultChanged = workspace.observeResultChange(event.kind === "single" ? event.change : undefined);
    if (resultChanged || event.kind === "bulk") refresh();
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
