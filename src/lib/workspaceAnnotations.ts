import { get } from "svelte/store";
import { annotationChanges } from "./annotationVersions.ts";
import type { AnnotationChange } from "./generated/engine";
import type { ConditionNode } from "./types";
import { parseFlagFilter } from "./flagFilters.ts";
import { normalizeFlag, type AppliedFilters } from "./components/project_view/state.ts";
import type { WorkspaceController } from "./workspaceController";

interface AnnotationCallbacks {
  single: (change?: AnnotationChange) => void;
  bulk: () => void;
}

function conditionReadsTags(node: ConditionNode | null): boolean {
  if (!node) return false;
  return "tag" in node || ("children" in node && node.children.some(conditionReadsTags));
}

export function annotationChangeAffectsResult(filters: AppliedFilters, change?: AnnotationChange): boolean {
  const selected = parseFlagFilter(filters.flag) ?? [];
  const readsTags = filters.search.toLowerCase().includes("@tag:") || conditionReadsTags(filters.condition);
  if (!change) return filters.bookmarkedOnly || readsTags || (selected.length > 0 && selected.length < 4);

  const matches = (flag: string, bookmarked: boolean) =>
    (!filters.bookmarkedOnly || bookmarked) && (selected.length === 0 || selected.includes(normalizeFlag(flag) || "none"));
  const before = matches(change.previousFlag, change.bookmarkChanged ? !change.bookmarked : change.bookmarked);
  const after = matches(change.flag, change.bookmarked);
  return before !== after || (after && readsTags && change.tagsChanged);
}

/** Observe only the active case's commits after setup. */
export function createWorkspaceAnnotationObserver(workspace: WorkspaceController, callbacks: AnnotationCallbacks) {
  let active = false;
  let disposed = false;
  const unsubscribe = annotationChanges.subscribe(event => {
    if (!active || !event || event.projectId !== get(workspace.currentProjectId)) return;
    if (event.kind === "bulk") callbacks.bulk();
    else callbacks.single(event.change);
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
