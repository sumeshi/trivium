import { get, writable } from "svelte/store";
import type { AnnotationChange } from "../generated/engine";
import type { ConditionNode, QueryFilters } from "../types";

export type RowChange = AnnotationChange & { unchangedTagsFor?: QueryFilters };

export function conditionTags(node: ConditionNode | null): string[] {
  if (!node) return [];
  if ("tag" in node) return [node.tag];
  return "children" in node ? node.children.flatMap(conditionTags) : [];
}

type AnnotationEvent = { projectId: string } & (
  | { kind: "single"; change?: RowChange }
  | { kind: "bulk" }
);

// Analyses follow both local writes and newer revisions discovered while paging.
type Versions = { revision?: number; all: number; flags: number; tags: number };
const versions = writable<Record<string, Versions>>({});
export const annotationVersions = { subscribe: versions.subscribe };
const changes = writable<AnnotationEvent | null>(null);
export const annotationChanges = { subscribe: changes.subscribe };

// A page that refreshes analyses must not invalidate its own read.
const writes = new Map<string, number>();
export const annotationWriteVersion = (projectId: string) => writes.get(projectId) ?? 0;

// A commit and its refreshed page can arrive in either order, even across tabs.
export function invalidateAnnotationAnalyses(projectId: string, revision?: number, change?: AnnotationChange): void {
  const current = get(versions);
  const previous = current[projectId];
  const last = previous?.revision ?? 0;
  if (revision === last) return;
  // A gap or a restored backup may include edits outside the reported change.
  const unknown = !change || (revision !== undefined && revision !== last + 1);
  const all = (previous?.all ?? 0) + 1;
  versions.set({ ...current, [projectId]: {
    revision: revision ?? last, all,
    flags: unknown || change.flag !== change.previousFlag ? all : previous?.flags ?? 0,
    tags: unknown || change.tagsChanged ? all : previous?.tags ?? 0,
  } });
}

function publish(event: AnnotationEvent, revision?: number): void {
  const { projectId } = event;
  writes.set(projectId, annotationWriteVersion(projectId) + 1);
  invalidateAnnotationAnalyses(projectId, revision, event.kind === "single" ? event.change : undefined);
  changes.set(event);
}

export function markAnnotationsChanged(projectId: string, change?: RowChange, revision?: number): void {
  publish({ projectId, kind: "single", change }, revision);
}

/** Bulk writes can complete after their drawer closes; cached rows still change. */
export function markBulkAnnotationsChanged(projectId: string, revision?: number): void {
  publish({ projectId, kind: "bulk" }, revision);
}

export function forgetAnnotationVersion(projectId: string): void {
  writes.delete(projectId);
  versions.update((current) => {
    const next = { ...current };
    delete next[projectId];
    return next;
  });
}
