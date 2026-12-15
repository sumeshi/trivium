import { writable } from "svelte/store";
import type { AnnotationChange } from "../generated/engine";

type AnnotationEvent = { projectId: string } & (
  | { kind: "single"; change?: AnnotationChange }
  | { kind: "bulk" }
);

// Analyses follow both local writes and newer revisions discovered while paging.
const versions = writable<Record<string, number>>({});
export const annotationVersions = { subscribe: versions.subscribe };
const changes = writable<AnnotationEvent | null>(null);
export const annotationChanges = { subscribe: changes.subscribe };

// A page that refreshes analyses must not invalidate its own read.
const writes = new Map<string, number>();
export const annotationWriteVersion = (projectId: string) => writes.get(projectId) ?? 0;

// A commit and its refreshed page can arrive in either order, even across tabs.
const publishedRevisions = new Map<string, number>();
export function invalidateAnnotationAnalyses(projectId: string, revision?: number): void {
  if (revision !== undefined) {
    // Reopening an older backup can move a project's revision backwards.
    if (revision === (publishedRevisions.get(projectId) ?? 0)) return;
    publishedRevisions.set(projectId, revision);
  }
  versions.update(current => ({ ...current, [projectId]: (current[projectId] ?? 0) + 1 }));
}

function publish(event: AnnotationEvent, revision?: number): void {
  const { projectId } = event;
  writes.set(projectId, annotationWriteVersion(projectId) + 1);
  invalidateAnnotationAnalyses(projectId, revision);
  changes.set(event);
}

export function markAnnotationsChanged(projectId: string, change?: AnnotationChange, revision?: number): void {
  publish({ projectId, kind: "single", change }, revision);
}

/** Bulk writes can complete after their drawer closes; cached rows still change. */
export function markBulkAnnotationsChanged(projectId: string, revision?: number): void {
  publish({ projectId, kind: "bulk" }, revision);
}

export function forgetAnnotationVersion(projectId: string): void {
  writes.delete(projectId);
  publishedRevisions.delete(projectId);
  versions.update((current) => {
    const next = { ...current };
    delete next[projectId];
    return next;
  });
}
