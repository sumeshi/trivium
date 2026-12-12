import { writable } from "svelte/store";
import type { AnnotationChange } from "./generated/engine";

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

export function invalidateAnnotationAnalyses(projectId: string): void {
  versions.update(current => ({ ...current, [projectId]: (current[projectId] ?? 0) + 1 }));
}

function publish(event: AnnotationEvent): void {
  const { projectId } = event;
  writes.set(projectId, annotationWriteVersion(projectId) + 1);
  invalidateAnnotationAnalyses(projectId);
  changes.set(event);
}

export function markAnnotationsChanged(projectId: string, change?: AnnotationChange): void {
  publish({ projectId, kind: "single", change });
}

/** Bulk writes can complete after their drawer closes; cached rows still change. */
export function markBulkAnnotationsChanged(projectId: string): void {
  publish({ projectId, kind: "bulk" });
}

export function forgetAnnotationVersion(projectId: string): void {
  writes.delete(projectId);
  versions.update((current) => {
    const next = { ...current };
    delete next[projectId];
    return next;
  });
}
