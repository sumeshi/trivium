import { writable } from "svelte/store";
import type { AnnotationChange } from "./generated/engine";

type AnnotationEvent = { projectId: string } & (
  | { kind: "single"; change?: AnnotationChange }
  | { kind: "bulk" }
);

// Keep only a counter per project. A successful annotation write invalidates
// open analyses even when the total number of flagged rows did not change.
const versions = writable<Record<string, number>>({});
export const annotationVersions = { subscribe: versions.subscribe };
const changes = writable<AnnotationEvent | null>(null);
export const annotationChanges = { subscribe: changes.subscribe };

function publish(event: AnnotationEvent): void {
  const { projectId } = event;
  versions.update(current => ({ ...current, [projectId]: (current[projectId] ?? 0) + 1 }));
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
  versions.update((current) => {
    const next = { ...current };
    delete next[projectId];
    return next;
  });
}
