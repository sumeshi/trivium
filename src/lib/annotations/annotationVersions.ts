import { get, writable } from "svelte/store";
import { flagCountDelta } from "../table/state.ts";
import type { AnnotationChange, AnnotationVersion, BulkApplied, GroupKind, QueryRowsResponse, TagCondition } from "../generated/engine";
import type { ConditionNode, QueryFilters } from "../types";

export type RowChange = AnnotationChange & { unchangedTagsFor?: QueryFilters };

type TagPredicate = TagCondition | { kind: GroupKind; children: TagPredicate[] } | null;

// Preserve the operators without sending source values or patterns on every edit.
export function conditionTags(node: ConditionNode | null): TagPredicate {
  if (!node) return null;
  if ("tag" in node) return node;
  if (!("children" in node)) return null;
  const children = node.children.map(conditionTags);
  return children.some(Boolean) ? { kind: node.kind, children } : null;
}

type AnnotationEvent = { projectId: string } & (
  | { kind: "single"; change?: RowChange }
  | { kind: "bulk" }
);

// Revisions are ordered only within one copy of a project. A restored copy can
// have a smaller revision, or the same revision with a different generation.
export type AnnotationSnapshot = AnnotationVersion;
type AnnotationCommit = AnnotationSnapshot & { previousGeneration?: string; updated?: number };

export function readSnapshot(page: Pick<QueryRowsResponse, "annotation_revision" | "annotation_generation">): AnnotationSnapshot {
  return { revision: page.annotation_revision, generation: page.annotation_generation };
}

export function sameSnapshot(a: AnnotationSnapshot, b: AnnotationSnapshot): boolean {
  return a.revision === b.revision && a.generation === b.generation;
}

export function followsSnapshot(previous: AnnotationSnapshot, edit: AnnotationCommit): boolean {
  return previous.revision + 1 === edit.revision && previous.generation === edit.previousGeneration;
}

type Versions = AnnotationSnapshot & { all: number; flags: number; tags: number; review: number | null };
const initialVersion: Versions = { revision: 0, all: 0, flags: 0, tags: 0, review: 0 };
const versions = writable<Record<string, Versions>>({});
export const annotationVersions = { subscribe: versions.subscribe };
const flagCounts = writable<{ projectId: string } | null>(null);
export const flagCountChanges = { subscribe: flagCounts.subscribe };
const changes = writable<AnnotationEvent | null>(null);
export const annotationChanges = { subscribe: changes.subscribe };

// Auxiliary reads invalidate caches, but only a published table page confirms an external version.
export function confirmAnnotationPage(projectId: string, snapshot: AnnotationSnapshot): void {
  const current = get(versions);
  const latest = current[projectId];
  if (latest?.review === null && sameSnapshot(latest, snapshot)) {
    versions.set({ ...current, [projectId]: { ...latest, review: latest.all } });
  }
}

// While waiting in the write queue, only earlier local edits may advance the reviewed version.
export function captureAnnotationReview(projectId: string): () => AnnotationSnapshot | null {
  const current = () => get(versions)[projectId] ?? initialVersion;
  const reviewed = current();
  return () => {
    const latest = current();
    if (reviewed.review === null) return null;
    const { revision, generation } = latest.review === reviewed.review ? latest : reviewed;
    return { revision, generation };
  };
}

// A page that refreshes analyses must not invalidate its own read.
const writes = new Map<string, number>();
export const annotationWriteVersion = (projectId: string) => writes.get(projectId) ?? 0;

// A commit and its refreshed page can arrive in either order, even across tabs.
export function invalidateAnnotationAnalyses(projectId: string, snapshot?: AnnotationCommit, change?: AnnotationChange): void {
  const current = get(versions);
  const last = current[projectId] ?? initialVersion;
  if (snapshot && sameSnapshot(last, snapshot)) return;
  const local = snapshot && (change ? followsSnapshot(last, snapshot)
    : snapshot.updated && snapshot.revision === last.revision + 1);
  const unknown = !change || (snapshot && !local);
  const { revision, generation } = snapshot ?? last;
  const all = last.all + 1;
  const countChanged = unknown || flagCountDelta(change.previousFlag, change.flag) !== 0;
  versions.set({ ...current, [projectId]: {
    revision, generation, all, review: !snapshot || local ? last.review : null,
    flags: unknown || change.flag !== change.previousFlag ? all : last.flags,
    tags: unknown || change.tagsChanged ? all : last.tags,
  } });
  // The first read establishes a baseline. Writes and conflicts can precede that read.
  if (countChanged && (current[projectId] || writes.has(projectId))) flagCounts.set({ projectId });
}

function publish(event: AnnotationEvent, snapshot?: AnnotationCommit): void {
  const { projectId } = event;
  writes.set(projectId, annotationWriteVersion(projectId) + 1);
  invalidateAnnotationAnalyses(projectId, snapshot, event.kind === "single" ? event.change : undefined);
  changes.set(event);
}

export function markAnnotationsChanged(projectId: string, change?: RowChange, snapshot?: AnnotationCommit): void {
  publish({ projectId, kind: "single", change }, snapshot);
}

/** Another writer may already have applied the requested changes. */
export function markBulkAnnotationsChanged(projectId: string, result?: BulkApplied): void {
  if (result?.updated === 0 && sameSnapshot(get(versions)[projectId] ?? initialVersion, result)) return;
  publish({ projectId, kind: "bulk" }, result);
}

export function forgetAnnotationVersion(projectId: string): void {
  writes.delete(projectId);
  versions.update((current) => {
    const next = { ...current };
    delete next[projectId];
    return next;
  });
}
