import { get, writable } from "svelte/store";
import { flagCountDelta } from "../table/state.ts";
import type { AnnotationChange, AnnotationPatch, AnnotationVersion, BulkApplied, GroupKind, QueryRowsResponse, TagCondition } from "../generated/engine";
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
type AnnotationCommit = AnnotationSnapshot & { previousGeneration?: string; flaggedRecords?: number };
type Impact = { flags: boolean; tags: boolean; count: boolean };

export function editsTags(patch: AnnotationPatch): boolean {
  return patch.tags != null || !!patch.add_tags?.length || !!patch.remove_tags?.length;
}

export function readSnapshot(page: Pick<QueryRowsResponse, "annotation_revision" | "annotation_generation">): AnnotationSnapshot {
  return { revision: page.annotation_revision, generation: page.annotation_generation };
}

export function sameSnapshot(a: AnnotationSnapshot, b: AnnotationSnapshot): boolean {
  return a.revision === b.revision && a.generation === b.generation;
}

function followsSnapshot(previous: AnnotationSnapshot, edit: AnnotationCommit): boolean {
  return previous.revision + 1 === edit.revision && previous.generation === edit.previousGeneration;
}

// A page may already include this edit, or a different copy of the project.
export function classifyAnnotationReply(
  before: AnnotationSnapshot, latest: AnnotationSnapshot, reply: AnnotationCommit, changed: boolean,
) {
  const ownEdit = changed && followsSnapshot(latest, reply);
  return { ownEdit, current: ownEdit || sameSnapshot(before, latest) || sameSnapshot(reply, latest) };
}

type Versions = AnnotationSnapshot & { all: number; flags: number; tags: number; review: number | null };
const initialVersion: Versions = { revision: 0, all: 0, flags: 0, tags: 0, review: 0 };
const versions = writable<Record<string, Versions>>({});
export const annotationVersions = { subscribe: versions.subscribe };
const flagCounts = writable<{ projectId: string; flagged?: number } | null>(null);
export const flagCountChanges = { subscribe: flagCounts.subscribe };
const changes = writable<AnnotationEvent | null>(null);
export const annotationChanges = { subscribe: changes.subscribe };

export const currentAnnotationVersion = (projectId: string) => get(versions)[projectId] ?? initialVersion;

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
  const reviewed = currentAnnotationVersion(projectId);
  return () => {
    const latest = currentAnnotationVersion(projectId);
    if (reviewed.review === null) return null;
    const { revision, generation } = latest.review === reviewed.review ? latest : reviewed;
    return { revision, generation };
  };
}

// A page that refreshes analyses must not invalidate its own read.
const writes = new Map<string, number>();
export const annotationWriteVersion = (projectId: string) => writes.get(projectId) ?? 0;

// A commit and its refreshed page can arrive in either order, even across tabs.
export function invalidateAnnotationAnalyses(projectId: string, snapshot?: AnnotationCommit, impact?: Impact): void {
  const current = get(versions);
  const last = current[projectId] ?? initialVersion;
  if (snapshot && sameSnapshot(last, snapshot)) return;
  const known = impact && (!snapshot || followsSnapshot(last, snapshot));
  const { revision, generation } = snapshot ?? last;
  const all = last.all + 1;
  versions.set({ ...current, [projectId]: {
    revision, generation, all, review: !snapshot || known ? last.review : null,
    flags: !known || impact.flags ? all : last.flags,
    tags: !known || impact.tags ? all : last.tags,
  } });
  // The first read establishes a baseline. Writes and conflicts can precede that read.
  if ((!known || impact.count) && (current[projectId] || writes.has(projectId))) {
    flagCounts.set({ projectId, flagged: snapshot?.flaggedRecords });
  }
}

function publish(event: AnnotationEvent, snapshot?: AnnotationCommit, impact?: Impact, before?: AnnotationSnapshot): void {
  const { projectId } = event;
  writes.set(projectId, annotationWriteVersion(projectId) + 1);
  if (before && snapshot && !classifyAnnotationReply(before, currentAnnotationVersion(projectId), snapshot, !!impact).current) {
    // Recheck membership and totals without publishing a superseded write's snapshot.
    invalidateAnnotationAnalyses(projectId);
    changes.set({ projectId, kind: "bulk" });
    return;
  }
  invalidateAnnotationAnalyses(projectId, snapshot, impact);
  changes.set(event);
}

export function markAnnotationsChanged(projectId: string, change?: RowChange, snapshot?: AnnotationCommit, before?: AnnotationSnapshot): void {
  publish({ projectId, kind: "single", change }, snapshot, change && {
    flags: change.previousFlag !== change.flag,
    tags: change.tagsChanged,
    count: flagCountDelta(change.previousFlag, change.flag) !== 0,
  }, before);
}

/** Another writer may already have applied the requested changes. */
export function observeUnchangedWrite(projectId: string, snapshot: AnnotationCommit, before?: AnnotationSnapshot): void {
  if (!sameSnapshot(currentAnnotationVersion(projectId), snapshot)) {
    publish({ projectId, kind: "bulk" }, snapshot, undefined, before);
  }
}

export function markBulkAnnotationsChanged(
  projectId: string, result?: BulkApplied, expected?: AnnotationSnapshot, patch?: AnnotationPatch,
): void {
  if (result?.updated === 0) return observeUnchangedWrite(projectId, result, expected);
  const event = { projectId, kind: "bulk" } as const;
  if (!result?.updated || !expected || result.revision !== expected.revision + 1) {
    return publish(event, result, undefined, expected);
  }
  const flags = !patch || patch.flag != null;
  publish(event, { ...result, previousGeneration: expected.generation }, {
    flags, tags: !patch || editsTags(patch), count: flags,
  }, expected);
}

export function forgetAnnotationVersion(projectId: string): void {
  writes.delete(projectId);
  versions.update((current) => {
    const next = { ...current };
    delete next[projectId];
    return next;
  });
}
