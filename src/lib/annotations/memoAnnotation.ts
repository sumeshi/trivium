import type { AnnotationPatch } from "../backend";
import type { FlagEntry } from "../types";

/** Only edited fields belong to this draft; background changes keep their values. */
export function buildMemoPatch(
  baseline: Pick<FlagEntry, "memo" | "tags" | "bookmarked">,
  draft: { memo: string; tags: readonly string[]; bookmarked: boolean },
): AnnotationPatch {
  const patch: AnnotationPatch = {};
  if (draft.memo !== (baseline.memo ?? "")) patch.memo = draft.memo.length ? draft.memo : null;
  const originalTags = new Set(baseline.tags);
  const draftTags = new Set(draft.tags);
  const added = [...draftTags].filter(tag => !originalTags.has(tag));
  const removed = [...originalTags].filter(tag => !draftTags.has(tag));
  if (added.length) patch.add_tags = added;
  if (removed.length) patch.remove_tags = removed;
  if (draft.bookmarked !== (baseline.bookmarked ?? false)) patch.bookmarked = draft.bookmarked;
  return patch;
}
