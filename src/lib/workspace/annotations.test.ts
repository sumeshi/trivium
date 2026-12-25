import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { createWorkspaceController } from "./controller.ts";
import { annotationChangeAffectsResult, createWorkspaceAnnotationObserver } from "./annotations.ts";
import { annotationVersions, conditionTags, forgetAnnotationVersion, markAnnotationsChanged, markBulkAnnotationsChanged } from "../annotations/annotationVersions.ts";
import type { QueryFilters } from "../types.ts";
import type { AnnotationChange } from "../generated/engine.ts";

const filters: QueryFilters = { search: "", flagFilter: "all", bookmarkedOnly: false, searchColumns: [], condition: null };
const flagChange = (previousFlag: string, flag: string, bookmarked = false): AnnotationChange => ({
  previousFlag, flag, bookmarked, bookmarkChanged: false, tagsChanged: false,
});

test("restoring an existing revision baseline does not publish a refresh or replace saved scroll", () => {
  const projectId = "annotation-restored-baseline";
  markBulkAnnotationsChanged(projectId);
  markBulkAnnotationsChanged(projectId);
  const workspace = createWorkspaceController();
  let calls = 0;
  // Components begin observing while currentProjectId is still null. Their
  // saved view then sets the project and scroll before the first page returns.
  const observer = createWorkspaceAnnotationObserver(workspace, () => { calls++; workspace.scrollTop.set(0); });
  workspace.currentProjectId.set(projectId);
  workspace.scrollTop.set(6624);
  observer.initialize();
  assert.equal(calls, 0, "the pre-existing bulk count is a baseline, not a new write");
  markBulkAnnotationsChanged("another-case");
  markAnnotationsChanged(projectId);
  assert.equal(calls, 0, "an unrelated bulk edit and an unfiltered row edit both keep the viewport");
  assert.equal(get(workspace.scrollTop), 6624);
  observer.suspend();
  markBulkAnnotationsChanged(projectId);
  observer.initialize();
  assert.equal(calls, 0, "reinitialization must not fabricate a refresh either");
  workspace.dispose();
  markBulkAnnotationsChanged(projectId);
  assert.equal(calls, 0);
  forgetAnnotationVersion(projectId);
  forgetAnnotationVersion("another-case");
});

test("reopening an older backup accepts its lower revision and subsequent edits exactly once", () => {
  const projectId = "restored-backup";
  const version = () => get(annotationVersions)[projectId]?.all;
  const workspace = createWorkspaceController();
  workspace.currentProjectId.set(projectId);
  workspace.appliedFilters.set({ ...filters, flagFilter: "safe" });
  createWorkspaceAnnotationObserver(workspace, () => {}).initialize();
  const fresh = workspace.beginAnnotationRead(projectId);
  workspace.observeAnnotations({ revision: 8 });
  assert.equal(fresh({ revision: 2 }), false);
  assert.equal(version(), 1, "a late page in the same view is stale");
  workspace.invalidateViewRequests();
  workspace.observeAnnotations({ revision: 2 });
  assert.equal(version(), 2);
  assert.equal(get(workspace.resultAnnotationVersion), 0, "the first page establishes the baseline");
  markAnnotationsChanged(projectId, flagChange("", "safe"), { revision: 3 });
  workspace.observeAnnotations({ revision: 3 });
  assert.equal(version(), 3);
  assert.equal(get(workspace.resultAnnotationVersion), 3);
  workspace.observeAnnotations({ revision: 4 });
  assert.equal(get(workspace.resultAnnotationVersion), 4, "a newer page alone can invalidate filtered analyses");
  markBulkAnnotationsChanged(projectId, { updated: 1, revision: 4 });
  assert.equal(version(), 4);
  assert.equal(get(workspace.resultAnnotationVersion), 4);
  workspace.dispose();
  forgetAnnotationVersion(projectId);
});

test("only affected analyses advance, unless an intervening revision is unknown", () => {
  const id = "analysis-revisions";
  const workspace = createWorkspaceController();
  workspace.currentProjectId.set(id);
  const revisions: number[][] = [];
  const stop = annotationVersions.subscribe(current => {
    const value = current[id];
    if (value) revisions.push([value.all, value.flags, value.tags]);
  });
  const note = flagChange("", "");
  markAnnotationsChanged(id, note, { revision: 1 });
  workspace.observeAnnotations({ revision: 1 });
  markAnnotationsChanged(id, { ...note, tagsChanged: true }, { revision: 2 });
  markAnnotationsChanged(id, flagChange("", "safe"), { revision: 3 });
  markAnnotationsChanged(id, note, { revision: 5 });
  assert.deepEqual(revisions, [[1, 0, 0], [2, 0, 2], [3, 3, 2], [4, 4, 4]]);
  stop();
  workspace.dispose();
  forgetAnnotationVersion(id);
});

test("active observers receive only their own case's changes, with one notification for a bulk write", () => {
  const a = createWorkspaceController(), b = createWorkspaceController();
  a.currentProjectId.set("observer-a"); b.currentProjectId.set("observer-b");
  a.appliedFilters.set({ ...filters, flagFilter: "safe" });
  const calls: string[] = [];
  const left = createWorkspaceAnnotationObserver(a, () => calls.push("a"));
  const right = createWorkspaceAnnotationObserver(b, () => calls.push("b"));
  left.initialize(); right.initialize();
  const change = flagChange("", "safe");
  markAnnotationsChanged("observer-a", change);
  markAnnotationsChanged("observer-b", change);
  assert.deepEqual(calls, ["a"]);
  markBulkAnnotationsChanged("observer-a");
  assert.deepEqual(calls, ["a", "a"]);
  assert.equal(get(a.resultAnnotationVersion), 2);
  a.dispose();
  markAnnotationsChanged("observer-a");
  markBulkAnnotationsChanged("observer-b");
  assert.deepEqual(calls, ["a", "a", "b"]);
  assert.equal(get(b.resultAnnotationVersion), 0, "bulk edits refresh cached rows even without an annotation filter");
  b.dispose();
  forgetAnnotationVersion("observer-a"); forgetAnnotationVersion("observer-b");
});

test("a flag or bookmark edit refreshes only when it changes the combined eligibility", () => {
  const multiFlag: QueryFilters = { ...filters, flagFilter: "safe|suspicious" };
  const bookmarkOnly = { ...filters, bookmarkedOnly: true };
  const combined = { ...multiFlag, bookmarkedOnly: true };
  const addBookmark = { ...flagChange("safe", "safe", true), bookmarkChanged: true };
  const removeBookmark = { ...addBookmark, bookmarked: false };
  assert.equal(annotationChangeAffectsResult(filters, flagChange("", "safe")), false);
  assert.equal(annotationChangeAffectsResult(multiFlag, flagChange("safe", "suspicious")), false);
  assert.equal(annotationChangeAffectsResult(multiFlag, flagChange("safe", "")), true);
  assert.equal(annotationChangeAffectsResult({ ...filters, flagFilter: "none" }, flagChange("safe", "")), true);
  assert.equal(annotationChangeAffectsResult(multiFlag, addBookmark), false);
  assert.equal(annotationChangeAffectsResult(bookmarkOnly, flagChange("safe", "", true)), false);
  assert.equal(annotationChangeAffectsResult(bookmarkOnly, removeBookmark), true);
  assert.equal(annotationChangeAffectsResult(combined, flagChange("", "safe")), false);
  assert.equal(annotationChangeAffectsResult(combined, removeBookmark), true);
});

test("tag search refreshes for changed tags and ignores unrelated edits", () => {
  const tagSearch = { ...filters, search: "@tag:review" };
  const noteEdit = flagChange("safe", "safe");
  const tagEdit = { ...noteEdit, tagsChanged: true };
  assert.equal(annotationChangeAffectsResult(tagSearch, tagEdit), true);
  const unrelated = { ...tagEdit, unchangedTagsFor: tagSearch };
  assert.equal(annotationChangeAffectsResult(tagSearch, unrelated), false);
  assert.equal(annotationChangeAffectsResult({ ...filters, search: "@tag:other" }, unrelated), true);
  assert.equal(annotationChangeAffectsResult({ ...tagSearch, search: '"@TAG":review' }, tagEdit), true);
  assert.equal(annotationChangeAffectsResult(tagSearch, noteEdit), false);
  assert.equal(annotationChangeAffectsResult({ ...tagSearch, bookmarkedOnly: true }, tagEdit), false);
  assert.equal(annotationChangeAffectsResult({ ...filters, search: "review" }, tagEdit), false);
});

test("structured tag rules refresh for tag membership edits in nested and negated expressions", () => {
  const condition: QueryFilters["condition"] = { kind: "or", children: [
    { column: "c1", op: "eq", values: ["WS01"], negated: false },
    { kind: "and", children: [{ tag: "review", negated: true }, { tag: 'quoted:"a|b"', negated: false }] },
  ] };
  assert.deepEqual(conditionTags(condition), { kind: "or", children: [null, condition.children[1]] });
  const tagFilter = { ...filters, condition };
  const noteEdit = flagChange("safe", "safe");
  const tagEdit = { ...noteEdit, tagsChanged: true };
  assert.equal(annotationChangeAffectsResult(tagFilter, tagEdit), true);
  assert.equal(annotationChangeAffectsResult(tagFilter, noteEdit), false);
  assert.equal(annotationChangeAffectsResult(tagFilter, flagChange("safe", "critical")), false);
  assert.equal(annotationChangeAffectsResult(tagFilter, undefined), true);
  assert.equal(annotationChangeAffectsResult({ ...tagFilter, flagFilter: "critical" }, tagEdit), false,
    "a row excluded by the independent flag gate cannot enter by changing tags");
  assert.equal(annotationChangeAffectsResult({ ...tagFilter, bookmarkedOnly: true }, tagEdit), false);
  assert.equal(annotationChangeAffectsResult({ ...tagFilter, bookmarkedOnly: true }, { ...tagEdit, bookmarked: true }), true);
});

test("an unknown annotation update only refreshes annotation-dependent results", () => {
  assert.equal(annotationChangeAffectsResult(filters, undefined), false);
  assert.equal(annotationChangeAffectsResult({ ...filters, flagFilter: "safe|suspicious|critical|none" }, undefined), false);
  assert.equal(annotationChangeAffectsResult({ ...filters, flagFilter: "none" }, undefined), true);
  assert.equal(annotationChangeAffectsResult({ ...filters, bookmarkedOnly: true }, undefined), true);
  assert.equal(annotationChangeAffectsResult({ ...filters, search: "-@tag:*" }, undefined), true);
});
