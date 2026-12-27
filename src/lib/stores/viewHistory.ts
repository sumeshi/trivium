import { writable } from "svelte/store";
import { rootGroup, type EditorGroup } from "./condition.ts";
import { cloneGroupFilter, type GroupFilterSnapshot } from "../analysis/grouping.ts";
import {
  cloneTree,
  emptyHistory,
  goBack as stepBack,
  goForward as stepForward,
  pushApplied,
  withOffset,
  type History,
} from "../workspace/viewState.ts";

export interface HistoryRestore {
  projectId: string | null;
  tree: EditorGroup;
  offset: number;
  groupFilter?: GroupFilterSnapshot;
}

/** History has the same lifetime as its investigation. */
export function createViewHistory(currentViewRow?: () => number) {
  const canGoBack = writable(false);
  const canGoForward = writable(false);
  const historyRestore = writable<HistoryRestore | null>(null);
  let history: History = emptyHistory(rootGroup(), 0);
  let historyProjectId: string | null = null;

  /**
   * Bind the history to a project. A queued restore for the previous project is
   * dropped so it cannot be applied to the newly selected project.
   */
  function setHistoryProject(projectId: string | null): void {
    historyProjectId = projectId;
    historyRestore.set(null);
  }

  function publish(): void {
    canGoBack.set(history.index > 0);
    canGoForward.set(history.index < history.entries.length - 1);
  }

  function resetHistory(tree: EditorGroup, offset: number): void {
    history = emptyHistory(tree, offset);
    publish();
  }

  // History is replaced on edit. Only the entry returned to the editor needs a mutable copy.
  function snapshotHistory(): History {
    return history;
  }

  function restoreHistory(snapshot: History): void {
    history = snapshot;
    historyRestore.set(null);
    publish();
  }

  function recordAppliedCondition(
    previousOffset: number,
    tree: EditorGroup,
    nextOffset: number,
    groupFilter: GroupFilterSnapshot | null = null,
  ): void {
    history = pushApplied(history, tree, previousOffset, nextOffset, groupFilter);
    publish();
  }

  function rememberOffset(offset: number): void {
    history = withOffset(history, offset);
  }

  function navigate(step: typeof stepBack): void {
    // The live table can still show the previous rules or an empty loading spacer.
    if (currentViewRow) rememberOffset(currentViewRow());
    const next = step(history);
    if (!next) {
      return;
    }
    history = next;
    publish();
    const entry = history.entries[history.index];
    historyRestore.set({
      projectId: historyProjectId,
      tree: cloneTree(entry.condition),
      offset: entry.offset,
      ...(entry.groupFilter ? { groupFilter: cloneGroupFilter(entry.groupFilter) } : {}),
    });
  }

  return {
    canGoBack, canGoForward, historyRestore, setHistoryProject, resetHistory, snapshotHistory, restoreHistory,
    recordAppliedCondition, rememberOffset, goBack: () => navigate(stepBack), goForward: () => navigate(stepForward),
  };
}
