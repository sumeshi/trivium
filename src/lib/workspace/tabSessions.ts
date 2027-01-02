import { get } from "svelte/store";
import { createBulkEditor } from "../annotations/bulkAnnotation.ts";
import type { Backend } from "../backend";
import { matchesSavedView, saveWorkspaceView, type ViewSaveNotice, type WorkspaceSession } from "./session.ts";

interface TabState {
  editor: ReturnType<typeof createBulkEditor>;
  snapshot?: WorkspaceSession;
}

export function createTabSessions(backend: Pick<Backend, "saveViewState">, notify: ViewSaveNotice) {
  const tabs = new Map<string, TabState>();

  function tabFor(id: string) {
    let tab = tabs.get(id);
    if (!tab) {
      tab = { editor: createBulkEditor() };
      tabs.set(id, tab);
    }
    return tab;
  }

  function bulkEdit(id: string) {
    const tab = tabs.get(id);
    return tab && get(tab.editor);
  }

  // Keep pending and failed saves with their snapshot until a successful write or retry.
  function track(snapshot: WorkspaceSession, saving: Promise<void>) {
    snapshot.saving = saving;
    void saving.then(() => {
      if (snapshot.saving === saving) snapshot.saving = undefined;
    }, () => {});
    return saving;
  }

  function retry(id: string) {
    const snapshot = tabs.get(id)?.snapshot;
    if (!snapshot?.writable || !snapshot.saving) return;
    // A concurrent restore waits for this retry before taking over the revision.
    return track(snapshot, snapshot.saving.catch(() =>
      saveWorkspaceView(backend, id, snapshot.view, snapshot.writer, { notify })));
  }

  return {
    editorFor: (id: string) => tabFor(id).editor,
    editor: (id: string) => tabs.get(id)?.editor,
    bulkEdit,
    hasDraft(id: string, mountedChanges?: boolean) {
      if (bulkEdit(id)?.draft) return true;
      if (mountedChanges !== undefined) return mountedChanges;
      const snapshot = tabs.get(id)?.snapshot;
      return !!snapshot && (!!snapshot.saving || !matchesSavedView(snapshot.writer, snapshot.view));
    },
    get: (id: string) => tabs.get(id)?.snapshot,
    retain(snapshot: WorkspaceSession) {
      tabFor(snapshot.projectId).snapshot = snapshot;
      if (snapshot.saving) track(snapshot, snapshot.saving);
    },
    retry,
    prune(retained: ReadonlySet<string>) {
      for (const id of tabs.keys()) if (!retained.has(id)) tabs.delete(id);
    },
    clear: () => tabs.clear(),
  };
}
