import { get } from "svelte/store";
import type { Backend } from "../backend";
import type { LoadProjectResponse, LoadViewStateResult, ViewState } from "../types";
import type { WorkspaceController } from "./controller";
import type { ViewSaveFeedback, ViewSaveNotice, ViewWriter, WorkspaceSession, WorkspaceViewport } from "./session";
import { cloneTree, type SavedView } from "./viewState.ts";
import { saveWorkspaceView, tabViewSaves, waitForWorkspaceSave } from "./session.ts";
import { restoreView } from "./viewStateMapping.ts";
import { pruneGroupGranularities, type GroupPanelState } from "../analysis/grouping.ts";

interface ViewOptions {
  backend: Backend;
  isReady: () => boolean;
  columnWidths: () => Map<string, number>;
  noteColumnWidth?: () => number;
  groupPanel?: () => GroupPanelState | undefined;
  logicalRow: () => number;
  scrollLeft: () => number;
  signature: () => string;
  /** Temporary projects keep tab snapshots in memory but never load or save view_state. */
  persist?: boolean;
  notify: (message: string) => void;
  notifySave?: ViewSaveNotice;
}

/** View persistence and lightweight tab snapshots share a single projection. */
export function createWorkspaceView(workspace: WorkspaceController, options: ViewOptions) {
  const persistent = options.persist ?? true;
  let writable = persistent;
  let writer: ViewWriter = { revision: "missing" };
  let retryViewLoad = false;
  let disposed = false;
  let watching = false;
  let suspended = false;
  const subscriptions: Array<() => void> = [];
  let timer: ReturnType<typeof setTimeout> | null = null;
  let viewportRevision = 0;
  let lastViewport: { projectId: string | null; generation: number; signature: string; total: number;
    revision: number; logicalRow: number; scrollLeft: number; viewport?: WorkspaceViewport } | null = null;
  const notify = (message: string) => { if (!disposed) options.notify(message); };
  const cancelScheduled = () => { if (timer) clearTimeout(timer); timer = null; };
  const viewportSnapshot = () => {
    const projectId = get(workspace.currentProjectId), generation = get(workspace.viewGeneration);
    const signature = options.signature(), total = get(workspace.totalFilteredRows);
    const body = get(workspace.bodyScrollEl);
    const connected = body?.isConnected === true;
    // Svelte can detach the parent's wrapper before this view's onDestroy.
    // Detached scroll getters read 0; retain the last live capture, including
    // input ahead of the rAF-published stores, for both the tab and final save.
    if (!connected && lastViewport?.projectId === projectId && lastViewport.generation === generation
      && lastViewport.signature === signature && lastViewport.total === total
      && lastViewport.revision === viewportRevision) return lastViewport;
    // Back and Forward can target a different row before the visible table moves.
    const viewport = connected && get(workspace.resultStatus) === "ready"
      ? { top: body.scrollTop, height: body.clientHeight, rowHeight: get(workspace.rowHeight), totalRows: total }
      : undefined;
    const current = { projectId, generation, signature, total,
      revision: viewportRevision, logicalRow: options.logicalRow(), scrollLeft: options.scrollLeft(), viewport };
    if (connected) lastViewport = current;
    return current;
  };
  const canSave = () => !disposed && writable && writer.revision !== null && options.isReady();
  const canFlush = (projectId: string | null): projectId is string =>
    !!projectId && canSave() && projectId === get(workspace.currentProjectId);
  const buildViewState = (logicalRow = viewportSnapshot().logicalRow): ViewState => {
    const panel = options.groupPanel?.();
    const groupPanel = panel && {
      ...panel,
      granularities: pruneGroupGranularities(panel.columns, panel.granularities),
      filter: panel.filter ? { ids: panel.filter.ids, selection: panel.filter.selection } : null,
    };
    return {
      search: get(workspace.search),
      searchColumns: [...get(workspace.searchColumns)],
      condition: cloneTree(get(workspace.conditionTree)) as unknown as Record<string, unknown>,
      flagFilter: get(workspace.flagFilter),
      bookmarkedOnly: get(workspace.bookmarkedOnly),
      sortKey: get(workspace.sortKey),
      sortDirection: get(workspace.sortDirection),
      hiddenColumns: Array.from(get(workspace.hiddenColumns)),
      ...(get(workspace.frozenThrough) !== undefined ? { frozenThrough: get(workspace.frozenThrough) } : {}),
      columnWidths: Object.fromEntries(options.columnWidths()),
      ...(options.noteColumnWidth ? { noteColumnWidth: options.noteColumnWidth() } : {}),
      columnOrder: [...get(workspace.columnOrder)],
      columnFormats: { ...get(workspace.columnFormatPreferences) },
      ...(groupPanel ? { groupPanel } : {}),
      logicalRow,
    };
  };
  const snapshotSession = (): WorkspaceSession | null => {
    const projectId = get(workspace.currentProjectId);
    if (disposed || !options.isReady() || !projectId) return null;
    const viewport = viewportSnapshot();
    const queryError = get(workspace.queryError);
    workspace.rememberOffset(viewport.logicalRow);
    return {
      projectId, view: buildViewState(viewport.logicalRow), rowSelection: structuredClone(get(workspace.rowSelection)),
      selectionSignature: viewport.signature, history: workspace.snapshotHistory(),
      qualifiedSearch: get(workspace.qualifiedSearch),
      searchJoinOrder: workspace.searchColumns.joinOrder,
      ...(queryError?.cancelled ? { cancelledSearchPage: queryError.page } : {}),
      scrollLeft: viewport.scrollLeft, writable: canSave(), writer,
      ...(persistent && (retryViewLoad || writer.revision === null) ? { retryViewLoad: true } : {}),
      ...(viewport.viewport ? { viewport: viewport.viewport } : {}),
    };
  };
  type ViewSave = { signature: string; saving: Promise<void>; feedback?: ViewSaveFeedback };
  let saves: { latest?: ViewSave; confirmed?: ViewSave } = {};
  const rememberSave = (next: ViewSave) => {
    const owner = saves;
    owner.latest = next;
    // Writes settle in order. A failed edit leaves the last successful view intact.
    void next.saving.then(
      () => { owner.confirmed = next; },
      () => { if (owner.latest === next) owner.latest = owner.confirmed; },
    );
  };
  const markRestored = (session: WorkspaceSession | null) => {
    if (!writable) return;
    const saving = session ? tabViewSaves.get(session) : Promise.resolve();
    if (saving) rememberSave({ signature: JSON.stringify(buildViewState()), saving });
  };
  const markRestoredRow = (requested: number, actual: number) => {
    if (requested === actual || !saves.latest) return;
    // Only absorb automatic clamping, never edits made while the page loaded.
    const state = buildViewState(requested);
    if (saves.latest.signature === JSON.stringify(state)) {
      saves.latest.signature = JSON.stringify({ ...state, logicalRow: actual });
    }
  };
  const flushPersist = async (projectId: string | null, notifyOnError = true, strict = false) => {
    if (!canFlush(projectId)) return;
    const state = buildViewState();
    const signature = JSON.stringify(state);
    // The write owns its notification even when autosave and teardown await it together.
    let latest = saves.latest;
    if (latest?.signature !== signature) {
      const feedback = { notify: options.notifySave ?? options.notify, notifyOnError };
      const saving = saveWorkspaceView(options.backend, projectId, state, writer, feedback);
      latest = { signature, saving, feedback };
      rememberSave(latest);
    } else if (latest.feedback && !notifyOnError) {
      // An explicit close joining an autosave owns the retry warning.
      latest.feedback.notifyOnError = false;
    }
    if (strict) return latest.saving;
    await latest.saving.catch(error => console.error("[view] failed to save view state:", error));
  };
  const schedulePersist = () => {
    if (suspended || !canSave()) return;
    cancelScheduled();
    timer = setTimeout(() => { timer = null; void flushPersist(get(workspace.currentProjectId)); }, 250);
  };

  // Subscribe here so viewport updates do not invalidate the parent component
  // or rebuild a saved-view object on every scroll. Snapshot only after idle.
  const watch = () => {
    if (watching || disposed) return;
    watching = true;
    // History navigation can supersede a live capture without changing the result set.
    subscriptions.push(workspace.pendingFilters.subscribe(() => { viewportRevision += 1; }));
    for (const store of [workspace.search, workspace.searchColumns, workspace.flagFilter,
      workspace.bookmarkedOnly, workspace.sortKey, workspace.sortDirection,
      workspace.hiddenColumns, workspace.frozenThrough, workspace.conditionTree, workspace.groupSelection,
      workspace.scrollTop, workspace.scrollLeft, workspace.columnOrder, workspace.columnFormatPreferences]) {
      let initial = true;
      subscriptions.push(store.subscribe(() => {
        if (initial) { initial = false; return; }
        if (store === workspace.scrollTop || store === workspace.scrollLeft) viewportRevision += 1;
        schedulePersist();
      }));
    }
  };

  const loadSavedView = async (
    detail: LoadProjectResponse,
    session: WorkspaceSession | null,
    isCurrent: () => boolean,
  ): Promise<SavedView | null | undefined> => {
    cancelScheduled();
    saves = {};
    writable = persistent && !detail.read_only && (session?.writable ?? true);
    retryViewLoad = persistent && (session?.retryViewLoad ?? false);
    const projectId = detail.project.meta.id;
    let state: ViewState | null = session?.view ?? null;
    let status: LoadViewStateResult["status"] = session ? "ok" : "missing";
    let loadFailed = false;
    await waitForWorkspaceSave(projectId);
    if (disposed || !isCurrent()) return undefined;
    writer = session?.writer ? { ...session.writer } : { revision: "missing" };
    if (!session && persistent) {
      try {
        const loaded = await options.backend.loadViewState({ projectId });
        if (disposed || !isCurrent()) return undefined;
        writer.revision = loaded.revision;
        state = loaded.state;
        status = loaded.status;
      } catch (error) { console.error("[view] failed to load view state:", error); loadFailed = true; }
    }
    if (disposed || !isCurrent()) return undefined;
    let saved: SavedView | null = null;
    if (loadFailed || status === "unreadable") {
      writable = false;
      retryViewLoad = loadFailed;
      notify("Saved view settings could not be read. This session will not overwrite them.");
      return null;
    }
    if (state) {
      saved = restoreView(state, detail.columns);
      if (!saved) {
        writable = false;
        notify("Saved view settings are invalid. This session will not overwrite them.");
      }
    }
    if (persistent && detail.read_only && (session?.writable ?? true)) {
      if (!state || saved) retryViewLoad = true;
      notify("This project is read-only. View changes will only last for this session.");
    }
    return saved;
  };
  workspace.onDispose(() => {
    disposed = true;
    lastViewport = null;
    cancelScheduled();
    for (const unsubscribe of subscriptions) unsubscribe();
  });
  const suspendPersistence = (value: boolean) => {
    suspended = value;
    if (value) cancelScheduled();
  };
  return { buildViewState, snapshotSession, canFlush, flushPersist, schedulePersist, watch, cancelScheduled,
    suspendPersistence, loadSavedView, markRestored, markRestoredRow };
}
