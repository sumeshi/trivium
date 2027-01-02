import { get } from "svelte/store";
import type { Backend } from "../backend";
import type { LoadProjectResponse, LoadViewStateResult, ViewState } from "../types";
import type { WorkspaceController } from "./controller";
import type { ViewSaveFeedback, ViewSaveNotice, ViewWriter, WorkspaceSession, WorkspaceViewport } from "./session";
import { readScrollTop } from "../table/tableViewport.ts";
import { cloneTree, emptyHistory, type SavedView } from "./viewState.ts";
import { matchesSavedView, saveWorkspaceView, waitForWorkspaceSave } from "./session.ts";
import { rootGroup } from "../stores/condition.ts";
import { historyForColumns, restoreView } from "./viewStateMapping.ts";
import { sameColumnOrder } from "../filters/searchScope.ts";
import { pruneGroupGranularities, type SavedGroupPanel } from "../analysis/grouping.ts";

interface ViewOptions {
  backend: Backend;
  isReady: () => boolean;
  groupPanel?: () => SavedGroupPanel | undefined;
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
  let disposed = false;
  let watching = false;
  let suspended = false;
  const subscriptions: Array<() => void> = [];
  let timer: ReturnType<typeof setTimeout> | null = null;
  let latest: { signature: string; saving: Promise<void>; feedback: ViewSaveFeedback; idleDue?: boolean } | undefined;
  let viewportRevision = 0;
  let lastViewport: { projectId: string | null; generation: number; signature: string; total: number;
    revision: number; logicalRow: number; scrollLeft: number; viewport?: WorkspaceViewport } | null = null;
  const notify = (message: string) => { if (!disposed) options.notify(message); };
  const cancelScheduled = () => {
    if (timer) clearTimeout(timer);
    timer = null;
    if (latest) latest.idleDue = false;
  };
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
      ? { top: readScrollTop(body), height: body.clientHeight, rowHeight: get(workspace.rowHeight), totalRows: total }
      : undefined;
    const current = { projectId, generation, signature, total,
      revision: viewportRevision, logicalRow: options.logicalRow(), scrollLeft: options.scrollLeft(), viewport };
    if (connected) lastViewport = current;
    return current;
  };
  const ready = () => !disposed && options.isReady();
  const ownsView = (id: string | null): id is string => !!id && ready() && id === get(workspace.currentProjectId);
  const canSave = () => writable && writer.revision !== null;
  const canFlush = (projectId: string | null): projectId is string =>
    ownsView(projectId) && canSave();

  function restoreControls(saved: SavedView | null, session?: WorkspaceSession | null) {
    workspace.qualifiedSearch.set(session?.qualifiedSearch);
    workspace.restoreViewConditions(saved ? cloneTree(saved.condition) : rootGroup());
    workspace.restoreGroupFilter(saved?.groupPanel?.filter);
    if (saved?.groupPanel?.filter && !get(workspace.groupSelection)) {
      notify("Saved group selection no longer matches the filter. Review the restored Rules.");
    }
    workspace.search.set(saved?.search ?? "");
    workspace.searchColumns.restore(saved ?? { searchColumns: [] });
    workspace.flagFilter.set(saved?.flagFilter ?? "all");
    workspace.bookmarkedOnly.set(saved?.bookmarkedOnly ?? false);
    workspace.hiddenColumns.set(new Set(saved?.hiddenColumns ?? []));
    workspace.frozenThrough.set(saved?.frozenThrough);
    workspace.columnOrder.set(saved?.columnOrder ?? []);
    workspace.columnFormatPreferences.set(saved?.columnFormats ?? {});
    workspace.sortKey.set(saved?.sortKey ?? null);
    workspace.sortDirection.set(saved?.sortDirection ?? "asc");
    if (saved) workspace.columnWidths.apply(saved.columnWidths);
    if (saved?.noteColumnWidth !== undefined) workspace.columnWidths.note.set(saved.noteColumnWidth);
  }

  const projectView = (logicalRow = viewportSnapshot().logicalRow, condition = get(workspace.conditionTree)): ViewState => {
    const panel = options.groupPanel?.();
    const groupPanel = panel && {
      ...panel,
      columns: [...panel.columns],
      granularities: pruneGroupGranularities(panel.columns, panel.granularities),
    };
    return {
      search: get(workspace.search),
      ...workspace.searchColumns.snapshot(),
      condition: condition as unknown as Record<string, unknown>,
      flagFilter: get(workspace.flagFilter),
      bookmarkedOnly: get(workspace.bookmarkedOnly),
      sortKey: get(workspace.sortKey),
      sortDirection: get(workspace.sortDirection),
      hiddenColumns: Array.from(get(workspace.hiddenColumns)),
      ...(get(workspace.frozenThrough) !== undefined ? { frozenThrough: get(workspace.frozenThrough) } : {}),
      columnWidths: workspace.columnWidths.snapshot(),
      noteColumnWidth: get(workspace.columnWidths.note),
      columnOrder: [...get(workspace.columnOrder)],
      columnFormats: { ...get(workspace.columnFormatPreferences) },
      ...(groupPanel ? { groupPanel } : {}),
      logicalRow,
    };
  };
  // Tab snapshots own their Rules. The write queue takes its own copy at admission.
  const buildViewState = (logicalRow?: number) => projectView(logicalRow, cloneTree(get(workspace.conditionTree)));
  const hasChanges = () => !!latest || !matchesSavedView(writer, projectView());
  const snapshotSession = (mode: "capture" | "switch" = "capture"): WorkspaceSession | null => {
    const projectId = get(workspace.currentProjectId);
    if (!ownsView(projectId)) return null;
    const viewport = viewportSnapshot();
    const queryError = get(workspace.queryError);
    const view = buildViewState(viewport.logicalRow);
    workspace.rememberOffset(viewport.logicalRow);
    const session: WorkspaceSession = {
      projectId, view, sourceColumns: get(workspace.sourceColumns), rowSelection: get(workspace.rowSelection),
      selectionSignature: viewport.signature, history: workspace.snapshotHistory(),
      qualifiedSearch: get(workspace.qualifiedSearch),
      ...(queryError?.cancelled ? { cancelledSearchPage: queryError.page } : {}),
      scrollLeft: viewport.scrollLeft, writable: canFlush(projectId), writer, canReload: false,
      ...(viewport.viewport ? { viewport: { ...viewport.viewport } } : {}),
    };
    const switching = mode === "switch" && session.writable;
    if (switching || (persistent && !latest && writer.revision !== null)) {
      const signature = JSON.stringify(view);
      session.canReload = !latest && writer.baseline === signature;
      if (switching) session.saving = persist(projectId, "switch", view, signature);
    }
    return session;
  };
  const markRestored = (session: WorkspaceSession | null) => {
    if (!session || matchesSavedView(writer, session.view)) {
      writer.baseline = JSON.stringify(projectView());
    }
  };
  const markRestoredRow = (requested: number, actual: number) => {
    if (requested === actual || latest) return;
    // Only absorb automatic clamping, never edits made while the page loaded.
    const state = projectView(requested);
    if (matchesSavedView(writer, state)) {
      writer.baseline = JSON.stringify({ ...state, logicalRow: actual });
    }
  };
  const persist = async (projectId: string, mode: "idle" | "close" | "switch", state: ViewState,
    signature = JSON.stringify(state)) => {
    const notifyOnError = mode !== "close";
    // The write owns its notification even when autosave and teardown await it together.
    if (!latest && (writer.baseline === signature || writer.rejected === signature)) return;
    if (latest?.signature !== signature) {
      const feedback = { notify: options.notifySave ?? options.notify, notifyOnError };
      const saving = saveWorkspaceView(options.backend, projectId, state, writer, feedback, signature);
      latest = { signature, saving, feedback };
      const settled = () => {
        if (latest?.saving !== saving) return;
        const { idleDue } = latest;
        latest = undefined;
        if (idleDue) void flushPersist(projectId);
      };
      void saving.then(settled, settled);
    } else if (!notifyOnError) {
      // An explicit close joining an autosave owns the retry warning.
      latest.feedback.notifyOnError = false;
    }
    if (mode !== "idle") return latest.saving;
    await latest.saving.catch(error => console.error("[view] failed to save view state:", error));
  };
  const flushPersist = async (projectId: string | null, mode: "idle" | "close" = "idle") => {
    if (canFlush(projectId)) return persist(projectId, mode, projectView());
  };
  const schedulePersist = () => {
    if (suspended || !ready() || !canSave()) return;
    cancelScheduled();
    timer = setTimeout(() => {
      timer = null;
      // Capture the latest idle state once the previous write has settled.
      if (latest) latest.idleDue = true;
      else void flushPersist(get(workspace.currentProjectId));
    }, 250);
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
      workspace.scrollTop, workspace.scrollLeft, workspace.columnOrder, workspace.columnFormatPreferences,
      workspace.columnWidths, workspace.columnWidths.note]) {
      let initial = true;
      subscriptions.push(store.subscribe(() => {
        if (initial) { initial = false; return; }
        if (store === workspace.scrollTop || store === workspace.scrollLeft) viewportRevision += 1;
        if (store !== workspace.scrollLeft) schedulePersist();
      }));
    }
  };

  const loadSavedView = async (
    detail: LoadProjectResponse,
    session: WorkspaceSession | null,
    isCurrent: () => boolean,
    reload = false,
  ): Promise<{ saved: SavedView | null; session: WorkspaceSession | null } | undefined> => {
    cancelScheduled();
    latest = undefined;
    const projectId = detail.project.meta.id;
    await waitForWorkspaceSave(projectId, session);
    if (disposed || !isCurrent()) return undefined;
    writer = session?.writer ? { ...session.writer } : { revision: "missing" };
    const readDisk = persistent && (!session || (reload && session.canReload && writer.revision !== null));
    writable = persistent && !detail.read_only && (readDisk || !!session?.writable);
    if (persistent && detail.read_only && (session?.writable ?? true)) {
      notify("This project is read-only. View changes will only last for this session.");
    }
    if (readDisk) {
      let loaded: LoadViewStateResult | undefined;
      try {
        loaded = await options.backend.loadViewState({ projectId });
      } catch (error) { console.error("[view] failed to load view state:", error); }
      if (disposed || !isCurrent()) return undefined;
      if (!loaded || loaded.status === "unreadable") {
        writable = false;
        notify("Saved view settings could not be read. This session will not overwrite them.");
      } else if (!session || loaded.revision !== writer.revision) {
        const saved = loaded.state ? restoreView(loaded.state, detail.columns) : null;
        if (!loaded.state || saved) {
          writer = { revision: loaded.revision };
          return { saved, session: null };
        }
        writable = false;
        notify("Saved view settings are invalid. This session will not overwrite them.");
      }
    }
    if (!session) return { saved: null, session: null };
    const saved = restoreView(session.view, detail.columns);
    if (!saved) {
      writable = false;
      notify("Tab view settings are invalid. This session will not overwrite them.");
      return { saved: null, session: null };
    }
    if (!sameColumnOrder(session.sourceColumns, detail.columns)) {
      const history = historyForColumns(session.history, detail.columns);
      if (history !== session.history) {
        notify("Some Rules history was skipped because the project's columns changed.");
        session = { ...session, history: history ?? emptyHistory(saved.condition, saved.logicalRow) };
      }
    }
    return { saved, session };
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
  const captureViewport = () => { viewportSnapshot(); };
  return { restoreControls, buildViewState, captureViewport, snapshotSession, ownsView, hasChanges, canFlush, flushPersist,
    schedulePersist, watch, cancelScheduled, suspendPersistence, loadSavedView, markRestored, markRestoredRow };
}
