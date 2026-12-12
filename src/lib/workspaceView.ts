import { get } from "svelte/store";
import type { Backend } from "./backend";
import type { LoadProjectResponse, ViewState } from "./types";
import type { WorkspaceController } from "./workspaceController";
import type { ViewWriter, WorkspaceSession, WorkspaceViewport } from "./workspaceSession";
import { cloneTree, type SavedView } from "./viewState.ts";
import { reportViewConflict, saveWorkspaceView, tabViewSaves, waitForWorkspaceSave } from "./workspaceSession.ts";
import { savedViewFromUnknown, viewStateWarnings } from "./viewStateMapping.ts";
import type { GroupPanelState } from "./grouping";
import type { EditorCondition } from "./stores/condition";

const obsoleteGroupMessage =
  "This saved Groups filter uses older missing-value rules. Remove its old rules in Rules and recreate the filter in Groups. The saved view is kept until the old rules are removed.";

interface ViewOptions {
  backend: Backend;
  isReady: () => boolean;
  columnWidths: () => Map<string, number>;
  noteColumnWidth?: () => number;
  groupPanel?: () => GroupPanelState | undefined;
  logicalRow: () => number;
  scrollLeft: () => number;
  signature: () => string;
  notify: (message: string) => void;
}

/** View persistence and lightweight tab snapshots share a single projection. */
export function createWorkspaceView(workspace: WorkspaceController, options: ViewOptions) {
  let writable = true;
  let writer: ViewWriter = { revision: "missing" };
  let retryViewLoad = false;
  let disposed = false;
  let obsoleteGroupRules: EditorCondition[] = [];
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
    const viewport = connected && get(workspace.queryCountKnown) && !get(workspace.appliedResultLoading)
      ? { top: body.scrollTop, height: body.clientHeight, rowHeight: get(workspace.rowHeight), totalRows: total }
      : undefined;
    const current = { projectId, generation, signature, total,
      revision: viewportRevision, logicalRow: options.logicalRow(), scrollLeft: options.scrollLeft(), viewport };
    if (connected) lastViewport = current;
    return current;
  };
  const hasObsoleteGroupRules = () => workspace.hasObsoleteGroupRules(get(workspace.conditionTree), obsoleteGroupRules);
  const canSave = () => writable && writer.revision !== null && !hasObsoleteGroupRules();
  const obsoleteGroupWarning = () => hasObsoleteGroupRules() ? obsoleteGroupMessage : null;
  const buildViewState = (logicalRow = viewportSnapshot().logicalRow): ViewState => {
    const panel = options.groupPanel?.();
    const groupPanel = panel && (panel.open || panel.columns.length > 0 || panel.filter) ? {
      ...panel,
      granularities: Object.fromEntries(panel.columns.filter(column => Object.hasOwn(panel.granularities, column))
        .map(column => [column, panel.granularities[column]])),
      filter: panel.filter ? { ids: panel.filter.ids, selection: panel.filter.selection } : null,
    } : undefined;
    return {
      version: 1,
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
      columnFormats: { ...get(workspace.columnFormats) },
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
      projectId, view: buildViewState(viewport.logicalRow), selectedRowIds: [...get(workspace.selectedRowIds)],
      selectionSignature: viewport.signature, history: workspace.snapshotHistory(),
      ...(queryError?.cancelled ? { cancelledSearchPage: queryError.page } : {}),
      scrollLeft: viewport.scrollLeft, writable: canSave(), writer,
      // History can bring an old rule back after the active view is repaired.
      ...(obsoleteGroupRules.length ? { obsoleteGroups: { rules: structuredClone(obsoleteGroupRules), writable } } : {}),
      ...(retryViewLoad || writer.revision === null ? { retryViewLoad: true } : {}),
      ...(viewport.viewport ? { viewport: viewport.viewport } : {}),
    };
  };
  type ViewSave = { signature: string; saving: Promise<void> };
  let saves: { latest?: ViewSave; confirmed?: ViewSave } = {};
  const rememberSave = (signature: string, saving: Promise<void>) => {
    const owner = saves;
    const next = { signature, saving };
    owner.latest = next;
    // Writes settle in order. A failed edit leaves the last successful view intact.
    void saving.then(
      () => { owner.confirmed = next; },
      () => { if (owner.latest === next) owner.latest = owner.confirmed; },
    );
    return saving;
  };
  const markRestored = (session: WorkspaceSession | null) => {
    if (!writable) return;
    const saving = session ? tabViewSaves.get(session) : Promise.resolve();
    if (saving) rememberSave(JSON.stringify(buildViewState()), saving);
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
    if (disposed || !projectId || !canSave() || !options.isReady() || projectId !== get(workspace.currentProjectId)) return;
    const state = buildViewState();
    const signature = JSON.stringify(state);
    const owner = writer;
    try {
      // An unchanged tab must wait for its own write without overwriting a
      // newer view saved by another process.
      await (saves.latest?.signature === signature ? saves.latest.saving
        : rememberSave(signature, saveWorkspaceView(options.backend, projectId, state, owner)));
      if (!disposed && owner === writer) reportViewConflict(owner, notify);
    } catch (error) {
      console.error("[view] failed to save view state:", error);
      if (notifyOnError) notify("Failed to save view settings. Evidence and annotations are unchanged.");
      if (strict) throw error;
    }
  };
  const schedulePersist = () => {
    if (disposed || suspended || !canSave() || !options.isReady()) return;
    cancelScheduled();
    timer = setTimeout(() => { timer = null; void flushPersist(get(workspace.currentProjectId)); }, 250);
  };

  // Subscribe here so viewport updates do not invalidate the parent component
  // or rebuild a saved-view object on every scroll. Snapshot only after idle.
  const watch = () => {
    if (watching || disposed) return;
    watching = true;
    for (const store of [workspace.search, workspace.searchColumns, workspace.flagFilter,
      workspace.bookmarkedOnly, workspace.sortKey, workspace.sortDirection,
      workspace.hiddenColumns, workspace.frozenThrough, workspace.conditionTree, workspace.groupSelection,
      workspace.scrollTop, workspace.scrollLeft, workspace.columnOrder, workspace.columnFormats]) {
      let initial = true;
      subscriptions.push(store.subscribe(() => {
        if (initial) { initial = false; return; }
        // An asynchronous import may leave this view interactive after its
        // last tab capture. Prefer newer published offsets at teardown.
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
    writable = session?.obsoleteGroups?.writable ?? session?.writable ?? true;
    obsoleteGroupRules = [];
    retryViewLoad = session?.retryViewLoad ?? false;
    const projectId = detail.project.meta.id;
    let state: ViewState | null = session?.view ?? null;
    let status: "ok" | "missing" | "unreadable" | "newer" = session ? "ok" : "missing";
    let loadFailed = false;
    await waitForWorkspaceSave(projectId);
    if (disposed || !isCurrent()) return undefined;
    writer = session?.writer ? { ...session.writer } : { revision: "missing" };
    if (!session) {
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
    if (loadFailed || status === "unreadable" || status === "newer") {
      writable = false;
      retryViewLoad = loadFailed;
      notify(status === "newer"
        ? "Saved view settings were written by a newer version. The file is kept; changes in this session will not overwrite it."
        : "Saved view settings could not be read. The file is kept; changes in this session will not overwrite it.");
      return null;
    }
    if (state) {
      saved = savedViewFromUnknown(state, detail.columns);
      if (!saved) {
        writable = false;
        notify("Saved view settings could not be restored. The file is kept; changes in this session will not overwrite it.");
      } else {
        obsoleteGroupRules = session?.obsoleteGroups?.rules ??
          workspace.obsoleteGroupRules(saved.condition, saved.groupPanel?.filter);
        if (workspace.hasObsoleteGroupRules(saved.condition, obsoleteGroupRules)) notify(obsoleteGroupMessage);
        const warnings = viewStateWarnings(state, detail.columns);
        if (warnings.length > 0) {
          writable = false;
          notify(`Unsupported saved view settings: ${warnings.join(", ")}. Showing defaults without overwriting the saved view. Annotations are saved normally.`);
        }
      }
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
  return { buildViewState, snapshotSession, flushPersist, schedulePersist, watch, cancelScheduled,
    suspendPersistence, loadSavedView, markRestored, markRestoredRow, obsoleteGroupWarning };
}
