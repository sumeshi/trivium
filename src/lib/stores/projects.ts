import { derived, get, writable } from "svelte/store";
import { createOwnedRequests } from "../workspace/requests.ts";
import { errorMessage, isJobCancelled } from "../errors.ts";
import type { Backend, DateTimeFormatEdit } from "../backend";
import type { ImportOptions, IocEntry, LoadProjectResponse, ProjectListing, ProjectSummary } from "../types";
import { createImportPreview } from "../imports/importPreview.ts";
import {
  columnLayout, createColumnPool, defaultImportOptions, importFileName, isCsvSource,
  recheckedSelection, withImportColumns, type ImportColumns,
} from "../imports/importOptions.ts";

type MetadataPatch = Partial<Pick<ProjectSummary["meta"], "description" | "flagged_records" | "datetime_formats">>;

export type WorkspaceProject = ProjectSummary & { temporary?: true };

function patchSummary(project: WorkspaceProject, patch?: MetadataPatch): WorkspaceProject {
  return patch ? { ...project, meta: { ...project.meta, ...patch } } : project;
}

export interface ProjectsState {
  projects: WorkspaceProject[];
  openProjectIds: string[];
  selectedProjectId: string | null;
  projectDetail: LoadProjectResponse | null;
  isLoadingProjects: boolean;
  deletingProjectIds: string[];
  projectsError: string;
  isLoadingDetail: boolean;
  detailError: string;
  /** The current load should retry reading settings instead of using its cached tab view. */
  retrySavedView: boolean;
  creating: boolean;
  cancellingImport: boolean;
  projectsLoaded: boolean;
  pendingDescription: string;
  pendingFilePaths: string[];
  pendingDelimiters: ReadonlyMap<string, string>;
  pendingColumns: ReadonlyMap<string, ImportColumns>;
  pendingRestoreAnnotations: boolean;
  pendingImportOptions: ImportOptions;
  importFailures: ProjectImportFailure[];
}

export interface ProjectImportFailure {
  path: string;
  fileName: string;
  message: string;
}

export interface ProjectImportResult {
  imported: ProjectSummary[];
  failures: ProjectImportFailure[];
  cancelled: boolean;
  openError?: string;
}

function retainFiles<T>(settings: ReadonlyMap<string, T>, paths: readonly string[]) {
  const retained = new Map<string, T>();
  for (const path of paths) {
    const value = settings.get(path);
    if (value !== undefined) retained.set(path, value);
  }
  return retained;
}

export type NavigationMode = "automatic" | "explicit";

export function createProjectController(
  backend: Backend,
  canNavigate: (mode: NavigationMode) => boolean = () => true,
  confirmDuplicate?: (name: string, existing: string) => Promise<boolean>,
  hasDraft: (id: string) => boolean = () => false,
) {
  // Only the active detail is retained; inactive tabs have IDs and UI snapshots.
  let disposed = false;
  const reads = createOwnedRequests();
  const preview = createImportPreview(backend);
  const columnReads = createOwnedRequests();
  let detailGeneration = 0;
  let navigationRevision = 0;
  function claimNavigation() { navigationRevision += 1; }

  function navigationGuard(allowed = () => canNavigate("automatic")) {
    const revision = navigationRevision;
    return () => !disposed && revision === navigationRevision && allowed();
  }

  let pendingListEdits: Map<string, MetadataPatch> | null = null;
  let importRequestId: string | null = null;
  let refreshDuringImport: (() => void) | null = null;
  const deletingProjects = new Set<string>();
  const pendingTemporaryDiscards = new Set<string>();
  const importProgress = writable<{ index: number; total: number; fileName: string } | null>(null);
  const state = writable<ProjectsState>({
    projects: [], openProjectIds: [], selectedProjectId: null, projectDetail: null,
    isLoadingProjects: false, deletingProjectIds: [], projectsError: "", isLoadingDetail: false, creating: false, cancellingImport: false,
    projectsLoaded: false, detailError: "", retrySavedView: false, pendingDescription: "", pendingFilePaths: [],
    pendingDelimiters: new Map(), pendingColumns: new Map(), pendingRestoreAnnotations: false,
    pendingImportOptions: defaultImportOptions(),
    importFailures: [],
  });
  const canCreateProject = derived(state, ($state) => $state.pendingFilePaths.length > 0 &&
    Array.from($state.pendingColumns.values()).every(({ sources, excluded, check }) => !check && excluded.length < sources.length));

  function setPendingDescription(pendingDescription: string) {
    state.update((value) => ({ ...value, pendingDescription }));
  }

  function setPendingDelimiter(path: string, delimiter: string) {
    const current = get(state);
    if (!isCsvSource(path) || !current.pendingFilePaths.includes(path)) return;
    if (delimiter === (current.pendingDelimiters.get(path) ?? "")) return;
    const delimiters = new Map(current.pendingDelimiters).set(path, delimiter);
    setPendingImportOptions(current.pendingImportOptions, current.pendingRestoreAnnotations, delimiters);
  }

  function setPendingColumns(paths: readonly string[], selection: ImportColumns) {
    state.update(value => {
      if (value.creating) return value;
      const targets = new Set(paths);
      const pendingColumns = new Map(value.pendingColumns);
      for (const path of value.pendingFilePaths) {
        if (!targets.has(path)) continue;
        if (selection.excluded.length) pendingColumns.set(path, selection);
        else pendingColumns.delete(path);
      }
      return { ...value, pendingColumns };
    });
  }

  function setPendingRestoreAnnotations(restore: boolean) {
    setPendingImportOptions(get(state).pendingImportOptions, restore);
  }

  function setPendingImportOptions(options: ImportOptions, restore = get(state).pendingRestoreAnnotations,
    pendingDelimiters = get(state).pendingDelimiters) {
    const current = get(state);
    const previous = current.pendingImportOptions;
    const pendingRestoreAnnotations = restore && options.hasHeaders && current.pendingFilePaths.some(isCsvSource);
    const pendingColumns = new Map(current.pendingColumns);
    columnReads.cancelAll();
    for (const [path, selection] of pendingColumns) {
      const csv = isCsvSource(path);
      if (options.encoding !== previous.encoding || (csv && options.hasHeaders !== previous.hasHeaders)
          || pendingDelimiters.get(path) !== current.pendingDelimiters.get(path)) {
        pendingColumns.set(path, { ...selection, check: "schema" });
      } else if (options.recover !== previous.recover || (csv && pendingRestoreAnnotations !== current.pendingRestoreAnnotations)) {
        pendingColumns.set(path, { ...selection, check: selection.check ?? "width" });
      }
    }
    state.set({ ...current, pendingImportOptions: { ...options }, pendingDelimiters, pendingColumns, pendingRestoreAnnotations });
    void recheckColumns(get(state));
  }

  async function recheckColumns(snapshot: ProjectsState) {
    const { pendingImportOptions: options, pendingRestoreAnnotations, pendingDelimiters } = snapshot;
    const refreshed = new Map<string, ImportColumns>();
    const share = createColumnPool();
    for (const [path, selection] of snapshot.pendingColumns) {
      if (get(state).pendingImportOptions !== options) return;
      if (!selection.check || get(state).pendingColumns.get(path) !== selection) continue;
      const request = {
        path, delimiter: pendingDelimiters.get(path) ?? "", importOptions: withImportColumns(options, selection),
        restoreAnnotations: pendingRestoreAnnotations && isCsvSource(path),
      };
      try {
        const visible = await preview.visibleSample(request);
        if (get(state).pendingImportOptions !== options) return;
        if (get(state).pendingColumns.get(path) !== selection) continue;
        const sample = visible ?? await columnReads.run("columns", backend, requestId =>
          backend.previewImport({ ...request, requestId, columnsOnly: true, importOptions: options }));
        const checked = recheckedSelection(selection, columnLayout(sample));
        if (checked) refreshed.set(path, share(checked));
      } catch { /* The preview offers a reset for invalid selections. */ }
    }
    if (!refreshed.size || disposed || get(state).pendingImportOptions !== options) return;
    state.update(value => {
      const pendingColumns = new Map(value.pendingColumns);
      for (const [path, current] of pendingColumns) {
        const checked = current === snapshot.pendingColumns.get(path) ? refreshed.get(path) : undefined;
        pendingColumns.set(path, checked ?? share(current));
      }
      return { ...value, pendingColumns };
    });
  }

  function setPendingFiles(paths: string[]) {
    columnReads.cancelAll();
    preview.reset();
    const pendingFilePaths = [...new Set(paths.filter((path) => path.length > 0))];
    state.update((value) => ({
      ...value, pendingFilePaths,
      pendingDelimiters: retainFiles(value.pendingDelimiters, pendingFilePaths),
      pendingColumns: new Map(),
      pendingImportOptions: defaultImportOptions(),
      pendingRestoreAnnotations: false, importFailures: [],
    }));
  }

  function resetPending() {
    columnReads.cancelAll();
    preview.reset();
    state.update((value) => ({
      ...value, pendingDescription: "", pendingFilePaths: [],
      pendingDelimiters: new Map(), pendingColumns: new Map(), pendingRestoreAnnotations: false, importFailures: [],
      pendingImportOptions: defaultImportOptions(),
    }));
  }

  async function loadProjects(force = false) {
    if (disposed) return;
    if (get(state).projectsLoaded && !force) return;
    refreshDuringImport?.();
    const edits = new Map<string, MetadataPatch>();
    pendingListEdits = edits;
    state.update((value) => ({ ...value, isLoadingProjects: true, projectsError: "" }));
    let listing: ProjectListing;
    try {
      listing = await backend.listProjects();
    } catch (error) {
      if (pendingListEdits !== edits) return;
      pendingListEdits = null;
      state.update((value) => ({ ...value, isLoadingProjects: false,
        projectsError: errorMessage(error, "Could not load saved projects.") }));
      throw error;
    }
    if (pendingListEdits !== edits) return;
    pendingListEdits = null;
    const current = get(state);
    // During a batch, a directory scan can see a project before its import reply arrives.
    const known = refreshDuringImport && new Set(current.projects.map(project => project.meta.id));
    const retained = new Set(listing.warnings.map(warning => warning.project_id));
    const temporary = current.projects.filter(project => project.temporary);
    const temporaryIds = new Set(temporary.map(project => project.meta.id));
    // Keep edits committed after this read started without discarding other discoveries.
    const projects = [
      ...listing.projects.filter(({ meta }) => !temporaryIds.has(meta.id) && (!known || known.has(meta.id)))
        .map(project => patchSummary(project, edits.get(project.meta.id))),
      ...temporary,
    ];
    const discovered = new Set(projects.map(project => project.meta.id));
    // A draft may have been started while Recent was reading the directory.
    for (const id of current.openProjectIds) {
      if (!discovered.has(id) && (hasDraft(id) || (id === current.selectedProjectId && !canNavigate("automatic")))) {
        retained.add(id);
      }
    }
    current.projects.forEach((project, index) => {
      if ((deletingProjects.has(project.meta.id) || retained.has(project.meta.id)) && !discovered.has(project.meta.id)) {
        projects.splice(Math.min(index, projects.length), 0, project);
      }
    });
    const existing = new Set(projects.map((project) => project.meta.id));
    const openProjectIds = current.openProjectIds.filter((id) => existing.has(id));
    let nextId = current.selectedProjectId;
    const selectedExists = nextId !== null && existing.has(nextId);
    if (nextId !== null && !selectedExists) nextId = openProjectIds[0] ?? null;
    if (nextId !== current.selectedProjectId) {
      claimNavigation();
      reads.cancelAll();
    }
    state.update((value) => ({
      ...value, projects, openProjectIds, projectsLoaded: true, isLoadingProjects: false,
      projectsError: listing.warnings.map(warning => warning.message).join("\n"),
      selectedProjectId: nextId,
      projectDetail: selectedExists ? value.projectDetail : null,
      isLoadingDetail: selectedExists ? value.isLoadingDetail : !!nextId,
      detailError: selectedExists ? value.detailError : "",
      retrySavedView: selectedExists && value.retrySavedView,
    }));
    if (!selectedExists && nextId) await loadProjectDetail(nextId);
  }

  async function loadProjectDetail(projectId: string, retrySavedView = false): Promise<boolean> {
    if (disposed) return false;
    claimNavigation();
    const generation = ++detailGeneration;
    state.update((value) => ({
      ...value, selectedProjectId: projectId, projectDetail: null, isLoadingDetail: true, detailError: "", retrySavedView,
      openProjectIds: value.openProjectIds.includes(projectId)
        ? value.openProjectIds : [...value.openProjectIds, projectId],
    }));
    const isCurrent = () => !disposed && generation === detailGeneration && get(state).selectedProjectId === projectId;
    try {
      const loaded = await reads.runUntilCancelled("detail", backend, (requestId) => backend.loadProject(projectId, requestId));
      if (!loaded || !isCurrent()) return false;
      state.update((value) => ({ ...value, projectDetail: loaded, isLoadingDetail: false, detailError: "" }));
      return true;
    } catch (error) {
      if (!isCurrent()) return false;
      state.update((value) => ({ ...value, projectDetail: null, isLoadingDetail: false,
        detailError: errorMessage(error, "Could not open the saved project.") }));
      throw error;
    }
  }

  function rememberHash(hashes: Map<string, string>, { meta }: ProjectSummary) {
    const hash = meta.source_sha256;
    if (hash) hashes.set(hash, meta.source_file_name || meta.name);
  }

  function openHashes(current: ProjectsState, open = new Set(current.openProjectIds)) {
    const hashes = new Map<string, string>();
    for (const project of current.projects) {
      const { id } = project.meta;
      if (open.has(id) && !project.temporary) rememberHash(hashes, project);
    }
    return hashes;
  }

  function duplicatePrompt(hashes: Map<string, string>, { meta }: ProjectSummary) {
    const hash = meta.source_sha256;
    const match = hash && hashes.get(hash);
    if (match) return confirmDuplicate?.(meta.source_file_name || meta.name, match);
  }

  function activateProject(projectId: string) {
    const current = get(state);
    if (current.selectedProjectId === projectId && (current.projectDetail || current.isLoadingDetail)) {
      // Reselecting a tab claims navigation without invalidating its pending read.
      claimNavigation();
      return current.projectDetail !== null;
    }
    return loadProjectDetail(projectId);
  }

  /** Only the first accepted tab needs a detail read. */
  async function selectProject(selection: string | readonly string[]): Promise<boolean> {
    const canContinue = navigationGuard(() => canNavigate("explicit"));
    const current = get(state);
    if (typeof selection === "string") {
      if (deletingProjects.has(selection)) throw new Error("This project is being deleted. Wait for it to finish.");
      if (current.openProjectIds.includes(selection) || !current.projects.some(item => item.meta.id === selection)) {
        return activateProject(selection);
      }
    }
    const ids = typeof selection === "string" ? [selection] : selection;
    const projects = new Map(current.projects.map(project => [project.meta.id, project]));
    const open = new Set(current.openProjectIds);
    const hashes = openHashes(current, open);
    const accepted: string[] = [];
    for (const id of new Set(ids)) {
      const project = projects.get(id);
      if (!project || project.temporary || deletingProjects.has(id)) continue;
      if (!open.has(id)) {
        const prompt = duplicatePrompt(hashes, project);
        if (prompt) {
          const proceed = await prompt;
          if (!canContinue()) return false;
          if (!proceed) continue;
        }
        rememberHash(hashes, project);
      }
      accepted.push(id);
    }
    const latest = get(state);
    const existing = latest.projects === current.projects ? projects : new Set(latest.projects.map(project => project.meta.id));
    const targets = accepted.filter(id => existing.has(id) && !deletingProjects.has(id));
    if (!targets.length) return false;
    if (targets.length > 1) {
      const openProjectIds = [...new Set([...latest.openProjectIds, ...targets])];
      state.update(value => ({ ...value, openProjectIds }));
    }
    return activateProject(targets[0]);
  }

  /** A generated CSV is already imported; opening it needs no second import. */
  async function adoptTemporaryProject(summary: ProjectSummary, activate = true) {
    const id = summary.meta.id;
    if (disposed) { await backend.deleteProject(id); return; }
    const snapshot = { ...structuredClone(summary), temporary: true as const };
    // A list read started before adoption must not prune the new tab.
    pendingListEdits = null;
    state.update(value => ({ ...value, projects: [snapshot, ...value.projects.filter(project => project.meta.id !== id)],
      isLoadingProjects: false,
      openProjectIds: value.openProjectIds.includes(id) ? value.openProjectIds : [...value.openProjectIds, id] }));
    if (activate) await selectProject(id);
  }

  /** Keep a generated result without a tab hidden until its deletion succeeds. */
  async function discardTemporaryProject(id: string) {
    pendingTemporaryDiscards.add(id);
    await backend.deleteProject(id);
    pendingTemporaryDiscards.delete(id);
  }

  /** Closing a tab only changes this workspace; it never deletes a project. */
  async function closeProject(projectId: string, selectAdjacent = true) {
    const current = get(state);
    const index = current.openProjectIds.indexOf(projectId);
    if (index < 0) return;
    const openProjectIds = current.openProjectIds.filter((id) => id !== projectId);
    if (current.selectedProjectId !== projectId) {
      state.update((value) => ({ ...value, openProjectIds }));
      return;
    }
    claimNavigation();
    reads.cancelAll();
    const nextId = selectAdjacent ? openProjectIds[Math.min(index, openProjectIds.length - 1)] ?? null : null;
    state.update((value) => ({
      ...value, openProjectIds, selectedProjectId: nextId,
      projectDetail: null, isLoadingDetail: !!nextId, detailError: "", retrySavedView: false,
    }));
    if (nextId) await loadProjectDetail(nextId);
  }

  async function refreshSelected(retrySavedView = false) {
    const projectId = get(state).selectedProjectId;
    if (projectId && !await loadProjectDetail(projectId, retrySavedView)) return;
    await loadProjects(true);
  }

  async function cancelImport() {
    const requestId = importRequestId;
    if (requestId === null || get(state).cancellingImport) return;
    state.update((value) => ({ ...value, cancellingImport: true }));
    try {
      await backend.cancelOperation(requestId);
    } catch (error) {
      if (disposed || importRequestId !== requestId) return;
      state.update((value) => ({ ...value, cancellingImport: false }));
      throw error;
    }
  }

  async function createProjects(): Promise<ProjectImportResult> {
    const current = get(state);
    if (!current.pendingFilePaths.length) throw new Error("Select a CSV, JSON, JSONL, or NDJSON file first.");
    if (!get(canCreateProject)) throw new Error("Select at least one column in each file.");
    if (current.creating) throw new Error("Files are already being imported.");
    const canActivate = navigationGuard();
    let indexedTabs = current.openProjectIds;
    let hashes = openHashes(current);
    let lastOpened: string | undefined;
    const paths = [...current.pendingFilePaths];
    const importOptions = { ...current.pendingImportOptions };
    const result: ProjectImportResult = { imported: [], failures: [], cancelled: false };
    const tabs = new Map<string, ProjectSummary>();
    let published = 0, publishedProjects = 0;
    // Publish the first file immediately, then double the batch size to bound list copies.
    function publish() {
      const settled = result.imported.length + result.failures.length;
      if (published === settled || disposed) return;
      published = settled;
      const importFailures = [...result.failures];
      if (publishedProjects === result.imported.length) {
        state.update(value => ({ ...value, importFailures }));
        return;
      }
      const added = result.imported.slice(publishedProjects).reverse();
      publishedProjects = result.imported.length;
      pendingListEdits = null;
      state.update(value => {
        const openProjectIds = [...value.openProjectIds, ...tabs.keys()];
        if (value.openProjectIds === indexedTabs) indexedTabs = openProjectIds;
        return { ...value, openProjectIds, projects: [...added, ...value.projects], isLoadingProjects: false, importFailures };
      });
      tabs.clear();
    }
    // Recent and the tab strip must see each import at the same time, after any duplicate prompt.
    let refreshRequested = pendingListEdits !== null;
    pendingListEdits = null;
    refreshDuringImport = () => { refreshRequested = true; publish(); };
    state.update((value) => ({ ...value, creating: true, cancellingImport: false, isLoadingProjects: false, importFailures: [] }));
    try {
      for (const [index, path] of paths.entries()) {
        if (disposed || get(state).cancellingImport) break;
        const requestId = crypto.randomUUID();
        importRequestId = requestId;
        const fileName = importFileName(path);
        importProgress.set({ index: index + 1, total: paths.length, fileName });
        try {
          const csv = isCsvSource(path);
          const columns = current.pendingColumns.get(path);
          const previewToken = preview.sourceToken(path);
          const summary = await backend.createProject({
            path, requestId, description: current.pendingDescription || null,
            ...(previewToken ? { previewToken } : {}),
            delimiter: current.pendingDelimiters.get(path) ?? "",
            restoreAnnotations: current.pendingRestoreAnnotations && csv && importOptions.hasHeaders,
            importOptions: {
              ...withImportColumns(importOptions, columns),
              hasHeaders: !csv || importOptions.hasHeaders,
              ...(columns && { expectedColumns: columns.sources, expectedHeaderWidth: columns.csvHeaderWidth }),
            },
          });
          if (disposed) { result.imported.push(summary); break; }
          importRequestId = null;
          let open = true;
          try {
            const latest = get(state);
            if (latest.openProjectIds !== indexedTabs) {
              indexedTabs = latest.openProjectIds;
              hashes = openHashes(latest);
              for (const tab of tabs.values()) rememberHash(hashes, tab);
            }
            const prompt = duplicatePrompt(hashes, summary);
            if (prompt) open = await prompt;
          } catch (error) {
            open = false;
            result.openError = errorMessage(error, "Could not confirm opening the duplicate project.");
          }
          result.imported.push(summary);
          if (disposed) break;
          if (open) {
            lastOpened = summary.meta.id;
            tabs.set(lastOpened, summary);
            rememberHash(hashes, summary);
          }
        } catch (error) {
          if (get(state).cancellingImport && isJobCancelled(error)) break;
          const failure = { path, fileName, message: errorMessage(error, "Failed to import file.") };
          result.failures.push(failure);
        } finally {
          importRequestId = null;
        }
        if (index + 1 >= published * 2) publish();
      }
      if (disposed) return result;
      publish();
      refreshDuringImport = null;
      // A reply that won the race with cancellation has already committed.
      // Only keep failures and files without a settled import for retry.
      const remaining = paths.slice(result.imported.length + result.failures.length);
      result.cancelled = remaining.length > 0;
      const pendingFilePaths = [...result.failures.map((failure) => failure.path), ...remaining];
      importProgress.set(null);
      if (pendingFilePaths.length) {
        preview.reset(pendingFilePaths);
        state.update((value) => ({
          ...value, pendingFilePaths,
          pendingDelimiters: retainFiles(current.pendingDelimiters, pendingFilePaths),
          pendingColumns: retainFiles(current.pendingColumns, pendingFilePaths),
          pendingImportOptions: { ...importOptions },
          pendingRestoreAnnotations: current.pendingRestoreAnnotations && pendingFilePaths.some(isCsvSource),
        }));
      } else resetPending();
      // A user may navigate or start a note while importing. Keep the new tabs
      // available without replacing a newer choice or a view with an unsaved draft.
      if (result.imported.length || refreshRequested) {
        if (lastOpened && get(state).openProjectIds.includes(lastOpened) && canActivate()) {
          try { await loadProjectDetail(lastOpened); }
          catch (error) { result.openError = errorMessage(error, "Could not open the imported project."); }
        }
        try { await loadProjects(true); }
        catch (error) { result.openError ??= errorMessage(error, "Could not refresh the project list."); }
      }
      return result;
    } finally {
      refreshDuringImport = null;
      importProgress.set(null);
      if (!disposed) state.update((value) => ({ ...value, creating: false, cancellingImport: false }));
    }
  }

  function beginDeletion(ids: readonly string[]) {
    if (ids.some(id => deletingProjects.has(id))) throw new Error("This project is already being deleted.");
    for (const id of ids) deletingProjects.add(id);
    pendingListEdits = null;
    state.update(value => ({ ...value, deletingProjectIds: [...deletingProjects], isLoadingProjects: false }));
  }

  function finishDeletion(ids: readonly string[], removed: Set<string>) {
    for (const id of ids) deletingProjects.delete(id);
    if (disposed) return;
    // A delayed discovery must not restore an acknowledged deletion.
    pendingListEdits = null;
    state.update(value => ({ ...value, deletingProjectIds: [...deletingProjects], isLoadingProjects: false,
      projects: value.projects.filter(project => !removed.has(project.meta.id)),
      openProjectIds: value.openProjectIds.filter(id => !removed.has(id)),
    }));
  }

  async function deleteProjects(ids: string[], afterClose: () => Promise<void>, beforeRestoreSelection: () => boolean) {
    const failures = new Map<string, string>();
    const failed = (id: string, error: unknown) => failures.set(id, errorMessage(error, "Could not delete project."));
    const active = get(state).selectedProjectId;
    const last = ids.length === 1 ? ids[0] : active && ids.includes(active) ? active : null;
    const inactive = [...new Set(ids)].filter(id => id !== last);
    // Inactive tabs have no mounted view. Commit them together before choosing the active tab's neighbor.
    if (inactive.length) {
      beginDeletion(inactive);
      const removed = new Set<string>();
      try {
        for (const id of inactive) {
          try { await backend.deleteProject(id); removed.add(id); }
          catch (error) { failed(id, error); }
        }
      } finally {
        finishDeletion(inactive, removed);
      }
    }
    let adjacentLoadFailed = false;
    if (last) {
      try { adjacentLoadFailed = !!(await deleteProject(last, afterClose, { beforeRestoreSelection }))?.adjacentLoadFailed; }
      catch (error) { failed(last, error); }
    }
    return { failures, adjacentLoadFailed };
  }

  async function deleteProject(
    projectId: string,
    afterClose: () => Promise<void> = async () => {},
    { selectAdjacent = true, beforeRestoreSelection = () => true }: {
      selectAdjacent?: boolean;
      beforeRestoreSelection?: () => boolean;
    } = {},
  ) {
    if (disposed) return;
    const before = get(state);
    const index = before.openProjectIds.indexOf(projectId);
    const wasSelected = before.selectedProjectId === projectId;
    const removed = new Set<string>();
    beginDeletion([projectId]);
    let canRestore: (() => boolean) | undefined;
    let adjacentLoadFailed = false;
    try {
      const closing = closeProject(projectId, selectAdjacent);
      canRestore = navigationGuard(beforeRestoreSelection);
      // closeProject has already removed this tab. A neighbor's failed read
      // must not prevent deleting the intended case; report it separately.
      try { await closing; }
      catch { adjacentLoadFailed = true; }
      // The app passes tick so the old ProjectView enqueues its final save.
      await afterClose();
      await backend.deleteProject(projectId);
      removed.add(projectId);
    } catch (error) {
      if (!disposed && index >= 0) {
        state.update((value) => {
          if (value.openProjectIds.includes(projectId)) return value;
          const openProjectIds = [...value.openProjectIds];
          openProjectIds.splice(Math.min(index, openProjectIds.length), 0, projectId);
          return { ...value, openProjectIds };
        });
        // A failed delete preserves its saved case. Restore focus only if this
        // operation still owns navigation; another selected tab stays selected.
        if (wasSelected && canRestore?.()) {
          try { await loadProjectDetail(projectId); }
          catch { /* Keep the original deletion error and the reopenable tab. */ }
        }
      }
      throw error;
    } finally {
      finishDeletion([projectId], removed);
    }
    return { adjacentLoadFailed };
  }

  /** The close caller has already flushed and prepared its active view.
   * Delete inactive CSVs first and never mount a neighboring case during exit.
   * A failed removal keeps that case and its tab available for an explicit retry.
   */
  async function cleanupTemporaryProjects(afterClose: () => Promise<void> = async () => {}) {
    const { selectedProjectId: active, projects } = get(state);
    const ids = [...pendingTemporaryDiscards, ...projects.filter(project => project.temporary).map(project => project.meta.id)]
      .sort((a, b) => Number(a === active) - Number(b === active));
    await afterClose();
    for (const id of ids) {
      await backend.deleteProject(id);
      pendingTemporaryDiscards.delete(id);
      const wasSelected = get(state).selectedProjectId === id;
      if (wasSelected) { claimNavigation(); reads.cancelAll(); }
      state.update(value => ({ ...value,
        projects: value.projects.filter(project => project.meta.id !== id),
        openProjectIds: value.openProjectIds.filter(projectId => projectId !== id),
        ...(value.selectedProjectId === id ? {
          selectedProjectId: null, projectDetail: null, isLoadingDetail: false, detailError: "", retrySavedView: false,
        } : {}) }));
      await afterClose();
    }
  }

  function patchActiveProject(projectId: string | undefined, patch: MetadataPatch, kinds?: LoadProjectResponse["column_kinds"]) {
    state.update((value) => {
      const detail = value.projectDetail;
      const id = value.selectedProjectId;
      if (!detail || !id || (projectId && projectId !== id)) return value;
      const project = patchSummary(detail.project, patch);
      if (pendingListEdits) pendingListEdits.set(id, { ...pendingListEdits.get(id), ...patch });
      return {
        ...value,
        projectDetail: { ...detail, project, column_kinds: kinds ?? detail.column_kinds },
        projects: value.projects.map(item => item.meta.id === id ? patchSummary(item, patch) : item),
      };
    });
  }

  function updateSummary(payload: { projectId?: string; flagged: number } | { projectId: string; description: string | null }) {
    patchActiveProject(payload.projectId, "flagged" in payload
      ? { flagged_records: payload.flagged } : { description: payload.description });
  }

  function dispose() {
    if (disposed) return;
    disposed = true;
    importRequestId = null;
    claimNavigation();
    pendingListEdits = null;
    reads.dispose();
    preview.dispose();
    columnReads.dispose();
    importProgress.set(null);
    state.update((value) => ({
      ...value, projects: [], openProjectIds: [], selectedProjectId: null,
      projectDetail: null, isLoadingProjects: false, deletingProjectIds: [], isLoadingDetail: false, detailError: "", retrySavedView: false,
      pendingFilePaths: [], pendingDelimiters: new Map(), pendingColumns: new Map(), pendingRestoreAnnotations: false,
      pendingImportOptions: defaultImportOptions(),
      creating: false, cancellingImport: false, importFailures: [],
    }));
  }

  function updateIocs(projectId: string, entries: readonly IocEntry[]) {
    state.update(value => value.projectDetail?.project.meta.id === projectId
      ? { ...value, projectDetail: { ...value.projectDetail, iocs: structuredClone([...entries]) } } : value);
  }

  async function saveDateTimeFormat(edit: DateTimeFormatEdit) {
    const generation = detailGeneration;
    const isCurrent = () => !disposed && generation === detailGeneration && get(state).selectedProjectId === edit.projectId;
    const { datetimeFormats, columnKinds } = await backend.saveDateTimeFormat(edit);
    if (!isCurrent()) return;
    let kinds = columnKinds;
    if (!kinds) {
      const detail = get(state).projectDetail;
      const inferred = detail?.inferred_column_kinds;
      if (inferred) {
        // Derive effective kinds from the profile baseline so clearing or adding
        // a format does not depend on a profile refresh.
        kinds = { ...inferred };
        for (const [columnId, format] of Object.entries(datetimeFormats ?? {})) {
          if (format && columnId in kinds) kinds[columnId] = "datetime";
        }
      } else {
        const currentKinds = detail?.column_kinds ?? {};
        if (edit.pattern !== null) {
          kinds = { ...currentKinds, [edit.columnId]: "datetime" };
        } else {
          try {
            kinds = await backend.loadColumnKinds(edit.projectId);
          } catch {
            // Only an explicit override hides the column's inferred kind.
            if (edit.expected !== null) {
              kinds = { ...currentKinds };
              delete kinds[edit.columnId];
            }
          }
          if (!isCurrent()) return;
        }
      }
    }
    patchActiveProject(edit.projectId, { datetime_formats: datetimeFormats ?? undefined }, kinds);
  }

  return {
    dispose, preview, importProgress: { subscribe: importProgress.subscribe },
    state: { subscribe: state.subscribe }, canCreateProject, loadProjects, updateIocs, saveDateTimeFormat,
    claimNavigation, navigationGuard, loadProjectDetail, selectProject, closeProject, refreshSelected, createProjects, cancelImport,
    deleteProject, deleteProjects, adoptTemporaryProject, discardTemporaryProject, cleanupTemporaryProjects,
    setPendingDescription, setPendingDelimiter, setPendingColumns, setPendingFiles, setPendingRestoreAnnotations, setPendingImportOptions,
    resetPending, updateSummary,
  };
}
