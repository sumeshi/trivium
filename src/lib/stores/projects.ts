import { derived, get, writable } from "svelte/store";
import { createOwnedRequests } from "../workspace/requests.ts";
import { errorMessage, isJobCancelled } from "../errors.ts";
import { visibleLabel } from "../ipcValues.ts";
import { logLabels } from "../utils/logLabels.ts";
import type { Backend, DateTimeFormatEdit } from "../backend";
import type { ImportOptions, IocEntry, LoadProjectResponse, ProjectListing, RecentProject } from "../types";
import { createImportPreview } from "../imports/importPreview.ts";
import {
  columnLayout, createColumnPool, defaultImportOptions, importFileName, isCsvSource,
  recheckedSelection, withImportColumns, type ImportColumns,
} from "../imports/importOptions.ts";

type MetadataPatch = Partial<Pick<RecentProject["meta"], "description" | "flagged_records">>;
type ListEdits = { patches: Map<string, MetadataPatch>; removed: Set<string> };
type OpenHashes = Map<string, RecentProject["meta"]>;

export type WorkspaceProject = RecentProject & { temporary?: true };

function dateTimeKinds(detail: LoadProjectResponse, formats: LoadProjectResponse["project"]["meta"]["datetime_formats"]) {
  const kinds = { ...detail.column_kinds, ...detail.inferred_column_kinds };
  const inferred: LoadProjectResponse["column_kinds"] = {};
  for (const id of Object.keys(formats ?? {})) {
    if (kinds[id] && kinds[id] !== "datetime") {
      inferred[id] = kinds[id];
      kinds[id] = "datetime";
    }
  }
  return { column_kinds: kinds, inferred_column_kinds: inferred };
}

function patchSummary<T extends RecentProject>(project: T, patch?: MetadataPatch): T {
  if (!patch || (Object.keys(patch) as (keyof MetadataPatch)[]).every(key => project.meta[key] === patch[key])) return project;
  return { ...project, meta: { ...project.meta, ...patch } };
}

function withListedDescription(value: ProjectsState): ProjectsState {
  const detail = value.projectDetail;
  if (!detail) return value;
  const listed = value.projects.find(item => item.meta.id === detail.project.meta.id);
  if (!listed || listed.temporary) return value;
  const project = patchSummary(detail.project, { description: listed.meta.description });
  return project === detail.project ? value : { ...value, projectDetail: { ...detail, project } };
}

function remainingWarnings(warnings: ProjectListing["warnings"], removed: ReadonlySet<string>) {
  return warnings.filter(({ project_id }) => project_id === null || !removed.has(project_id));
}

export interface ProjectsState {
  projects: WorkspaceProject[];
  openProjectIds: string[];
  selectedProjectId: string | null;
  projectDetail: LoadProjectResponse | null;
  isLoadingProjects: boolean;
  deletingProjectIds: ReadonlySet<string>;
  projectWarnings: ProjectListing["warnings"];
  isLoadingDetail: boolean;
  detailError: string;
  /** An explicit reload checks the saved view when the tab has no pending edits. */
  reloadView: boolean;
  creating: boolean;
  cancellingImport: boolean;
  projectsLoaded: boolean;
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
  imported: RecentProject[];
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

function importDraft(pendingFilePaths: string[] = [], pendingDelimiters = new Map<string, string>()) {
  return {
    pendingFilePaths, pendingDelimiters, pendingColumns: new Map<string, ImportColumns>(),
    pendingImportOptions: defaultImportOptions(), pendingRestoreAnnotations: false, importFailures: [],
  };
}

function initialProjectsState(): ProjectsState {
  return {
    projects: [], openProjectIds: [], selectedProjectId: null, projectDetail: null,
    deletingProjectIds: new Set(), projectWarnings: [], detailError: "", reloadView: false,
    isLoadingProjects: false, isLoadingDetail: false, projectsLoaded: false,
    creating: false, cancellingImport: false, ...importDraft(),
  };
}

export type NavigationMode = "automatic" | "explicit";

interface ProjectNavigation {
  canNavigate?: (mode: NavigationMode) => boolean;
  confirmDuplicate?: (name: string, existing: string) => Promise<boolean>;
  hasDraft?: (id: string) => boolean;
  beforeLeave?: () => void;
}

type TabUpdate = Partial<Pick<ProjectsState, "projects" | "openProjectIds" | "projectWarnings" | "projectsLoaded" | "isLoadingProjects" | "reloadView">>;

export function createProjectController(backend: Backend, {
  canNavigate = () => true, confirmDuplicate, hasDraft = () => false, beforeLeave,
}: ProjectNavigation = {}) {
  // Only the active detail is retained; inactive tabs have IDs and UI snapshots.
  let disposed = false;
  const reads = createOwnedRequests();
  const preview = createImportPreview(backend);
  const columnReads = createOwnedRequests();
  let detailRead: Promise<boolean>;
  let navigationRevision = 0;
  function claimNavigation() { navigationRevision += 1; }

  function navigationGuard(allowed = () => canNavigate("automatic")) {
    const revision = navigationRevision;
    return () => !disposed && revision === navigationRevision && allowed();
  }

  let listGeneration = 0;
  let activeListing = 0;
  let pendingListEdits: ListEdits | null = null;
  let importRequestId: string | null = null;
  let refreshDuringImport: (() => void) | null = null;
  const pendingDescription = writable("");
  const importProgress = writable<{ index: number; total: number; fileName: string } | null>(null);
  const state = writable(initialProjectsState());
  // Svelte republishes objects even when an unrelated import setting changes.
  function collection<K extends "projects" | "openProjectIds" | "deletingProjectIds">(key: K) {
    let previous: ProjectsState[K];
    return derived<typeof state, ProjectsState[K]>(state, (value, set) => {
      if (previous === value[key]) return;
      const last = previous;
      previous = value[key];
      if (key === "openProjectIds" && Array.isArray(last) && last.length === value.openProjectIds.length
        && value.openProjectIds.every((id, index) => id === last[index])) return;
      set(previous);
    });
  }

  const importBlocker = derived([state, preview.match], ([$state, match]) => {
    if (!$state.pendingFilePaths.length) return "Select a CSV, JSON, JSONL, or NDJSON file first.";
    if ($state.creating) return "Files are already being imported.";
    if (match?.checking) return "Wait for the column check to finish.";
    for (const { sources, excluded, check } of $state.pendingColumns.values()) {
      if (check || excluded.length >= sources.length) return "Select at least one column in each file.";
    }
    return "";
  });
  const canCreateProject = derived(importBlocker, message => !message);

  function setPendingDelimiter(path: string, delimiter: string) {
    const current = get(state);
    if (!isCsvSource(path) || !current.pendingFilePaths.includes(path)) return;
    if (delimiter === (current.pendingDelimiters.get(path) ?? "")) return;
    const delimiters = new Map(current.pendingDelimiters).set(path, delimiter);
    setPendingImportOptions(current.pendingImportOptions, current.pendingRestoreAnnotations, delimiters);
  }

  function applyMatchingColumns() {
    const { creating, pendingFilePaths, pendingDelimiters } = get(state);
    if (!creating) return preview.matchingFiles(pendingFilePaths, pendingDelimiters, updateColumns);
  }

  function setPendingColumns(paths: readonly string[], selection: ImportColumns) {
    preview.cancelMatching();
    updateColumns(paths, selection);
  }

  function updateColumns(paths: readonly string[], selection: ImportColumns) {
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
    preview.cancelMatching();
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
      ...value, ...importDraft(pendingFilePaths, retainFiles(value.pendingDelimiters, pendingFilePaths)),
    }));
  }

  function resetPending() {
    pendingDescription.set("");
    setPendingFiles([]);
  }

  async function loadProjects(force = false) {
    if (disposed) return;
    if (get(state).projectsLoaded && !force) return;
    refreshDuringImport?.();
    const edits = { patches: new Map<string, MetadataPatch>(), removed: new Set<string>() };
    listGeneration++;
    pendingListEdits = edits;
    state.update((value) => ({ ...value, isLoadingProjects: true, projectWarnings: [] }));
    let replacement: Promise<boolean> | undefined;
    try {
      const listing = await backend.listProjects();
      if (pendingListEdits !== edits) return;
      replacement = applyListing(listing, edits);
    } catch (error) {
      if (pendingListEdits !== edits) return;
      state.update((value) => ({ ...value, isLoadingProjects: false,
        projectWarnings: [{ project_id: null, message: errorMessage(error, "Could not load saved projects.") }] }));
      throw error;
    } finally {
      if (pendingListEdits === edits) pendingListEdits = null;
    }
    if (replacement) await replacement;
  }

  function applyListing(listing: ProjectListing, edits: ListEdits) {
    const current = get(state);
    // During a batch, a directory scan can see a project before its import reply arrives.
    const known = refreshDuringImport && new Set(current.projects.map(project => project.meta.id));
    const projectWarnings = remainingWarnings(listing.warnings, edits.removed);
    const retained = new Set(projectWarnings.map(warning => warning.project_id));
    const temporary = current.projects.filter(project => project.temporary);
    const temporaryIds = new Set(temporary.map(project => project.meta.id));
    // Keep edits committed after this read started without discarding other discoveries.
    const projects = [
      ...listing.projects.filter(({ meta }) => !temporaryIds.has(meta.id) && !edits.removed.has(meta.id) && (!known || known.has(meta.id)))
        .map(project => patchSummary(project, edits.patches.get(project.meta.id))),
      ...temporary,
    ];
    const discovered = new Set(projects.map(project => project.meta.id));
    const listedActive = current.selectedProjectId !== null && discovered.has(current.selectedProjectId)
      && !temporaryIds.has(current.selectedProjectId);
    if (listedActive) activeListing = listGeneration;
    // A draft may have been started while Recent was reading the directory.
    for (const id of current.openProjectIds) {
      if (!discovered.has(id) && (hasDraft(id) || (id === current.selectedProjectId && !canNavigate("automatic")))) {
        retained.add(id);
      }
    }
    current.projects.forEach((project, index) => {
      if ((current.deletingProjectIds.has(project.meta.id) || retained.has(project.meta.id)) && !discovered.has(project.meta.id)) {
        projects.splice(Math.min(index, projects.length), 0, project);
        discovered.add(project.meta.id);
      }
    });
    const openProjectIds = current.openProjectIds.filter(id => discovered.has(id));
    const update = { projects, openProjectIds, projectsLoaded: true, isLoadingProjects: false, projectWarnings };
    if (current.selectedProjectId !== null && !discovered.has(current.selectedProjectId)) {
      return transition(openProjectIds[0] ?? null, update).ready;
    }
    const next = { ...current, ...update };
    state.set(listedActive ? withListedDescription(next) : next);
  }

  function transition(projectId: string | null, update: TabUpdate = {}) {
    if (disposed) return { ready: Promise.resolve(false), current: () => false };
    const previous = get(state);
    if (previous.projectDetail) beforeLeave?.();
    claimNavigation();
    const current = navigationGuard(() => true);
    const next = { ...previous, reloadView: false, ...update, selectedProjectId: projectId,
      projectDetail: null, isLoadingDetail: projectId !== null, detailError: "" };
    if (projectId !== null && !next.openProjectIds.includes(projectId)) {
      next.openProjectIds = [...next.openProjectIds, projectId];
    }
    if (projectId === null) reads.cancelAll();
    // Subscribers may immediately reselect the tab and must join this read.
    const ready = projectId === null ? Promise.resolve(false) : readDetail(projectId);
    detailRead = ready;
    state.set(next);
    return { ready, current };
  }

  function readDetail(projectId: string): Promise<boolean> {
    const generation = listGeneration;
    const isCurrent = (): boolean => !disposed && detailRead === read && get(state).selectedProjectId === projectId;
    const read: Promise<boolean> = reads.runUntilCancelled("detail", backend, requestId => backend.loadProject(projectId, requestId))
      .then(loaded => {
        if (!loaded || !isCurrent()) return false;
        const next = { ...get(state), projectDetail: loaded, isLoadingDetail: false, detailError: "" };
        state.set(generation < activeListing
          ? withListedDescription(next)
          : withSummary(next, projectId, { description: loaded.project.meta.description }, generation));
        return true;
      }, error => {
        if (!isCurrent()) return false;
        state.update(value => ({ ...value, projectDetail: null, isLoadingDetail: false,
          detailError: errorMessage(error, "Could not open the saved project.") }));
        throw error;
      });
    return read;
  }

  function rememberHash(hashes: OpenHashes, { meta }: RecentProject) {
    const hash = meta.source_sha256;
    if (hash) hashes.set(hash, meta);
  }

  function openHashes(current: ProjectsState, open = new Set(current.openProjectIds)) {
    const hashes: OpenHashes = new Map();
    for (const project of current.projects) {
      const { id } = project.meta;
      if (open.has(id) && !project.temporary) rememberHash(hashes, project);
    }
    return hashes;
  }

  function duplicatePrompt(hashes: OpenHashes, { meta }: RecentProject) {
    const hash = meta.source_sha256;
    const match = hash && hashes.get(hash);
    if (!match || !confirmDuplicate) return;
    const name = meta.source_file_name || meta.name;
    const existing = match.source_file_name || match.name;
    if (visibleLabel(name) !== visibleLabel(existing)) return confirmDuplicate(name, existing);
    const incoming = { id: meta.id, name: meta.source_path || name };
    const open = { id: match.id, name: match.source_path || existing };
    const labels = logLabels([incoming, open]);
    return confirmDuplicate(labels.get(meta.id) ?? incoming.name, labels.get(match.id) ?? open.name);
  }

  /** Only the first accepted tab needs a detail read. */
  async function selectProject(selection: string | readonly string[], onActivate?: () => void): Promise<boolean> {
    const activate = (id: string, update?: TabUpdate) => {
      const current = get(state);
      const same = current.selectedProjectId === id;
      let ready: boolean | Promise<boolean>;
      if (same && (current.projectDetail || current.isLoadingDetail)) {
        // The original caller reports any failure.
        ready = current.projectDetail !== null || detailRead.catch(() => false);
        if (update) state.set({ ...current, ...update });
      } else {
        ready = transition(id, { ...update, reloadView: same && current.reloadView }).ready;
      }
      // Capture follow-up navigation after duplicate confirmation and the tab's own claim.
      onActivate?.();
      return ready;
    };
    // The user's choice takes precedence even while duplicate confirmation is open.
    claimNavigation();
    const canContinue = navigationGuard(() => canNavigate("explicit"));
    const current = get(state);
    if (typeof selection === "string") {
      if (current.deletingProjectIds.has(selection)) throw new Error("This project is being deleted. Wait for it to finish.");
      if (current.openProjectIds.includes(selection) || !current.projects.some(item => item.meta.id === selection)) {
        return activate(selection);
      }
    }
    const ids = typeof selection === "string" ? [selection] : selection;
    const projects = new Map(current.projects.map(project => [project.meta.id, project]));
    const open = new Set(current.openProjectIds);
    const hashes = openHashes(current, open);
    const accepted: string[] = [];
    let deleting = current.deletingProjectIds;
    for (const id of new Set(ids)) {
      const project = projects.get(id);
      if (!project || project.temporary || deleting.has(id)) continue;
      if (!open.has(id)) {
        const prompt = duplicatePrompt(hashes, project);
        if (prompt) {
          const proceed = await prompt;
          if (!canContinue()) return false;
          deleting = get(state).deletingProjectIds;
          if (!proceed) continue;
        }
        rememberHash(hashes, project);
      }
      accepted.push(id);
    }
    const latest = get(state);
    const existing = latest.projects === current.projects ? projects : new Set(latest.projects.map(project => project.meta.id));
    const targets = accepted.filter(id => existing.has(id) && !latest.deletingProjectIds.has(id));
    if (!targets.length) return false;
    return activate(targets[0], targets.length > 1
      ? { openProjectIds: [...new Set([...latest.openProjectIds, ...targets])] } : undefined);
  }

  /** A generated CSV is already imported; opening it needs no second import. */
  async function adoptTemporaryProject(summary: RecentProject, activate = true) {
    const id = summary.meta.id;
    if (disposed) { await backend.deleteProject(id); return; }
    const snapshot = { meta: { ...summary.meta }, temporary: true as const };
    state.update(value => ({ ...value, projects: [snapshot, ...value.projects.filter(project => project.meta.id !== id)],
      openProjectIds: value.openProjectIds.includes(id) ? value.openProjectIds : [...value.openProjectIds, id] }));
    if (activate) await selectProject(id);
  }

  /** Closing a tab only changes this workspace; it never deletes a project. */
  function detachProjects(targets: readonly string[], selectAdjacent: boolean) {
    const ids = new Set(targets);
    const current = get(state);
    const openProjectIds = current.openProjectIds.filter(id => !ids.has(id));
    if (openProjectIds.length === current.openProjectIds.length) return;
    if (!current.selectedProjectId || !ids.has(current.selectedProjectId)) {
      state.set({ ...current, openProjectIds });
      return;
    }
    const index = current.openProjectIds.indexOf(current.selectedProjectId);
    const nextId = selectAdjacent ? openProjectIds[Math.min(index, openProjectIds.length - 1)] ?? null : null;
    return transition(nextId, { openProjectIds });
  }

  async function closeProjects(ids: readonly string[], selectAdjacent = ids.length === 1) {
    await detachProjects(ids, selectAdjacent)?.ready;
  }

  async function refreshSelected() {
    const projectId = get(state).selectedProjectId;
    if (projectId && !await transition(projectId, { reloadView: true }).ready) return;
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
    const blocker = get(importBlocker);
    if (blocker) throw new Error(blocker);
    const current = get(state);
    const description = get(pendingDescription) || null;
    const canActivate = navigationGuard();
    let indexedTabs = current.openProjectIds;
    let hashes = openHashes(current);
    let lastOpened: string | undefined;
    const paths = [...current.pendingFilePaths];
    const importOptions = { ...current.pendingImportOptions };
    const result: ProjectImportResult = { imported: [], failures: [], cancelled: false };
    const tabs = new Map<string, RecentProject>();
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
            path, requestId, description,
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
          try { await transition(lastOpened).ready; }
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
    const current = get(state);
    if (ids.some(id => current.deletingProjectIds.has(id))) throw new Error("This project is already being deleted.");
    state.set({ ...current, deletingProjectIds: new Set([...current.deletingProjectIds, ...ids]) });
  }

  function finishDeletion(ids: readonly string[], removed: Set<string>) {
    if (disposed) return;
    const deletingProjectIds = new Set(get(state).deletingProjectIds);
    for (const id of ids) deletingProjectIds.delete(id);
    // A delayed discovery must not restore an acknowledged deletion.
    for (const id of removed) pendingListEdits?.removed.add(id);
    state.update(value => ({ ...value, deletingProjectIds,
      projectWarnings: remainingWarnings(value.projectWarnings, removed),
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
    const removed = new Set<string>();
    beginDeletion([projectId]);
    let canRestore: (() => boolean) | undefined;
    let adjacentLoadFailed = false;
    try {
      const closing = detachProjects([projectId], selectAdjacent);
      canRestore = closing?.current;
      // Only a neighbor's read can fail after the target was detached.
      try { await closing?.ready; }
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
        if (canRestore?.() && beforeRestoreSelection()) {
          try { await transition(projectId).ready; }
          catch { /* Keep the original deletion error and the reopenable tab. */ }
        }
      }
      throw error;
    } finally {
      finishDeletion([projectId], removed);
    }
    return { adjacentLoadFailed };
  }

  // A page may finish after a newer Recent scan.
  function beginSummary(projectId: string) {
    const generation = listGeneration;
    const owner = detailRead;
    return (flagged: number) => {
      if (generation === listGeneration && owner === detailRead && get(state).selectedProjectId === projectId) {
        updateFlagCount(projectId, flagged);
      }
    };
  }

  function updateFlagCount(projectId: string, flagged: number) {
    updateSummary(projectId, { flagged_records: flagged });
  }

  async function saveDescription(projectId: string, expected: string | null, description: string | null) {
    const generation = activeListing;
    await backend.saveProjectDescription(projectId, expected, description);
    if (disposed) return;
    const listed = generation !== activeListing;
    if (listed && get(state).projectDetail?.project.meta.description !== expected) return;
    updateSummary(projectId, { description });
    // An overlapping scan may have read either side of the commit.
    if (listed || pendingListEdits) {
      void loadProjects(true).catch(() => { /* Recent reports read failures. */ });
    }
  }

  function updateSummary(projectId: string, patch: MetadataPatch) {
    const value = get(state);
    const next = withSummary(value, projectId, patch, listGeneration);
    if (next !== value) state.set(next);
  }

  function withSummary(value: ProjectsState, id: string, patch: MetadataPatch, generation: number) {
    // Even an unchanged value may supersede an older listing still in flight.
    const patches = generation === listGeneration ? pendingListEdits?.patches : undefined;
    patches?.set(id, { ...patches.get(id), ...patch });
    let { projectDetail } = value;
    if (projectDetail?.project.meta.id === id) {
      const project = patchSummary(projectDetail.project, patch);
      if (project !== projectDetail.project) projectDetail = { ...projectDetail, project };
    }
    const listed = value.projects.find(item => item.meta.id === id);
    const updated = listed && patchSummary(listed, patch);
    if (projectDetail === value.projectDetail && updated === listed) return value;
    return {
      ...value, projectDetail,
      projects: updated && updated !== listed ? value.projects.map(item => item === listed ? updated : item) : value.projects,
    };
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
    pendingDescription.set("");
    state.set(initialProjectsState());
  }

  function updateIocs(projectId: string, entries: readonly IocEntry[]) {
    state.update(value => value.projectDetail?.project.meta.id === projectId
      ? { ...value, projectDetail: { ...value.projectDetail, iocs: structuredClone([...entries]), ioc_error: undefined } } : value);
  }

  async function saveDateTimeFormat(edit: DateTimeFormatEdit) {
    const read = detailRead;
    const { datetimeFormats } = await backend.saveDateTimeFormat(edit);
    if (disposed || read !== detailRead) return;
    const detail = get(state).projectDetail;
    if (detail?.project.meta.id !== edit.projectId) return;
    const formats = datetimeFormats ?? undefined;
    const meta = { ...detail.project.meta, datetime_formats: formats };
    state.update(value => ({ ...value, projectDetail: {
      ...detail, project: { meta }, ...dateTimeKinds(detail, formats),
    } }));
  }

  return {
    dispose, preview, importProgress: { subscribe: importProgress.subscribe },
    projects: collection("projects"), openProjectIds: collection("openProjectIds"), deletingProjectIds: collection("deletingProjectIds"),
    state: { subscribe: state.subscribe }, canCreateProject, loadProjects, updateIocs, saveDateTimeFormat,
    claimNavigation, navigationGuard, selectProject, closeProjects, refreshSelected, createProjects, cancelImport,
    deleteProject, deleteProjects, adoptTemporaryProject,
    pendingDescription, setPendingDelimiter, setPendingColumns, applyMatchingColumns, setPendingFiles, setPendingRestoreAnnotations, setPendingImportOptions,
    resetPending, beginSummary, updateFlagCount, saveDescription,
  };
}
