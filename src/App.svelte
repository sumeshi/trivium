<script lang="ts">
  import { onDestroy, onMount, tick } from 'svelte';
  import { get } from 'svelte/store';
  import { createCompositionGuard, isWorkspaceHistoryShortcut } from './lib/utils/keyboard';
  import { invoke } from '@tauri-apps/api/core';
  import { listen } from '@tauri-apps/api/event';
  import { getCurrentWebview } from '@tauri-apps/api/webview';
  import type { UnlistenFn } from '@tauri-apps/api/event';
  import { confirm } from '@tauri-apps/plugin-dialog';
  import { createBulkEditor } from './lib/annotations/bulkAnnotation';
  import { annotationVersions } from './lib/annotations/annotationVersions';
  import { createBackend } from './lib/backend';
  import { listenToJobEvents } from './lib/jobEvents';
  import type { Backend } from './lib/backend';
  import Sidebar from './lib/components/app/Sidebar.svelte';
  import Header from './lib/components/app/Header.svelte';
  import ProjectView from './lib/components/ProjectView.svelte';
  import ProjectTabs from './lib/components/app/ProjectTabs.svelte';
  import Toast from './lib/components/app/Toast.svelte';
  import ExtractionProgress from './lib/components/app/ExtractionProgress.svelte';
  import CloseDialog from './lib/components/app/CloseDialog.svelte';
  import DeleteProjectDialog from './lib/components/app/DeleteProjectDialog.svelte';
  import FileDropOverlay from './lib/components/app/FileDropOverlay.svelte';
  import { initWallpaper } from './lib/appearance/appearance';
  import { createResultTabs } from './lib/workspace/resultTabs';
  import { createProjectExports } from './lib/exports/exportFlow';
  import { createFileDrop } from './lib/imports/fileDrop';
  import { chooseImportFiles, forgetImportFile } from './lib/utils/filePicker';
  import type { FileDropEvent } from './lib/imports/fileDrop';
  import { createAppClose, installAppCloseListener } from './lib/workspace/appClose';
  import { acceptSave, flushAllSaves, reopenSaveAdmission, sealSaveAdmission } from './lib/workspace/saveDrain';
  import { clearToasts, queueSaveError, queueToast, showToast, takePendingCloseWarnings } from './lib/utils/toast';
  import { initTheme } from './lib/appearance/theme';
  import { initTableTextSize } from './lib/appearance/tableTextSize';
  import { isSourceLog } from './lib/analysis/logs';
  import { logLabels } from './lib/utils/logLabels';
  import { createProjectController, type NavigationMode } from './lib/stores/projects';
  import { formatCount } from './lib/utils/formatCount';
  import { errorMessage } from './lib/errors';
  import { copyWorkspaceSession, saveWorkspaceView, tabViewSaves } from './lib/workspace/session';
  import type { ViewSaveNotice, WorkspaceSession } from './lib/workspace/session';

  // The window's native close guard is installed before any editable UI opens.
  sealSaveAdmission();
  const backend: Backend = createBackend();
  const bulkEditors = new Map<string, ReturnType<typeof createBulkEditor>>();
  function bulkEdit(id: string) {
    const editor = bulkEditors.get(id);
    return editor && get(editor);
  }
  const projectController = createProjectController(backend, mode => !tabCloseBusy && canLeaveView(mode), (name, existing) =>
    confirm(`“${name}” has the same SHA-256 as “${existing}”. Open it in a separate tab?

The project stays in Recent either way.`,
      { title: 'Matching log', okLabel: 'Open anyway', cancelLabel: 'Keep closed' }),
    id => !!bulkEdit(id)?.draft);
  const projectState = projectController.state;
  const { canCreateProject, importProgress } = projectController;
  const projectExports = createProjectExports(backend, queueToast, showToast);
  const pendingExports = projectExports.pending;
  let stopExtractJobs: UnlistenFn | undefined;
  onDestroy(() => {
    appDestroyed = true;
    stopCloseListener?.();
    stopFileDropListener?.();
    stopExtractJobs?.();
    extractions.dispose();
    cancelAnalysisTab();
    fileDrop.dispose();
    close.dispose();
    projectController.dispose();
    sessions.clear();
    bulkEditors.clear();
    clearToasts();
  });

  let sidebarOpen = true;
  type SidebarAction = 'drop' | 'import' | 'open';
  let sidebarOwner: { action?: SidebarAction } = {};
  const claimSidebar = (action?: SidebarAction) => (sidebarOwner = { action });
  function beginNavigation(action: 'import' | 'open') {
    const owner = claimSidebar(action);
    return sidebarOpen ? owner : null;
  }
  let sidebar: Sidebar | null = null;
  let deleteErrors = new Map<string, string>();
  let deleteCandidates: { id: string; name: string }[] | null = null;
  let header: Header | null = null;
  let projectTabs: ProjectTabs | null = null;
  let retryProjectButton: HTMLButtonElement | null = null;
  let activeView: ProjectView | null = null;
  let closeReady = false;
  let closeListenerError = '';
  let stopCloseListener: UnlistenFn | undefined;
  let stopFileDropListener: UnlistenFn | undefined;
  let startingCloseListener = false;
  let tabCloseBusy = false;
  let tabSaveCheck: { targets: Set<string>; warnings: string[] } | null = null;
  let appDestroyed = false;
  let initializedApp = false;
  const close = createAppClose({
    unsavedDraft: () => unsavedDraftMessage(true),
    notifyDraft: (message) => {
      showToast(message, 'error');
      void tick().then(() => {
        if (header?.unsavedDraftMessage()) header.focusUnsavedDraft();
        else activeView?.focusUnsavedDraft();
      });
    },
    freeze: () => {
      takePendingCloseWarnings().forEach(close.requireConfirmation);
      extractions.cancel();
      cancelAnalysisTab();
      activeView?.pauseForClose();
    },
    drain: flushAllSaves,
    flushActive: async () => {
      await tick();
      const draft = unsavedDraftMessage();
      if (draft) throw new Error(draft);
      const active = activeViewForSave();
      const activeId = active ? $projectState.selectedProjectId : null;
      await active?.flushForClose();
      await retryRetainedViews(activeId);
    },
    seal: sealSaveAdmission,
    finish: () => invoke<void>('finish_app_close'),
    cancelNative: (acknowledgeFailures) => invoke<void>('cancel_app_close', { acknowledgeFailures }),
    resume: reopenSaveAdmission,
  });
  const closeState = close.state;
  $: closing = $closeState.phase !== 'idle';
  $: workspaceBlocked = !closeReady || closing || tabCloseBusy || Boolean(deleteCandidates);
  const editsBlocked = () => !closeReady || close.isBlocked() || tabCloseBusy;
  const closeSidebar = (owner = sidebarOwner) => {
    if (!sidebarOpen || owner !== sidebarOwner) return;
    sidebarOpen = false;
    const closed = claimSidebar();
    void tick().then(() => {
      if (sidebarOwner === closed && !sidebarOpen && !workspaceBlocked) header?.focusProjectMenu();
    });
  };
  let importSelectionRevision = 0;
  const forgetUnusedFiles = (paths: readonly string[], keep: readonly string[]) => {
    const retained = new Set(keep);
    for (const path of paths) {
      if (!retained.has(path)) void forgetImportFile('data', path);
    }
  };
  const selectImportFiles = (paths: string[]) => {
    importSelectionRevision++;
    forgetUnusedFiles(get(projectState).pendingFilePaths, paths);
    projectController.setPendingFiles(paths);
  };
  const hasOpenDialog = () => document.querySelector('dialog:modal, [aria-modal="true"]:not(.workspace-drawer)') !== null;
  const fileDrop = createFileDrop({
    resolve: (batch, accept, retain) => {
      if (accept) claimSidebar('drop');
      return invoke<boolean>('resolve_file_drop', { batch, accept, retain }).catch(() => {
        if (accept && !appDestroyed) showToast('Could not access dropped files.', 'error');
        return false;
      });
    },
    blocked: () => !closeReady ? 'Wait for the app to be ready.'
      : close.isBlocked() ? 'Finish the close request before adding files.'
      : tabCloseBusy ? 'Wait for tabs to close before adding files.'
      : $projectState.creating ? 'An import is already running.'
      : hasOpenDialog() ? 'Close the dialog before adding files.' : null,
    select: (paths) => {
      selectImportFiles(paths);
      const owner = sidebarOwner;
      if (owner.action !== 'drop') return;
      sidebarOpen = true;
      void tick().then(() => {
        if (sidebarOpen && owner === sidebarOwner && !workspaceBlocked) {
          document.querySelector<HTMLElement>('.workspace-drawer [aria-label="CSV delimiter"], .workspace-drawer .button.primary')?.focus();
        }
      });
    },
    notify: message => showToast(message, 'error'),
  });
  const fileDropState = fileDrop.state;
  const pendingDrop = fileDrop.pending;
  const composition = createCompositionGuard();
  const handleWindowKeydown = (event: KeyboardEvent) => {
    claimWorkspace();
    // Native search fields and dialogs also act on Escape during conversion.
    if (event.key === 'Escape' && composition.blocksShortcut(event)) {
      event.preventDefault();
      event.stopImmediatePropagation();
      return;
    }
    // A base-select picker dispatches keys from its focused option.
    if (event.target instanceof HTMLOptionElement) {
      event.stopImmediatePropagation();
      return;
    }
    if (event.key === 'Escape') fileDrop.clear();
    if (sidebarOpen && !workspaceBlocked && sidebar?.handleKeyboard(event)) return;
    if (isWorkspaceHistoryShortcut(event) && (tabCloseBusy || sidebarOpen || hasOpenDialog())) {
      // Global history shortcuts can otherwise bypass the inert workspace.
      event.preventDefault();
      event.stopImmediatePropagation();
    }
  };
  $: if (closing) fileDrop.clear();
  $: if (closing) deleteCandidates = null;

  const sessions = new Map<string, WorkspaceSession>();
  function bulkEditorFor(id: string) {
    let editor = bulkEditors.get(id);
    if (!editor) {
      editor = createBulkEditor();
      bulkEditors.set(id, editor);
    }
    return editor;
  }
  $: failedEditor = $projectState.detailError && $projectState.selectedProjectId
    ? bulkEditors.get($projectState.selectedProjectId) : undefined;
  $: activeTemporary = $projectState.selectedProjectId !== null && !!projectsById.get($projectState.selectedProjectId)?.temporary;
  $: projectsById = new Map($projectState.projects.map(project => [project.meta.id, project]));
  $: recentProjects = sidebarOpen
    ? $projectState.projects.filter(isSourceLog) : [];
  $: recentLabels = logLabels(recentProjects.map(project => project.meta));
  $: openProjects = $projectState.openProjectIds.flatMap((id) => {
    const project = projectsById.get(id);
    return project ? [project] : [];
  });
  $: retainedTabs = new Set([...$projectState.openProjectIds, ...$projectState.deletingProjectIds]);
  $: tabLabels = logLabels([
    ...openProjects.map(({ meta }) => ({ id: meta.id, name: meta.source_file_name || meta.name })),
    ...$pendingExports.filter(task => !retainedTabs.has(task.projectId))
      .map(task => ({ id: task.projectId, name: task.sourceName })),
  ]);
  $: for (const tabs of [sessions, bulkEditors]) {
    for (const id of tabs.keys()) if (!retainedTabs.has(id)) tabs.delete(id);
  }

  function tabName(id: string) {
    const meta = projectsById.get(id)?.meta;
    return tabLabels.get(id) || meta?.source_file_name || meta?.name || id;
  }

  function bulkDraftMessage(ids: readonly string[], canWait = false) {
    for (const id of ids) {
      const edit = bulkEdit(id);
      if (!edit?.draft || (edit.busy && canWait)) continue;
      const name = tabName(id);
      return edit.busy ? 'Wait for the bulk edit in ' + name + ' to finish.'
        : 'Apply or discard the bulk edit in ' + name + ' before closing.';
    }
    return null;
  }

  function unsavedDraftMessage(canWait = false) {
    return header?.unsavedDraftMessage() ?? activeView?.unsavedDraftMessage()
      ?? bulkDraftMessage($projectState.openProjectIds, canWait);
  }

  const retainSession = (session: WorkspaceSession) => {
    if (retainedTabs.has(session.projectId)) {
      const snapshot = copyWorkspaceSession(session);
      sessions.set(session.projectId, snapshot);
      return snapshot;
    }
  };

  const retainUnmountedSession = (session: WorkspaceSession, saving?: Promise<void>) => {
    const snapshot = retainSession(session);
    if (snapshot && saving) tabViewSaves.set(snapshot, saving);
    void saving?.catch(() => {});
  };

  const viewSaveMessage = (message: string, projectId: string) =>
    `Could not save view settings for ${tabName(projectId)}. ${message}`;

  const notifyViewSave: ViewSaveNotice = (message, projectId, kind) => {
    if (appDestroyed) return;
    const warning = kind === 'conflict'
      ? `View settings for ${tabName(projectId)} changed elsewhere. Closing will discard local view changes. Reload the project to resume saving.`
      : undefined;
    if (warning && tabSaveCheck?.targets.has(projectId)) {
      tabSaveCheck.warnings.push(warning);
      return;
    }
    if (warning && close.requireConfirmation(warning)) return;
    queueSaveError(viewSaveMessage(message, projectId), warning ? { projectId, message: warning } : undefined);
  };

  const captureActive = () => {
    const session = activeView?.snapshotSession();
    if (session) retainSession(session);
  };

  const handleNotify = (event: CustomEvent<{ message: string; tone: 'success' | 'error' }>) => {
    showToast(event.detail.message, event.detail.tone);
  };

  function canLeaveView(mode: NavigationMode) {
    return header?.canAutoNavigate() !== false && activeView?.canAutoNavigate(mode === 'automatic') !== false;
  }
  const { extractions, pendingAnalysisTab, cancelAnalysisTab, startExtraction, startGroupResults, startNearbyResults, openLogResults } =
    createResultTabs(backend, projectController, {
      editsBlocked,
      closing: () => appDestroyed || !closeReady || close.isBlocked(),
      canActivate: () => !$projectState.creating && !$projectState.isLoadingDetail
        && !tabCloseBusy && !activeView?.unsavedDraftMessage() && canLeaveView('automatic'),
      captureActive,
      readProject: (read, fallback) => readProject(read, fallback),
    });
  const extractState = extractions.state;
  $: analysisBusy = $pendingAnalysisTab !== null;
  // Capture before the initiating action starts its job. Later input keeps the current view.
  function claimWorkspace() {
    if (sidebarOpen && sidebarOwner.action === 'open') claimSidebar();
    if ($pendingAnalysisTab || (!sidebarOpen && !tabCloseBusy)) projectController.claimNavigation();
  }
  function claimRecent() {
    if (sidebarOwner.action !== 'import' && sidebarOwner.action !== 'drop') return;
    claimSidebar();
    projectController.claimNavigation();
  }
  const canLeaveProject = () => {
    const message = activeView?.unsavedDraftMessage();
    if (!message && !tabCloseBusy && canLeaveView('explicit')) return true;
    showToast(message ?? 'Wait for the current edit to finish.', 'error');
    activeView?.focusUnsavedDraft();
    return false;
  };

  function canRetireTabs(ids: readonly string[]) {
    const active = $projectState.selectedProjectId;
    if (active && ids.includes(active) && !canLeaveProject()) return false;
    const message = bulkDraftMessage(ids);
    if (!message) return true;
    showToast(message, 'error');
    if (active && ids.includes(active)) activeView?.focusUnsavedDraft();
    return false;
  }

  const pickCsv = async () => {
    if (editsBlocked()) return;
    const owner = claimSidebar();
    try {
      const selected = await chooseImportFiles();
      const paths = (selected ?? []).filter((path): path is string => typeof path === 'string' && path.length > 0);
      if (!paths.length) return;
      if (owner !== sidebarOwner || appDestroyed || editsBlocked() || $projectState.creating) {
        forgetUnusedFiles(paths, appDestroyed ? [] : get(projectState).pendingFilePaths);
        return;
      }
      fileDrop.release();
      selectImportFiles(paths);
    } catch (error) {
      if (owner !== sidebarOwner || appDestroyed) return;
      console.error(error);
      showToast('Failed to open file picker.', 'error');
    }
  };

  const createProject = async () => {
    if (editsBlocked() || $pendingDrop) return;
    const owner = beginNavigation('import');
    try {
      await acceptSave(async () => {
        captureActive();
        const result = await projectController.createProjects();
        if (result.failures.length) {
          const failure = result.failures[0];
          showToast(`${failure.fileName}: ${failure.message}`, 'error');
        } else if (result.openError) showToast(result.openError, 'error');
        else if (result.cancelled) showToast('Import stopped. Remaining files are still selected.');
        else {
          showToast(result.imported.length === 1
            ? `Imported ${result.imported[0].meta.name}` : `Imported ${result.imported.length} files`);
          if (owner !== null) closeSidebar(owner);
        }
        await tick();
      });
    } catch (error) {
      console.error(error);
      // Tauri commands return Result<_, String>, so the line/record reason is
      // usually a plain string rather than an Error instance.
      showToast(errorMessage(error, 'Failed to import file.'), 'error');
    }
  };

  const cancelImport = async () => {
    try {
      await projectController.cancelImport();
    } catch (error) {
      const detail = errorMessage(error, '');
      showToast(detail ? `Could not cancel import. ${detail}` : 'Could not cancel import.', 'error');
    }
  };

  const requestDeleteProjects = (ids: string[]) => {
    if (editsBlocked() || deleteCandidates) return;
    const selected = new Set(ids);
    const targets = $projectState.projects
      .filter(({ meta, temporary }) => !temporary && selected.has(meta.id) && !$projectState.deletingProjectIds.includes(meta.id))
      .map(({ meta }) => ({ id: meta.id, name: recentLabels.get(meta.id) || meta.source_file_name || meta.name }));
    if (!targets.length || !canRetireTabs(targets.map(item => item.id))) return;
    deleteCandidates = targets;
  };

  const confirmDeleteProjects = async () => {
    const targets = deleteCandidates;
    deleteCandidates = null;
    if (!targets || editsBlocked()) return;
    const ids = targets.map(item => item.id);
    if (!canRetireTabs(ids)) return;
    if (targets.length > 1) tabCloseBusy = true;
    try {
      await acceptSave(async () => {
        captureActive();
        if ($extractState.pending && ids.includes($extractState.pending.request.projectId)) extractions.cancel();
        cancelAnalysisTab(ids);
        const { failures, adjacentLoadFailed } = await projectController.deleteProjects(ids, tick, () => {
          if (close.isBlocked() || deleteCandidates || activeView?.unsavedDraftMessage() || !canLeaveView('automatic')) return false;
          captureActive();
          return true;
        });
        for (const id of ids) deleteErrors.delete(id);
        deleteErrors = new Map([...deleteErrors, ...failures]);
        const count = targets.length - failures.size;
        const summary = targets.length === 1 ? 'Project deleted.' : formatCount(count, 'project') + ' deleted.';
        if (failures.size) {
          const detail = targets.length === 1 ? 'Failed to delete project.' : summary + ' ' + failures.size + ' failed.';
          const failed = targets.find(item => failures.has(item.id))!;
          showToast(failures.size === 1 ? detail + ' ' + failed.name + ' — ' + failures.get(failed.id) : detail, 'error');
          return;
        }
        showToast(summary + (adjacentLoadFailed ? ' Could not open the next tab.' : ''), adjacentLoadFailed ? 'error' : 'success');
      });
    } catch (error) {
      console.error(error);
      showToast(errorMessage(error, 'Failed to delete projects.'), 'error');
    } finally {
      if (targets.length > 1) tabCloseBusy = false;
    }
  };

  const readProject = async (read: () => Promise<void | boolean>, fallback: string) => {
    try { return (await read()) !== false; }
    catch (error) {
      // Navigation still drains before close; a recoverable read is not a failed save.
      console.error(error);
      showToast(errorMessage(error, fallback), 'error');
      return false;
    }
  };

  let listedAnnotationVersions = $annotationVersions;
  const refreshRecent = () => projectController.loadProjects(true).catch((error) => {
    console.error(error);
    showToast('Failed to load projects.', 'error');
  });

  // Recent shows flag counts. Forgetting a deleted case must not reopen the next one during a batch.
  $: if (sidebarOpen && !workspaceBlocked && listedAnnotationVersions !== $annotationVersions) {
    const flagsChanged = Object.keys($annotationVersions).some(id =>
      $annotationVersions[id].flags !== (listedAnnotationVersions[id]?.flags ?? 0));
    listedAnnotationVersions = $annotationVersions;
    if (flagsChanged) void refreshRecent();
  }

  const handleRefreshRequest = async () => {
    if (editsBlocked() || !canLeaveProject()) return;
    try {
      await acceptSave(async () => {
        captureActive();
        const projectId = $projectState.selectedProjectId;
        // Retry from disk in this load only. Keep the tab snapshot available
        // if the user switches away before the replacement view initializes.
        const retrySavedView = Boolean(projectId && sessions.get(projectId)?.retryViewLoad);
        await readProject(() => projectController.refreshSelected(retrySavedView), 'Failed to refresh project data.');
        await tick();
      });
    } catch (error) {
      console.error(error);
      showToast('Failed to refresh project data.', 'error');
    }
  };

  async function followProjectLink(projectId: string, visit: (view: ProjectView, current: () => boolean) => void) {
    const guard = () => projectController.navigationGuard(() =>
      projectId === $projectState.selectedProjectId && !workspaceBlocked && !sidebarOpen);
    let current = guard();
    const switching = projectId !== $projectState.selectedProjectId;
    if (switching && !await handleSelectProject(projectId, () => { current = guard(); })) return;
    if (!current() || !activeView) return;
    if (switching && projectTabs && document.activeElement === document.body) projectTabs.focusCurrentTab();
    visit(activeView, current);
  }

  async function jumpToSource({ projectId, rowIndex }: import('./lib/analysis/logs').RowTarget) {
    if (!projectsById.has(projectId)) {
      showToast('The source project is no longer available.', 'error');
      return;
    }
    await followProjectLink(projectId, (view, current) => view.jumpFromLog(projectId, rowIndex, current));
  }

  const handleSelectProject = async (selection: string | string[], onActivate?: () => void) => {
    const projectId = typeof selection === 'string' ? selection : selection[0];
    if (editsBlocked() || (projectId !== $projectState.selectedProjectId && !canLeaveProject())) return;
    const owner = beginNavigation('open');
    try {
      return await acceptSave(async () => {
        captureActive();
        const ready = await readProject(() => projectController.selectProject(selection, onActivate), 'Failed to load project data.');
        if (ready && owner !== null) closeSidebar(owner);
        await tick();
        return ready;
      });
    } catch (error) {
      console.error(error);
      showToast('Failed to load project data.', 'error');
    }
  };

  const canOpenTimelineFor = (projectId: string) => {
    if (workspaceBlocked || sidebarOpen || analysisBusy) return false;
    if (!$projectState.openProjectIds.includes(projectId)
      || $projectState.deletingProjectIds.includes(projectId)) return false;
    if (!activeView) return false;
    return projectId === $projectState.selectedProjectId
      ? activeView.canOpenTimeline()
      : !activeView.unsavedDraftMessage() && canLeaveView('explicit');
  };

  const handleOpenTimeline = async (projectId: string) => {
    if (!canOpenTimelineFor(projectId)) return;
    await followProjectLink(projectId, (view, current) => {
      if (canOpenTimelineFor(projectId) && !view.openTimeline(current)) {
        showToast('Could not open the unified timeline right now.', 'error');
      }
    });
  };

  // A mounted tab may still be waiting for its previous teardown write.
  const activeViewForSave = () => activeView?.canFlushView($projectState.selectedProjectId) ? activeView : null;

  const saveRetainedView = async (session: WorkspaceSession) => {
    if (!session.writable) return;
    const previous = tabViewSaves.get(session);
    if (previous && await previous.then(() => true, () => false)) return;
    const saving = saveWorkspaceView(backend, session.projectId, session.view, session.writer, { notify: notifyViewSave });
    tabViewSaves.set(session, saving);
    await saving;
  };

  const retryRetainedViews = async (activeProjectId: string | null) => {
    const saves: Promise<void>[] = [];
    for (const id of $projectState.openProjectIds) {
      if (id === activeProjectId || projectsById.get(id)?.temporary) continue;
      const session = sessions.get(id);
      if (session && tabViewSaves.has(session)) saves.push(saveRetainedView(session));
    }
    await Promise.all(saves);
  };

  const saveTabView = async (projectId: string) => {
    if (projectsById.get(projectId)?.temporary) return;
    try {
      const active = $projectState.selectedProjectId === projectId ? activeViewForSave() : null;
      if (active) await active.saveBeforeTabClose();
      else {
        const session = sessions.get(projectId);
        if (session) await saveRetainedView(session);
      }
    } catch (error) {
      const detail = errorMessage(error, 'Could not write view settings.');
      throw new Error(`${viewSaveMessage(detail, projectId)} Close the tab again to retry.`, { cause: error });
    }
  };

  const closeTab = async (projectId: string, selectAdjacent: boolean) => {
    if (projectsById.get(projectId)?.temporary) {
      await projectController.deleteProject(projectId, tick, { selectAdjacent });
    } else {
      const outgoing = $projectState.selectedProjectId === projectId ? activeView : null;
      await readProject(() => {
        const closing = projectController.closeProject(projectId, selectAdjacent);
        if (!$projectState.openProjectIds.includes(projectId)) outgoing?.markTabViewSaved();
        return closing;
      }, 'Failed to load the next project.');
    }
    await tick();
  };

  const restoreWorkspaceFocus = async (preferred?: HTMLElement | null) => {
    await tick();
    if (workspaceBlocked || sidebarOpen || document.activeElement !== document.body) return;
    if (preferred?.isConnected) preferred.focus();
    else if (!projectTabs?.focusCurrentTab()) header?.focusProjectMenu();
  };

  const retryProject = async (event: MouseEvent) => {
    const projectId = $projectState.selectedProjectId;
    if (!projectId) return;
    const hadFocus = event.currentTarget === document.activeElement;
    let current: (() => boolean) | undefined;
    await handleSelectProject(projectId, () => {
      current = projectController.navigationGuard(() => $projectState.selectedProjectId === projectId);
    });
    if (hadFocus && current?.()) await restoreWorkspaceFocus(retryProjectButton);
  };

  const closeTargets = async (targets: string[], restoreFocus: boolean, keepProjectId?: string | null) => {
    if (editsBlocked() || !targets.length || !canRetireTabs(targets)) return;
    const batch = keepProjectId !== undefined;
    if (batch && $projectState.creating) {
      showToast('Wait for the import to finish before closing multiple tabs.', 'error');
      return;
    }
    const ids = new Set(targets);
    const warnings = takePendingCloseWarnings(ids);
    let failure = '';
    tabCloseBusy = true;
    try {
      await acceptSave(async () => {
        if (warnings.length) return;
        cancelAnalysisTab(targets);
        if (batch && (!keepProjectId || ids.has($extractState.pending?.request.projectId ?? ''))) extractions.cancel();
        captureActive();
        // Finish every targeted save before switching or removing any tab.
        const active = $projectState.selectedProjectId;
        targets.sort((a, b) => Number(b === active) - Number(a === active));
        tabSaveCheck = { targets: ids, warnings };
        for (const id of targets) await saveTabView(id);
        if (warnings.length) return;
        if (keepProjectId && active && ids.has(active)) {
          if (!await readProject(() => projectController.selectProject(keepProjectId), 'Failed to open the kept tab.')) return;
        }
        for (const projectId of targets) {
          if (!$projectState.openProjectIds.includes(projectId)) continue;
          try {
            await closeTab(projectId, !batch);
          } catch (error) {
            if (!$projectState.selectedProjectId && $projectState.openProjectIds.includes(projectId)) {
              await readProject(() => projectController.selectProject(projectId), 'Could not reopen the tab.');
            }
            throw error;
          }
        }
      });
    } catch (error) {
      failure = errorMessage(error, 'Could not close the tabs.');
    } finally {
      tabSaveCheck = null;
      tabCloseBusy = false;
    }
    const warning = warnings.join(' ');
    if (warning && !close.requireConfirmation(warning)) failure = [failure, warning].filter(Boolean).join(' ');
    if (failure) showToast(failure, 'error');
    if (restoreFocus) await restoreWorkspaceFocus();
  };

  const handleCloseTab = (projectId: string, restoreFocus = false) =>
    closeTargets([projectId], restoreFocus);

  const handleCloseTabs = async (keepProjectId: string | null, rightOnly = false, restoreFocus = false) => {
    const open = $projectState.openProjectIds;
    if (keepProjectId && !open.includes(keepProjectId)) return;
    const targets = rightOnly
      ? keepProjectId ? open.slice(open.indexOf(keepProjectId) + 1) : []
      : open.filter(id => id !== keepProjectId);
    await closeTargets(targets, restoreFocus, keepProjectId);
  };

  const handleSummaryUpdate = (event: CustomEvent<{ projectId: string; flagged: number }>) => {
    projectController.updateSummary(event.detail);
  };

  const startCloseListener = async () => {
    if (startingCloseListener || appDestroyed) return;
    startingCloseListener = true;
    closeListenerError = '';
    try {
      stopCloseListener = await installAppCloseListener({
        listen: (request) => listen('trivium:close-requested', request),
        pending: () => invoke<boolean>('app_close_requested'),
        current: () => !appDestroyed,
        request: () => { void close.request(); },
        enable: () => {
          closeReady = true;
          reopenSaveAdmission();
          if (!initializedApp) {
            initializedApp = true;
            void initTableTextSize();
            void initTheme();
            void initWallpaper();
            void projectController.loadProjects().catch((error) => {
              console.error(error); showToast('Failed to load projects.', 'error');
            });
          }
        },
      });
    } catch (error) {
      stopCloseListener?.(); stopCloseListener = undefined;
      closeListenerError = errorMessage(error, 'Could not initialize safe closing.');
    } finally {
      startingCloseListener = false;
    }
  };

  onMount(() => {
    void startCloseListener();
    void listenToJobEvents({ onStarted: extractions.started, onProgress: extractions.progress, onFinished: extractions.finished })
      .then(stop => { if (appDestroyed) stop(); else stopExtractJobs = stop; })
      .catch(() => { if (!appDestroyed) showToast('Could not track extraction progress.', 'error'); });
    void getCurrentWebview().listen<FileDropEvent>('trivium:file-drop', event => fileDrop.handle(event.payload))
      .then(stop => { if (appDestroyed) stop(); else stopFileDropListener = stop; })
      .catch(() => { if (!appDestroyed) showToast('Could not enable file drops. Use Choose data files.', 'error'); });
  });
</script>

<svelte:window on:blur={() => fileDrop.clear()} on:keydown|capture={handleWindowKeydown}
  on:compositionstart|capture={composition.start} on:compositionend|capture={composition.end}
  on:focusout|capture={composition.reset}
  on:pointerdown|capture={claimWorkspace} on:input|capture={claimWorkspace} on:wheel|passive|capture={claimWorkspace} />

<div class="app-shell" inert={workspaceBlocked}>
  {#if sidebarOpen}
    <Sidebar
      bind:this={sidebar}
      preview={projectController.preview}
      active={!workspaceBlocked}
      projects={recentProjects} {recentLabels}
      selectedProjectId={$projectState.selectedProjectId}
      isLoadingProjects={$projectState.isLoadingProjects}
      deletingProjectIds={$projectState.deletingProjectIds} {deleteErrors}
      projectsError={$projectState.projectWarnings.map(warning => warning.message).join('\n')}
      creating={$projectState.creating}
      cancellingImport={$projectState.cancellingImport}
      pendingDescription={$projectState.pendingDescription}
      pendingFilePaths={$projectState.pendingFilePaths}
      {importSelectionRevision}
      pendingDelimiters={$projectState.pendingDelimiters}
      pendingColumns={$projectState.pendingColumns}
      pendingRestoreAnnotations={$projectState.pendingRestoreAnnotations}
      pendingImportOptions={$projectState.pendingImportOptions}
      importProgress={$importProgress}
      importFailures={$projectState.importFailures}
      canCreateProject={$canCreateProject && !$pendingDrop}
      on:descriptionChange={(e) => projectController.setPendingDescription(e.detail)}
      on:delimiterChange={(e) => projectController.setPendingDelimiter(e.detail.path, e.detail.delimiter)}
      on:applyColumns={projectController.applyMatchingColumns}
      on:columnsChange={(e) => projectController.setPendingColumns(e.detail.paths, e.detail.selection)}
      on:restoreAnnotationsChange={(e) => projectController.setPendingRestoreAnnotations(e.detail)}
      on:importOptionsChange={(e) => projectController.setPendingImportOptions(e.detail)}
      on:recentInteraction={claimRecent}
      on:openProjects={(e) => handleSelectProject(e.detail)}
      on:deleteProjects={(e) => requestDeleteProjects(e.detail)}
      on:pickCsv={pickCsv}
      on:createProject={createProject}
      on:cancelImport={cancelImport}
      on:loadProjects={refreshRecent}
      on:close={() => closeSidebar()}
    />
  {/if}

  <div class="workspace-surface" inert={sidebarOpen}>
    <Header bind:this={header} {backend} {closing} temporary={activeTemporary} projectDetail={$projectState.projectDetail}
      on:menuClick={() => { if (!editsBlocked()) sidebarOpen = true; }} on:refreshClick={handleRefreshRequest}
      on:descriptionSaved={event => projectController.updateSummary(event.detail)} />
    <ProjectTabs bind:this={projectTabs} projects={openProjects} {tabLabels} selectedProjectId={$projectState.selectedProjectId}
      busy={tabCloseBusy} {analysisBusy} canOpenTimeline={canOpenTimelineFor}
      on:timeline={(event) => void handleOpenTimeline(event.detail)}
      on:select={(event) => handleSelectProject(event.detail)} on:close={(event) => handleCloseTab(event.detail)}
      on:keyboardClose={(event) => handleCloseTab(event.detail, true)}
      on:closeOthers={(event) => void handleCloseTabs(event.detail, false, true)}
      on:closeRight={(event) => void handleCloseTabs(event.detail, true, true)} on:closeAll={() => void handleCloseTabs(null, false, true)} />

    <main class="app-main">
      {#if $projectState.selectedProjectId}
        {#if $projectState.isLoadingDetail}
          <div class="project-loading">
            Loading project…
          </div>
        {:else if $projectState.detailError}
          {@const version = projectsById.get($projectState.selectedProjectId)?.meta.created_with_version}
          <div class="project-load-error" role="alert">
            <h2>Could not open project</h2>
            <p>{$projectState.detailError}</p>
            {#if version && !$projectState.detailError.includes(`Created with Trivium ${version}`)}
              <p>Created with Trivium {version}.</p>
            {/if}
            <button type="button" aria-label="Retry loading project" bind:this={retryProjectButton} on:click={retryProject}>Retry</button>
            {#if $failedEditor?.draft}
              {#if $failedEditor.draft.memo}<textarea readonly aria-label="Bulk note" value={$failedEditor.draft.memo}></textarea>{/if}
              {#if $failedEditor.draft.tag}<textarea readonly aria-label="Bulk tag" value={$failedEditor.draft.tag}></textarea>{/if}
              <button type="button" disabled={$failedEditor.busy} on:click={() => failedEditor?.discard()}>Discard bulk edit</button>
            {/if}
          </div>
        {:else if $projectState.projectDetail}
          {#key $projectState.selectedProjectId}
          <div class="project-panel" id={`project-panel-${$projectState.selectedProjectId}`} role="tabpanel" aria-labelledby={`project-tab-${$projectState.selectedProjectId}`}>
            <ProjectView
              bind:this={activeView}
              {jumpToSource}
              on:openLogResults={event => openLogResults(event.detail)}
              canSearchLogs={openProjects.some(isSourceLog)}
              getOpenLogs={() => openProjects.map(({ meta, temporary }) => {
                const tab = sessions.get(meta.id);
                return {
                  id: meta.id, name: tabName(meta.id),
                  columnsMeta: meta.columns, view: tab?.view, temporary,
                };
              })}
              {backend}
              closing={closing || !closeReady || tabSaveCheck?.targets.has($projectState.selectedProjectId) === true}
              temporary={activeTemporary}
              projectDetail={$projectState.projectDetail}
              bulkEditor={bulkEditorFor($projectState.selectedProjectId)}
              session={$projectState.retrySavedView ? null : sessions.get($projectState.selectedProjectId) ?? null}
              extractPending={$extractState.pending}
              {analysisBusy}
              exportPending={$pendingExports.some(task => task.projectId === $projectState.selectedProjectId)}
              runProjectExport={projectExports.start}
              saveDateTimeFormat={projectController.saveDateTimeFormat}
              extractError={$extractState.error?.projectId === $projectState.selectedProjectId ? $extractState.error.message : null}
              onSessionSnapshot={retainUnmountedSession}
              {notifyViewSave} {tabName}
              on:refresh={handleRefreshRequest}
              on:summary={handleSummaryUpdate}
              on:iocsSaved={event => projectController.updateIocs(event.detail.projectId, event.detail.entries)}
              on:notify={handleNotify}
              on:extract={(event) => void startExtraction(event.detail)}
              on:openGroupResults={(event) => void startGroupResults(event.detail)}
              on:openNearbyResults={(event) => void startNearbyResults(event.detail)}
            />
          </div>
          {/key}
        {/if}
      {:else}
        <div class="empty-workspace">
          <h2>Select a project</h2>
          <p>Open the project menu or import a CSV, JSON, or JSONL file.</p>
        </div>
      {/if}
    </main>
  </div>
</div>

{#if deleteCandidates}
  <DeleteProjectDialog names={deleteCandidates.map(item => item.name)} on:cancel={() => deleteCandidates = null} on:confirm={confirmDeleteProjects} />
{/if}

{#if $fileDropState}<FileDropOverlay state={$fileDropState} />{/if}

  {#if closeListenerError || $closeState.phase !== 'idle'}
    <CloseDialog phase={closeListenerError ? 'failed' : $closeState.phase}
      message={closeListenerError || $closeState.message} startupError={Boolean(closeListenerError)}
      on:keepOpen={() => void close.keepOpen()}
      on:retry={() => { if (closeListenerError) void startCloseListener(); else void close.retry(); }} />
  {/if}
  <div class="background-notices">
    <ExtractionProgress pending={$extractState.pending} on:cancel={() => extractions.cancel()} />
    {#if $pendingAnalysisTab}
      <div class="background-progress">
        <span role="status">Opening {$pendingAnalysisTab.label}…</span>
        <button type="button" aria-label={`Cancel opening ${$pendingAnalysisTab.label}`} on:click={() => cancelAnalysisTab()}>Cancel</button>
      </div>
    {/if}
    {#each $pendingExports as task (task.requestId)}
      <div class="background-progress">
        <span role="status" title={task.sourceName}>
          {task.cancelling ? 'Cancelling CSV export…' : 'Exporting CSV…'} {task.sourceName}
        </span>
        <button type="button" aria-label={`Cancel CSV export for ${task.sourceName}`} disabled={task.cancelling}
          on:click={() => void projectExports.cancel(task.requestId)}>Cancel</button>
      </div>
    {/each}
    <Toast />
  </div>

<style>
  .workspace-surface { display: flex; flex: 1; flex-direction: column; min-height: 0; }
  .background-notices, :global(dialog > .toast-region) { position: fixed; right: 20px; bottom: 44px; z-index: 300; max-width: min(420px, calc(100vw - 40px)); pointer-events: none; }
  .background-notices { display: flex; flex-direction: column; align-items: flex-end; gap: 8px; }
  .background-notices :global(.toast-region) { display: contents; }
  .background-progress { display: flex; align-items: center; gap: 7px; min-width: 0; max-width: 100%; padding: 8px 10px; border: 1px solid var(--border); border-radius: var(--radius); background: var(--surface); color: var(--fg); box-shadow: var(--shadow-strong); font-size: 11px; pointer-events: auto; }
  .background-progress span { min-width: 0; overflow: hidden; white-space: nowrap; text-overflow: ellipsis; }
  .background-progress button { padding: 3px 6px; border: 1px solid var(--border); border-radius: 3px; background: var(--surface-weak); color: var(--fg); font: inherit; }
  .background-progress button:not(:disabled):hover { border-color: var(--accent-border); }
  .background-progress button:disabled { color: var(--muted); }
  .project-load-error { flex: 1; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 8px; padding: 24px; text-align: center; min-width: 0; }
  .project-load-error h2 { margin: 0; color: var(--fg); font-size: 14px; }
  .project-load-error p { margin: 0; max-width: 48rem; color: var(--muted); font-size: 12px; overflow-wrap: anywhere; }
  .project-load-error textarea { width: min(100%, 30rem); padding: 6px; resize: vertical; background: var(--surface); border: 1px solid var(--border); color: var(--fg); font: inherit; }
  .project-load-error button { padding: 5px 10px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); font-size: 12px; }
  .project-load-error button:focus-visible { outline: 2px solid var(--accent-border); outline-offset: 2px; }
</style>
