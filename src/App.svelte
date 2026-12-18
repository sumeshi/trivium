<script lang="ts">
  import { onDestroy, onMount, tick } from 'svelte';
  import { isHistoryShortcut } from './lib/utils/keyboard';
  import { invoke } from '@tauri-apps/api/core';
  import { listen } from '@tauri-apps/api/event';
  import { getCurrentWebview } from '@tauri-apps/api/webview';
  import type { UnlistenFn } from '@tauri-apps/api/event';
  import { confirm, open } from '@tauri-apps/plugin-dialog';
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
  import { createFileDrop, DATA_FILE_TYPES, DATA_PICKER_EXTENSIONS } from './lib/imports/fileDrop';
  import type { FileDropEvent } from './lib/imports/fileDrop';
  import { createAppClose, installAppCloseListener } from './lib/workspace/appClose';
  import { acceptSave, flushAllSaves, reopenSaveAdmission, sealSaveAdmission } from './lib/workspace/saveDrain';
  import { clearToasts, queueToast, showToast } from './lib/utils/toast';
  import { initTheme } from './lib/appearance/theme';
  import { initTableTextSize } from './lib/appearance/tableTextSize';
  import { logLabels, type LogOrigins } from './lib/analysis/logs';
  import { createProjectController } from './lib/stores/projects';
  import { formatCount } from './lib/utils/formatCount';
  import { errorMessage } from './lib/errors';
  import { copyWorkspaceSession, reportViewConflict, saveWorkspaceView, tabViewSaves } from './lib/workspace/session';
  import type { WorkspaceSession } from './lib/workspace/session';

  // The window's native close guard is installed before any editable UI opens.
  sealSaveAdmission();
  const backend: Backend = createBackend();
  const projectController = createProjectController(backend, canAutoNavigate, (name, existing) =>
    confirm(`“${name}” has the same SHA-256 as “${existing}”. Open it in a separate tab?

The project stays in Recent either way.`,
      { title: 'Matching log', okLabel: 'Open anyway', cancelLabel: 'Keep closed' }));
  const projectState = projectController.state;
  const canCreateProject = projectController.canCreateProject;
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
    logOrigins.clear();
    clearToasts();
  });

  let sidebarOpen = true;
  let sidebarOwner: string | symbol = Symbol();
  // Repeated selections of one case share the same pending detail read.
  const claimSidebar = (owner: string | symbol = Symbol()) => (sidebarOwner = owner);
  let sidebar: Sidebar | null = null;
  let deleteCandidates: { id: string; name: string }[] | null = null;
  let header: Header | null = null;
  let projectTabs: ProjectTabs | null = null;
  let activeView: ProjectView | null = null;
  let closeReady = false;
  let closeListenerError = '';
  let stopCloseListener: UnlistenFn | undefined;
  let stopFileDropListener: UnlistenFn | undefined;
  let startingCloseListener = false;
  let tabCloseBusy = false;
  let appDestroyed = false;
  let initializedApp = false;
  const close = createAppClose({
    unsavedDraft: () => header?.unsavedDraftMessage() ?? activeView?.unsavedDraftMessage() ?? null,
    notifyDraft: (message) => {
      showToast(message, 'error');
      void tick().then(() => {
        if (header?.unsavedDraftMessage()) header.focusUnsavedDraft();
        else activeView?.focusUnsavedDraft();
      });
    },
    freeze: () => { extractions.cancel(); cancelAnalysisTab(); activeView?.pauseForClose(); },
    drain: flushAllSaves,
    flushActive: async () => {
      await tick();
      const headerDraft = header?.unsavedDraftMessage();
      if (headerDraft) throw new Error(headerDraft);
      await activeView?.flushForClose();
      await retryUnmountedTabViews();
      await projectController.cleanupTemporaryProjects(tick);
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
  const selectImportFiles = (paths: string[]) => {
    claimSidebar();
    importSelectionRevision++;
    projectController.setPendingFiles(paths);
  };
  const fileDrop = createFileDrop({
    blocked: () => !closeReady ? 'Wait for the app to be ready.'
      : close.isBlocked() ? 'Finish the close request before adding files.'
      : tabCloseBusy ? 'Wait for tabs to close before adding files.'
      : $projectState.creating ? 'An import is already running.'
      : document.querySelector('dialog:modal, [aria-modal="true"]:not(.workspace-drawer)') ? 'Close the dialog before adding files.' : null,
    select: (paths) => {
      selectImportFiles(paths);
      sidebarOpen = true;
      const owner = sidebarOwner;
      void tick().then(() => {
        if (sidebarOpen && owner === sidebarOwner && !workspaceBlocked) {
          document.querySelector<HTMLElement>('.workspace-drawer [aria-label="CSV delimiter"], .workspace-drawer .button.primary')?.focus();
        }
      });
    },
    notify: message => showToast(message, 'error'),
  });
  const fileDropState = fileDrop.state;
  const handleWindowKeydown = (event: KeyboardEvent) => {
    // A base-select picker dispatches keys from its focused option.
    if (event.target instanceof HTMLOptionElement) {
      event.stopImmediatePropagation();
      return;
    }
    if (event.key === 'Escape') fileDrop.clear();
    if (sidebarOpen && !workspaceBlocked && sidebar?.handleKeyboard(event)) return;
    if ((tabCloseBusy || sidebarOpen) && isHistoryShortcut(event)) {
      // Global history shortcuts can otherwise bypass the inert workspace.
      event.preventDefault();
      event.stopImmediatePropagation();
    }
  };
  $: if (closing) fileDrop.clear();
  $: if (closing) deleteCandidates = null;
  const logOrigins = new Map<string, LogOrigins>();

  function openLogResults(args: import('./lib/generated/engine').OpenLogsPayload) {
    return startLogResults(args, id => logOrigins.set(id, args.logs[0].time
      ? { timeline: new Map(args.logs.map(log => [log.name, log.projectId])) }
      : { source: args.logs[0].projectId }));
  }

  const sessions = new Map<string, WorkspaceSession>();
  $: activeTemporary = $projectState.selectedProjectId !== null && $projectState.temporaryProjectIds.includes($projectState.selectedProjectId);
  $: projectsById = new Map($projectState.projects.map(project => [project.meta.id, project]));
  $: recentProjects = sidebarOpen
    ? $projectState.projects.filter(project => !$projectState.temporaryProjectIds.includes(project.meta.id)) : [];
  $: recentLabels = logLabels(recentProjects.map(project => project.meta));
  $: openProjects = $projectState.openProjectIds.flatMap((id) => {
    const project = projectsById.get(id);
    return project ? [project] : [];
  });
  $: tabLabels = logLabels(openProjects.map(({ meta }) => ({ id: meta.id, name: meta.source_file_name || meta.name })));
  // A failed deletion restores the tab, including its links to source rows.
  $: retainedTabs = new Set([...$projectState.openProjectIds, ...$projectState.deletingProjectIds]);
  $: for (const cache of [sessions, logOrigins]) {
    for (const id of cache.keys()) if (!retainedTabs.has(id)) cache.delete(id);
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
    if (snapshot && saving) {
      tabViewSaves.set(snapshot, saving);
      void saving.then(() => reportViewConflict(snapshot.writer, message => showToast(message, 'error')), () => {});
    }
  };

  const captureActive = () => {
    const session = activeView?.snapshotSession();
    if (session) retainSession(session);
  };

  const handleNotify = (event: CustomEvent<{ message: string; tone: 'success' | 'error' }>) => {
    showToast(event.detail.message, event.detail.tone);
  };

  function canLeaveView() {
    return header?.canAutoNavigate() !== false && activeView?.canAutoNavigate() !== false;
  }
  function canAutoNavigate() {
    return !tabCloseBusy && canLeaveView();
  }
  const { extractions, pendingAnalysisTab, cancelAnalysisTab, startExtraction, startGroupResults, startNearbyResults, startLogResults } =
    createResultTabs(backend, projectController, {
      editsBlocked,
      closing: () => appDestroyed || !closeReady || close.isBlocked(),
      canActivate: () => !$projectState.creating && !$projectState.isLoadingDetail
        && !activeView?.unsavedDraftMessage() && canAutoNavigate(),
      captureActive,
      readProject: (read, fallback) => readProject(read, fallback),
    });
  const extractState = extractions.state;
  const canLeaveProject = () => {
    const message = activeView?.unsavedDraftMessage();
    if (!message && canAutoNavigate()) return true;
    showToast(message ?? 'Wait for the current edit to finish.', 'error');
    activeView?.focusUnsavedDraft();
    return false;
  };

  const pickCsv = async () => {
    if (editsBlocked()) return;
    const owner = claimSidebar();
    try {
      const selected = await open({
        multiple: true,
        filters: [
          {
            name: `Data files (${DATA_FILE_TYPES})`,
            extensions: DATA_PICKER_EXTENSIONS
          }
        ]
      });
      if (!selected || owner !== sidebarOwner || appDestroyed || editsBlocked() || $projectState.creating) {
        return;
      }
      const paths = Array.isArray(selected) ? selected : [selected];
      if (paths.length) selectImportFiles(paths);
    } catch (error) {
      if (owner !== sidebarOwner || appDestroyed) return;
      console.error(error);
      showToast('Failed to open file picker.', 'error');
    }
  };

  const createProject = async () => {
    if (editsBlocked()) return;
    const owner = sidebarOpen ? claimSidebar() : null;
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
      .filter(({ meta }) => selected.has(meta.id) && !$projectState.deletingProjectIds.includes(meta.id)
        && !$projectState.temporaryProjectIds.includes(meta.id))
      .map(({ meta }) => ({ id: meta.id, name: recentLabels.get(meta.id) || meta.source_file_name || meta.name }));
    if (!targets.length || (targets.some(item => item.id === $projectState.selectedProjectId) && !canLeaveProject())) return;
    deleteCandidates = targets;
  };

  const confirmDeleteProjects = async () => {
    const targets = deleteCandidates;
    deleteCandidates = null;
    if (!targets || editsBlocked()) return;
    const active = $projectState.selectedProjectId;
    if (targets.some(item => item.id === active) && !canLeaveProject()) return;
    // Keep the active view until its remaining neighbors are known.
    targets.sort((a, b) => Number(a.id === active) - Number(b.id === active));
    if (targets.length > 1) tabCloseBusy = true;
    try {
      await acceptSave(async () => {
        captureActive();
        let adjacentLoadFailed = false;
        const failures: string[] = [];
        for (const { id, name } of targets) {
          if ($extractState.pending?.request.projectId === id) extractions.cancel();
          if ($pendingAnalysisTab?.projectId === id) cancelAnalysisTab();
          try {
            const result = await projectController.deleteProject(id, tick, {
              beforeRestoreSelection: () => {
                if (close.isBlocked() || deleteCandidates || activeView?.unsavedDraftMessage() || !canLeaveView()) return false;
                captureActive();
                return true;
              },
            });
            adjacentLoadFailed ||= !!result?.adjacentLoadFailed;
          } catch (error) {
            failures.push(name + ' — ' + errorMessage(error, 'Could not delete project.'));
          }
        }
        await tick();
        const count = targets.length - failures.length;
        const summary = targets.length === 1 ? 'Project deleted.' : formatCount(count, 'project') + ' deleted.';
        if (failures.length) {
          const detail = targets.length === 1 ? 'Failed to delete project.' : summary + ' ' + failures.length + ' failed.';
          throw new Error(detail + ' ' + failures[0]);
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

  const readProject = async (read: () => Promise<unknown>, fallback: string) => {
    try { await read(); return true; }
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

  // Flag edits and background bulk operations can outlive the originating tab.
  // Coalesce them into one discovery when the investigator next looks at Recent.
  $: if (sidebarOpen && closeReady && !closing && listedAnnotationVersions !== $annotationVersions) {
    listedAnnotationVersions = $annotationVersions;
    void refreshRecent();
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

  async function jumpToSource({ projectId, rowIndex }: import('./lib/analysis/logs').RowTarget) {
    if (!projectsById.has(projectId)) {
      showToast('The source project is no longer available.', 'error');
      return;
    }
    if (projectId !== $projectState.selectedProjectId) await handleSelectProject(projectId);
    if (projectId === $projectState.selectedProjectId) activeView?.jumpFromLog(projectId, rowIndex);
  }

  const handleSelectProject = async (selection: string | string[]) => {
    const projectId = typeof selection === 'string' ? selection : selection[0];
    if (editsBlocked() || (projectId !== $projectState.selectedProjectId && !canLeaveProject())) return;
    const owner = sidebarOpen ? claimSidebar(projectId) : null;
    try {
      await acceptSave(async () => {
        captureActive();
        await readProject(async () => {
          const ready = await projectController.selectProject(selection);
          if (ready && owner !== null) closeSidebar(owner);
        }, 'Failed to load project data.');
        await tick();
      });
    } catch (error) {
      console.error(error);
      showToast('Failed to load project data.', 'error');
    }
  };

  const saveInactiveTabView = async (session: WorkspaceSession) => {
    if (!session.writable) return;
    const previous = tabViewSaves.get(session);
    if (previous && await previous.then(() => true, () => false)) return;
    const saving = saveWorkspaceView(backend, session.projectId, session.view, session.writer);
    tabViewSaves.set(session, saving);
    await saving;
    reportViewConflict(session.writer, message => showToast(message, 'error'));
  };

  const retryUnmountedTabViews = async () => {
    const { openProjectIds, selectedProjectId, temporaryProjectIds } = $projectState;
    const activeProjectId = activeView ? selectedProjectId : null;
    const saves: Promise<void>[] = [];
    for (const id of openProjectIds) {
      if (id === activeProjectId || temporaryProjectIds.includes(id)) continue;
      const session = sessions.get(id);
      if (session && tabViewSaves.has(session)) saves.push(saveInactiveTabView(session));
    }
    await Promise.all(saves);
  };

  const saveTabView = async (projectId: string) => {
    if ($projectState.temporaryProjectIds.includes(projectId)) return;
    try {
      if ($projectState.selectedProjectId === projectId && activeView) await activeView.saveBeforeTabClose();
      else {
        const session = sessions.get(projectId);
        if (session) await saveInactiveTabView(session);
      }
    } catch (error) {
      const detail = errorMessage(error, 'Could not write view settings.');
      throw new Error(`Could not save the tab's view. ${detail} Close the tab again to retry.`);
    }
  };

  const closeTab = async (projectId: string, selectAdjacent = true) => {
    if ($pendingAnalysisTab?.projectId === projectId) cancelAnalysisTab();
    if ($projectState.temporaryProjectIds.includes(projectId)) {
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

  const handleCloseTab = async (projectId: string, restoreFocus = false) => {
    if (editsBlocked() || (projectId === $projectState.selectedProjectId && !canLeaveProject())) return;
    tabCloseBusy = true;
    try {
      await acceptSave(async () => {
        captureActive();
        await saveTabView(projectId);
        await closeTab(projectId);
      });
    } catch (error) {
      showToast(errorMessage(error, 'Failed to load the next project.'), 'error');
    } finally { tabCloseBusy = false; }
    if (restoreFocus) {
      await tick();
      if (!workspaceBlocked && !sidebarOpen && document.activeElement === document.body
        && !projectTabs?.focusCurrentTab()) header?.focusProjectMenu();
    }
  };

  const handleCloseTabs = async (keepProjectId: string | null, rightOnly = false) => {
    if (editsBlocked() || keepProjectId && !$projectState.openProjectIds.includes(keepProjectId)) return;
    const targets = rightOnly
      ? keepProjectId ? $projectState.openProjectIds.slice($projectState.openProjectIds.indexOf(keepProjectId) + 1) : []
      : $projectState.openProjectIds.filter(id => id !== keepProjectId);
    if (!targets.length) return;
    if (targets.includes($projectState.selectedProjectId ?? '') && !canLeaveProject()) return;
    if ($projectState.creating) { showToast('Wait for the import to finish before closing multiple tabs.', 'error'); return; }
    tabCloseBusy = true;
    if (!keepProjectId || targets.includes($extractState.pending?.request.projectId ?? '')) extractions.cancel();
    if (targets.includes($pendingAnalysisTab?.projectId ?? '')) cancelAnalysisTab();
    try {
      await acceptSave(async () => {
        captureActive();
        const outgoing = $projectState.selectedProjectId;
        const switching = keepProjectId && outgoing && targets.includes(outgoing);
        if (switching) {
          await saveTabView(outgoing);
          if (!await readProject(() => projectController.selectProject(keepProjectId), 'Failed to open the kept tab.')) return;
        }
        // Retire the active view first; never load a neighbor that is also closing.
        const active = $projectState.selectedProjectId;
        targets.sort((a, b) => Number(b === active) - Number(a === active));
        for (const projectId of targets) {
          if (!$projectState.openProjectIds.includes(projectId)) continue;
          try {
            if (!switching || projectId !== outgoing) await saveTabView(projectId);
            await closeTab(projectId, false);
          }
          catch (error) {
            // Keep a failed save or temporary deletion reachable.
            if (!$projectState.selectedProjectId && $projectState.openProjectIds.includes(projectId)) {
              await readProject(() => projectController.selectProject(projectId), 'Could not reopen the tab.');
            }
            throw error;
          }
        }
      });
    } catch (error) { showToast(errorMessage(error, 'Could not close the tabs.'), 'error'); }
    finally { tabCloseBusy = false; }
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

<svelte:window on:blur={() => fileDrop.clear()} on:keydown|capture={handleWindowKeydown} />

<div class="app-shell" inert={workspaceBlocked}>
  {#if sidebarOpen}
    <Sidebar
      bind:this={sidebar}
      {backend}
      active={!workspaceBlocked}
      projects={recentProjects} {recentLabels}
      selectedProjectId={$projectState.selectedProjectId}
      isLoadingProjects={$projectState.isLoadingProjects}
      deletingProjectIds={$projectState.deletingProjectIds}
      projectsError={$projectState.projectsError}
      creating={$projectState.creating}
      cancellingImport={$projectState.cancellingImport}
      pendingDescription={$projectState.pendingDescription}
      pendingFilePaths={$projectState.pendingFilePaths}
      {importSelectionRevision}
      pendingDelimiters={$projectState.pendingDelimiters}
      pendingColumns={$projectState.pendingColumns}
      pendingRestoreAnnotations={$projectState.pendingRestoreAnnotations}
      pendingImportOptions={$projectState.pendingImportOptions}
      importProgress={$projectState.importProgress}
      importFailures={$projectState.importFailures}
      canCreateProject={$canCreateProject}
      on:descriptionChange={(e) => projectController.setPendingDescription(e.detail)}
      on:delimiterChange={(e) => projectController.setPendingDelimiter(e.detail.path, e.detail.delimiter)}
      on:columnsChange={(e) => projectController.setPendingColumns(e.detail.paths, e.detail.selection)}
      on:restoreAnnotationsChange={(e) => projectController.setPendingRestoreAnnotations(e.detail)}
      on:importOptionsChange={(e) => projectController.setPendingImportOptions(e.detail)}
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
      temporaryProjectIds={$projectState.temporaryProjectIds} busy={tabCloseBusy}
      on:timeline={() => activeView?.openTimeline()}
      on:select={(event) => handleSelectProject(event.detail)} on:close={(event) => handleCloseTab(event.detail)}
      on:keyboardClose={(event) => handleCloseTab(event.detail, true)}
      on:closeOthers={(event) => void handleCloseTabs(event.detail)}
      on:closeRight={(event) => void handleCloseTabs(event.detail, true)} on:closeAll={() => void handleCloseTabs(null)} />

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
            <button type="button" aria-label="Retry loading project" on:click={() => {
              const projectId = $projectState.selectedProjectId;
              if (projectId) void handleSelectProject(projectId);
            }}>Retry</button>
          </div>
        {:else if $projectState.projectDetail}
          {#key $projectState.selectedProjectId}
          <div class="project-panel" id={`project-panel-${$projectState.selectedProjectId}`} role="tabpanel" aria-labelledby={`project-tab-${$projectState.selectedProjectId}`}>
            <ProjectView
              bind:this={activeView}
              {jumpToSource}
              logOrigins={logOrigins.get($projectState.selectedProjectId)}
              on:openLogResults={event => openLogResults(event.detail)}
              getOpenLogs={() => openProjects.map(({ meta }) => {
                const tab = sessions.get(meta.id);
                return {
                  id: meta.id, name: tabLabels.get(meta.id) || meta.source_file_name || meta.name,
                  filters: tab?.logFilters, hiddenColumns: tab?.view.hiddenColumns, columnOrder: tab?.view.columnOrder,
                  temporary: $projectState.temporaryProjectIds.includes(meta.id),
                };
              })}
              {backend}
              closing={closing || !closeReady}
              temporary={activeTemporary}
              projectDetail={$projectState.projectDetail}
              session={$projectState.retrySavedView ? null : sessions.get($projectState.selectedProjectId) ?? null}
              extractPending={$extractState.pending}
              openingGroupResults={$pendingAnalysisTab !== null}
              exportPending={$pendingExports.some(task => task.projectId === $projectState.selectedProjectId)}
              runProjectExport={projectExports.start}
              saveDateTimeFormat={projectController.saveDateTimeFormat}
              extractError={$extractState.error?.projectId === $projectState.selectedProjectId ? $extractState.error.message : null}
              onSessionSnapshot={retainUnmountedSession}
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
    {#if $pendingAnalysisTab?.kind === 'nearby' || $pendingAnalysisTab?.kind === 'logs'}
      <div class="background-progress">
        <span role="status">Opening {$pendingAnalysisTab.kind === 'logs' ? 'log results' : 'nearby events'}…</span>
        <button type="button" aria-label={$pendingAnalysisTab.kind === 'logs' ? 'Cancel opening log results' : 'Cancel opening nearby events'} on:click={cancelAnalysisTab}>Cancel</button>
      </div>
    {/if}
    {#each $pendingExports as task (task.requestId)}
      <div class="background-progress">
        <span role="status" title={task.sourceName}>
          {task.cancelling ? 'Cancelling CSV export…' : 'Exporting CSV…'} {task.sourceName}
        </span>
        <button type="button" aria-label="Cancel CSV export" disabled={task.cancelling}
          on:click={() => void projectExports.cancel(task.requestId)}>Cancel</button>
      </div>
    {/each}
    <Toast />
  </div>

<style>
  .workspace-surface { display: flex; flex: 1; flex-direction: column; min-height: 0; }
  .background-notices { position: fixed; right: 20px; bottom: 44px; z-index: 300; display: flex; flex-direction: column; align-items: flex-end; gap: 8px; max-width: min(420px, calc(100vw - 40px)); pointer-events: none; }
  .background-progress { display: flex; align-items: center; gap: 7px; min-width: 0; max-width: 100%; padding: 8px 10px; border: 1px solid var(--border); border-radius: var(--radius); background: var(--surface); color: var(--fg); box-shadow: var(--shadow-strong); font-size: 11px; pointer-events: auto; }
  .background-progress span { min-width: 0; overflow: hidden; white-space: nowrap; text-overflow: ellipsis; }
  .background-progress button { padding: 3px 6px; border: 1px solid var(--border); border-radius: 3px; background: var(--surface-weak); color: var(--fg); font: inherit; }
  .background-progress button:not(:disabled):hover { border-color: var(--accent-border); }
  .background-progress button:disabled { color: var(--muted); }
  .project-load-error { flex: 1; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 8px; padding: 24px; text-align: center; min-width: 0; }
  .project-load-error h2 { margin: 0; color: var(--fg); font-size: 14px; }
  .project-load-error p { margin: 0; max-width: 48rem; color: var(--muted); font-size: 12px; overflow-wrap: anywhere; }
  .project-load-error button { padding: 5px 10px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); font-size: 12px; }
  .project-load-error button:focus-visible { outline: 2px solid var(--accent-border); outline-offset: 2px; }
</style>
