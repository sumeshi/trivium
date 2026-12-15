<script lang="ts">
  import { onDestroy, onMount, tick } from 'svelte';
  import { isHistoryShortcut } from './lib/utils/keyboard';
  import { invoke } from '@tauri-apps/api/core';
  import { listen } from '@tauri-apps/api/event';
  import { getCurrentWebview } from '@tauri-apps/api/webview';
  import type { UnlistenFn } from '@tauri-apps/api/event';
  import { open } from '@tauri-apps/plugin-dialog';
  import { annotationVersions } from './lib/annotations/annotationVersions';
  import { createBackend } from './lib/backend';
  import { listenToJobEvents } from './lib/jobEvents';
  import type { Backend, OpenGroupCsvArgs } from './lib/backend';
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
  import { createExtractScan } from './lib/patterns/extractScan';
  import { createProjectExports } from './lib/exports/exportFlow';
  import type { ExtractIntent } from './lib/patterns/extractTypes';
  import type { NearbyIntent } from './lib/analysis/nearbyEvents';
  import type { ProjectSummary } from './lib/types';
  import { createFileDrop, DATA_FILE_TYPES, DATA_PICKER_EXTENSIONS } from './lib/imports/fileDrop';
  import type { FileDropEvent } from './lib/imports/fileDrop';
  import { createAppClose, installAppCloseListener } from './lib/workspace/appClose';
  import { acceptSave, flushAllSaves, reopenSaveAdmission, sealSaveAdmission } from './lib/workspace/saveDrain';
  import { queueToast, showToast } from './lib/utils/toast';
  import { initTheme } from './lib/appearance/theme';
  import { initTableTextSize } from './lib/appearance/tableTextSize';
  import { createProjectController } from './lib/stores/projects';
  import { errorMessage } from './lib/errors';
  import { copyWorkspaceSession, reportViewConflict, saveWorkspaceView, tabViewSaves } from './lib/workspace/session';
  import type { WorkspaceSession } from './lib/workspace/session';

  // The window's native close guard is installed before any editable UI opens.
  sealSaveAdmission();
  const backend: Backend = createBackend();
  const projectController = createProjectController(backend, canAutoNavigate);
  const projectState = projectController.state;
  const canCreateProject = projectController.canCreateProject;
  const extractions = createExtractScan(backend, projectController.discardTemporaryProject, message => showToast(message, 'error'));
  const extractState = extractions.state;
  const projectExports = createProjectExports(backend, queueToast, showToast);
  const pendingExports = projectExports.pending;
  let stopExtractJobs: UnlistenFn | undefined;
  let pendingAnalysisTab: { requestId: string; projectId: string; kind: 'group' | 'nearby' } | null = null;
  const cancelAnalysisTab = () => {
    if (!pendingAnalysisTab) return;
    const { requestId } = pendingAnalysisTab;
    pendingAnalysisTab = null;
    void backend.cancelRequest(requestId).catch(() => {});
  };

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
  });

  let sidebarOpen = true;
  let sidebarOwner: string | symbol = Symbol();
  // Repeated selections of one case share the same pending detail read.
  const claimSidebar = (owner: string | symbol = Symbol()) => (sidebarOwner = owner);
  let sidebar: Sidebar | null = null;
  let deleteCandidate: { id: string; name: string } | null = null;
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
  $: workspaceBlocked = !closeReady || closing || tabCloseBusy || Boolean(deleteCandidate);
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
    if (event.key === 'Escape') fileDrop.clear();
    if (sidebarOpen && !workspaceBlocked && sidebar?.handleKeyboard(event)) return;
    if ((tabCloseBusy || sidebarOpen) && isHistoryShortcut(event)) {
      // Global history shortcuts can otherwise bypass the inert workspace.
      event.preventDefault();
      event.stopImmediatePropagation();
    }
  };
  $: if (closing) fileDrop.clear();
  $: if (closing) deleteCandidate = null;
  const sessions = new Map<string, WorkspaceSession>();
  const pendingDeletions = new Set<string>();
  $: openProjects = $projectState.openProjectIds.flatMap((id) => {
    const project = $projectState.projects.find((item) => item.meta.id === id);
    return project ? [project] : [];
  });
  $: for (const id of sessions.keys()) {
    if (!$projectState.openProjectIds.includes(id) && !pendingDeletions.has(id)) sessions.delete(id);
  }

  const retainSession = (session: WorkspaceSession) => {
    if ($projectState.openProjectIds.includes(session.projectId) || pendingDeletions.has(session.projectId)) {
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

  function canAutoNavigate() {
    return !tabCloseBusy && header?.canAutoNavigate() !== false && activeView?.canAutoNavigate() !== false;
  }
  const canAutoOpenResult = () => !$projectState.creating && !$projectState.isLoadingDetail && canAutoNavigate();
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

  const requestDeleteProject = (projectId: string) => {
    if (editsBlocked() || deleteCandidate || $projectState.deletingProjectIds.includes(projectId)) return;
    if (projectId === $projectState.selectedProjectId && !canLeaveProject()) return;
    const project = $projectState.projects.find(project => project.meta.id === projectId);
    if (project) deleteCandidate = { id: projectId, name: project.meta.source_file_name || project.meta.name };
  };

  const confirmDeleteProject = () => {
    const candidate = deleteCandidate;
    deleteCandidate = null;
    if (candidate) void deleteProject(candidate.id);
  };

  const deleteProject = async (projectId: string) => {
    if (editsBlocked() || (projectId === $projectState.selectedProjectId && !canLeaveProject())) return;
    if ($extractState.pending?.request.projectId === projectId) extractions.cancel();
    if (pendingAnalysisTab?.projectId === projectId) cancelAnalysisTab();
    try {
      await acceptSave(async () => {
        captureActive();
        pendingDeletions.add(projectId);
        try {
          const result = await projectController.deleteProject(projectId, tick, {
            beforeRestoreSelection: () => {
              if (close.isBlocked() || deleteCandidate || activeView?.unsavedDraftMessage() || !canAutoNavigate()) return false;
              captureActive();
              return true;
            },
          });
          sessions.delete(projectId);
          showToast(result?.adjacentLoadFailed ? 'Project deleted. Could not open the next tab.' : 'Project deleted.',
            result?.adjacentLoadFailed ? 'error' : 'success');
          await tick();
        } finally {
          pendingDeletions.delete(projectId);
        }
      });
    } catch (error) {
      console.error(error);
      const detail = errorMessage(error, '');
      showToast(detail ? `Failed to delete project. ${detail}` : 'Failed to delete project.', 'error');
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

  const handleSelectProject = async (projectId: string) => {
    if (editsBlocked() || (projectId !== $projectState.selectedProjectId && !canLeaveProject())) return;
    const owner = sidebarOpen ? claimSidebar(projectId) : null;
    try {
      await acceptSave(async () => {
        captureActive();
        await readProject(async () => {
          const ready = await projectController.selectProject(projectId);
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
    if (pendingAnalysisTab?.projectId === projectId) cancelAnalysisTab();
    if ($projectState.temporaryProjectIds.includes(projectId)) {
      pendingDeletions.add(projectId);
      try { await projectController.deleteProject(projectId, tick, { selectAdjacent }); }
      finally { pendingDeletions.delete(projectId); }
    } else {
      const outgoing = $projectState.selectedProjectId === projectId ? activeView : null;
      await readProject(() => {
        const closing = projectController.closeProject(projectId, selectAdjacent);
        if (!$projectState.openProjectIds.includes(projectId)) outgoing?.markTabViewSaved();
        return closing;
      }, 'Failed to load the next project.');
    }
    sessions.delete(projectId);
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
    if (targets.includes(pendingAnalysisTab?.projectId ?? '')) cancelAnalysisTab();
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

  const startExtraction = async (intent: ExtractIntent) => {
    if (editsBlocked()) return;
    try {
      await acceptSave(async () => {
        const result = await extractions.start(intent);
        if (!result) return;
        if (!closeReady || close.isBlocked()) { await projectController.discardTemporaryProject(result.meta.id); return; }
        await projectController.adoptTemporaryProject(result, false);
        const resultId = result.meta.id;
        if (!close.isBlocked() && !$projectState.selectedProjectId && canAutoOpenResult() &&
          $projectState.openProjectIds.includes(resultId) &&
          !await readProject(() => projectController.selectProject(resultId), 'Failed to open the extracted CSV.')) return;
        showToast(`Extracted CSV ready: ${result.meta.source_file_name || result.meta.name}`);
      });
    } catch (error) { showToast(errorMessage(error, 'Could not start extraction.'), 'error'); }
  };

  const openAnalysisTab = async (
    projectId: string,
    kind: 'group' | 'nearby',
    openResult: (requestId: string) => Promise<ProjectSummary>,
  ) => {
    if (editsBlocked() || !$projectState.openProjectIds.includes(projectId)) return;
    if (pendingAnalysisTab) {
      showToast('Wait for the current results tab to finish opening.', 'error');
      return;
    }
    const requestId = crypto.randomUUID();
    const current = () => pendingAnalysisTab?.requestId === requestId;
    const failure = kind === 'nearby' ? 'Could not open nearby events.' : 'Could not open group results.';
    pendingAnalysisTab = { projectId, requestId, kind };
    try {
      await acceptSave(async () => {
        const result = await openResult(requestId).catch(error => {
          if (current()) showToast(errorMessage(error, failure), 'error');
          return null;
        });
        if (!result) return;
        if (!current() || appDestroyed || !closeReady || close.isBlocked() || !$projectState.openProjectIds.includes(projectId)) {
          await projectController.discardTemporaryProject(result.meta.id);
          return;
        }
        // From publication onward, the result tab owns its own detail read.
        pendingAnalysisTab = null;
        await projectController.adoptTemporaryProject(result, false);
        if (appDestroyed || close.isBlocked()) return;
        const activate = $projectState.selectedProjectId === projectId
          && !activeView?.unsavedDraftMessage() && canAutoOpenResult();
        if (activate) {
          captureActive();
          await readProject(() => projectController.selectProject(result.meta.id), failure);
        } else showToast(kind === 'nearby' ? 'Nearby events opened in a new tab.' : 'Group results opened in a new tab.');
      });
    } catch (error) {
      showToast(errorMessage(error, failure), 'error');
    } finally {
      if (current()) pendingAnalysisTab = null;
    }
  };
  const startGroupResults = (args: OpenGroupCsvArgs) =>
    openAnalysisTab(args.projectId, 'group', requestId => backend.openGroupCsv({ ...args, requestId }));
  const startNearbyResults = (args: NearbyIntent) =>
    openAnalysisTab(args.projectId, 'nearby', requestId => backend.openNearbyCsv({ ...args, requestId }));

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
      projects={$projectState.projects.filter(project => !$projectState.temporaryProjectIds.includes(project.meta.id))}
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
      pendingRestoreAnnotations={$projectState.pendingRestoreAnnotations}
      pendingImportOptions={$projectState.pendingImportOptions}
      importProgress={$projectState.importProgress}
      importFailures={$projectState.importFailures}
      canCreateProject={$canCreateProject}
      on:descriptionChange={(e) => projectController.setPendingDescription(e.detail)}
      on:delimiterChange={(e) => projectController.setPendingDelimiter(e.detail.path, e.detail.delimiter)}
      on:restoreAnnotationsChange={(e) => projectController.setPendingRestoreAnnotations(e.detail)}
      on:importOptionsChange={(e) => projectController.setPendingImportOptions(e.detail)}
      on:selectProject={(e) => handleSelectProject(e.detail)}
      on:deleteProject={(e) => requestDeleteProject(e.detail)}
      on:pickCsv={pickCsv}
      on:createProject={createProject}
      on:cancelImport={cancelImport}
      on:loadProjects={refreshRecent}
      on:close={() => closeSidebar()}
    />
  {/if}

  <div class="workspace-surface" inert={sidebarOpen}>
    <Header bind:this={header} {backend} projectDetail={$projectState.projectDetail} on:menuClick={() => { if (!editsBlocked()) sidebarOpen = true; }} on:refreshClick={handleRefreshRequest} />
    <ProjectTabs bind:this={projectTabs} projects={openProjects} selectedProjectId={$projectState.selectedProjectId}
      temporaryProjectIds={$projectState.temporaryProjectIds} busy={tabCloseBusy}
      on:select={(event) => handleSelectProject(event.detail)} on:close={(event) => handleCloseTab(event.detail)}
      on:keyboardClose={(event) => handleCloseTab(event.detail, true)}
      on:closeOthers={(event) => void handleCloseTabs(event.detail)}
      on:closeRight={(event) => void handleCloseTabs(event.detail, true)} on:closeAll={() => void handleCloseTabs(null)} />

    <main class="app-main">
      {#if $projectState.selectedProjectId}
        {#if $projectState.isLoadingDetail}
          <div class="flex flex-1 items-center justify-center text-muted">
            Loading project…
          </div>
        {:else if $projectState.detailError}
          <div class="project-load-error" role="alert">
            <h2>Could not open project</h2>
            <p>{$projectState.detailError}</p>
            <button type="button" aria-label="Retry loading project" on:click={() => {
              const projectId = $projectState.selectedProjectId;
              if (projectId) void handleSelectProject(projectId);
            }}>Retry</button>
          </div>
        {:else if $projectState.projectDetail}
          {#key $projectState.selectedProjectId}
          <div class="flex-1 min-h-0" id={`project-panel-${$projectState.selectedProjectId}`} role="tabpanel" aria-labelledby={`project-tab-${$projectState.selectedProjectId}`}>
            <ProjectView
              bind:this={activeView}
              {backend}
              closing={closing || !closeReady}
              temporary={$projectState.temporaryProjectIds.includes($projectState.selectedProjectId)}
              projectDetail={$projectState.projectDetail}
              session={$projectState.retrySavedView ? null : sessions.get($projectState.selectedProjectId) ?? null}
              extractPending={$extractState.pending}
              openingGroupResults={pendingAnalysisTab !== null}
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
          <p>Open the project menu or import a CSV, JSON, or JSONL file to begin.</p>
        </div>
      {/if}
    </main>
  </div>
</div>

{#if deleteCandidate}
  <DeleteProjectDialog name={deleteCandidate.name} on:cancel={() => deleteCandidate = null} on:confirm={confirmDeleteProject} />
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
    {#if pendingAnalysisTab?.kind === 'nearby'}
      <div class="background-progress">
        <span role="status">Opening nearby events…</span>
        <button type="button" aria-label="Cancel opening nearby events" on:click={cancelAnalysisTab}>Cancel</button>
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
