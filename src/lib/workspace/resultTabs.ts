import { get, writable } from 'svelte/store';
import type { NearbyIntent } from '../analysis/nearbyEvents';
import type { Backend, OpenGroupCsvArgs } from '../backend';
import { errorMessage } from '../errors.ts';
import type { OpenLogsPayload } from '../generated/engine';
import { createExtractScan } from '../patterns/extractScan.ts';
import type { ExtractIntent } from '../patterns/extractTypes';
import type { createProjectController } from '../stores/projects';
import type { ProjectSummary } from '../types';
import { showToast } from '../utils/toast.ts';
import { acceptSave } from './saveDrain.ts';

type Pending = {
  requestId: string;
  projectId: string;
  label: 'group results' | 'log results' | 'nearby events';
  canActivate: () => boolean;
};

interface Navigation {
  editsBlocked(): boolean;
  closing(): boolean;
  canActivate(): boolean;
  captureActive(): void;
  readProject(read: () => Promise<boolean>, fallback: string): Promise<boolean>;
}

export function createResultTabs(backend: Backend, projects: ReturnType<typeof createProjectController>, nav: Navigation) {
  const pending = writable<Pending | null>(null);
  const report = (message: string) => showToast(message, 'error');
  const extractions = createExtractScan(backend, projects.discardTemporaryProject, report);
  const isOpen = (id: string) => get(projects.state).openProjectIds.includes(id);

  function cancelAnalysisTab() {
    const job = get(pending);
    if (!job) return;
    pending.set(null);
    void backend.cancelRequest(job.requestId).catch(() => {});
  }

  async function publish(result: ProjectSummary, source: Pending | null) {
    const id = result.meta.id;
    if (nav.closing() || (source && (get(pending) !== source || !isOpen(source.projectId)))) {
      await projects.discardTemporaryProject(id);
      return;
    }
    // After publication the new tab owns its detail read.
    if (source) pending.set(null);
    await projects.adoptTemporaryProject(result, false);
    if (nav.closing() || !isOpen(id)) return;
    const selected = get(projects.state).selectedProjectId;
    const activate = source ? selected === source.projectId && source.canActivate() : !selected && nav.canActivate();
    if (activate) {
      if (source) nav.captureActive();
      const failure = source ? `Could not open ${source.label}.` : 'Failed to open the extracted CSV.';
      if (!await nav.readProject(() => projects.selectProject(id), failure)) return;
    } else if (source) {
      showToast(`Opened ${source.label} in a new tab.`);
    }
    if (!source) showToast(`Extracted CSV ready: ${result.meta.source_file_name || result.meta.name}`);
  }

  async function startExtraction(intent: ExtractIntent) {
    if (nav.editsBlocked()) return;
    try {
      await acceptSave(async () => {
        const result = await extractions.start(intent);
        if (result) await publish(result, null);
      });
    } catch (error) { report(errorMessage(error, 'Could not start extraction.')); }
  }

  async function open(projectId: string, label: Pending['label'], generate: (id: string) => Promise<ProjectSummary>) {
    if (nav.editsBlocked() || !isOpen(projectId)) return;
    if (get(pending)) return report('Wait for the current results tab to finish opening.');
    const failure = `Could not open ${label}.`;
    const job = { projectId, label, requestId: crypto.randomUUID(), canActivate: projects.navigationGuard(nav.canActivate) };
    pending.set(job);
    try {
      await acceptSave(async () => {
        const result = await generate(job.requestId).catch(error => {
          if (get(pending) === job) report(errorMessage(error, failure));
          return null;
        });
        if (result) await publish(result, job);
      });
    } catch (error) {
      report(errorMessage(error, failure));
    } finally {
      if (get(pending) === job) pending.set(null);
    }
  }

  return {
    extractions, pendingAnalysisTab: { subscribe: pending.subscribe }, cancelAnalysisTab, startExtraction,
    startGroupResults: (args: OpenGroupCsvArgs) =>
      open(args.projectId, 'group results', requestId => backend.openGroupCsv({ ...args, requestId })),
    openLogResults: (args: OpenLogsPayload) =>
      open(args.projectId, 'log results', requestId => backend.openLogsCsv({ ...args, requestId })),
    startNearbyResults: (args: NearbyIntent) =>
      open(args.projectId, 'nearby events', requestId => backend.openNearbyCsv({ ...args, requestId })),
  };
}
