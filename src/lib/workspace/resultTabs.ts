import { get, writable } from 'svelte/store';
import type { LogOrigins } from '../analysis/logs';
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

const labels = {
  group: { failed: 'Could not open group results.', ready: 'Group results opened in a new tab.' },
  logs: { failed: 'Could not open log results.', ready: 'Log results opened in a new tab.' },
  nearby: { failed: 'Could not open nearby events.', ready: 'Nearby events opened in a new tab.' },
};

type Pending = { requestId: string; projectId: string; kind: keyof typeof labels };

interface Navigation {
  editsBlocked(): boolean;
  closing(): boolean;
  canActivate(): boolean;
  captureActive(): void;
  readProject(read: () => Promise<unknown>, fallback: string): Promise<boolean>;
}

export function createResultTabs(backend: Backend, projects: ReturnType<typeof createProjectController>, nav: Navigation) {
  const pending = writable<Pending | null>(null);
  const logOrigins = new Map<string, LogOrigins>();
  const report = (message: string) => showToast(message, 'error');
  const extractions = createExtractScan(backend, projects.discardTemporaryProject, report);
  const isOpen = (id: string) => get(projects.state).openProjectIds.includes(id);

  function cancelAnalysisTab() {
    const job = get(pending);
    if (!job) return;
    pending.set(null);
    void backend.cancelRequest(job.requestId).catch(() => {});
  }

  async function publish(result: ProjectSummary, source: Pending | null, origin?: LogOrigins) {
    const id = result.meta.id;
    if (nav.closing() || (source && (get(pending) !== source || !isOpen(source.projectId)))) {
      await projects.discardTemporaryProject(id);
      return;
    }
    // After publication the new tab owns its detail read.
    if (source) pending.set(null);
    await projects.adoptTemporaryProject(result, false);
    if (nav.closing() || !isOpen(id)) return;
    if (origin) logOrigins.set(id, origin);
    const selected = get(projects.state).selectedProjectId;
    const activate = source ? selected === source.projectId : !selected;
    if (activate && nav.canActivate()) {
      if (source) nav.captureActive();
      const failure = source ? labels[source.kind].failed : 'Failed to open the extracted CSV.';
      if (!await nav.readProject(() => projects.selectProject(id), failure)) return;
    } else if (source) {
      showToast(labels[source.kind].ready);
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

  async function open(projectId: string, kind: Pending['kind'], generate: (id: string) => Promise<ProjectSummary>,
    origin?: LogOrigins) {
    if (nav.editsBlocked() || !isOpen(projectId)) return;
    if (get(pending)) return report('Wait for the current results tab to finish opening.');
    const job = { projectId, kind, requestId: crypto.randomUUID() };
    pending.set(job);
    try {
      await acceptSave(async () => {
        const result = await generate(job.requestId).catch(error => {
          if (get(pending) === job) report(errorMessage(error, labels[kind].failed));
          return null;
        });
        if (result) await publish(result, job, origin);
      });
    } catch (error) {
      report(errorMessage(error, labels[kind].failed));
    } finally {
      if (get(pending) === job) pending.set(null);
    }
  }

  return {
    extractions, logOrigins, pendingAnalysisTab: { subscribe: pending.subscribe }, cancelAnalysisTab, startExtraction,
    startGroupResults: (args: OpenGroupCsvArgs) =>
      open(args.projectId, 'group', requestId => backend.openGroupCsv({ ...args, requestId })),
    openLogResults: (args: OpenLogsPayload) =>
      open(args.projectId, 'logs', requestId => backend.openLogsCsv({ ...args, requestId }), args.logs[0].time
        ? { timeline: new Map(args.logs.map(log => [log.name, log.projectId])) }
        : { source: args.logs[0].projectId }),
    startNearbyResults: (args: NearbyIntent) =>
      open(args.projectId, 'nearby', requestId => backend.openNearbyCsv({ ...args, requestId }), { source: args.projectId }),
  };
}
