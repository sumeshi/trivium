import type { RowSelection } from "../table/selection";
import type { Backend } from "../backend";
import type { ViewState } from "../types";
import type { History } from "./viewState";
import { acceptSave } from "./saveDrain.ts";
import { errorMessage, isJobLimitError, isStorageRejected } from "../errors.ts";
import type { ExtractPanelState } from "../patterns/extractTypes";
import type { AnalysisInputs } from "../analysis/analysisInputs";

export interface WorkspaceViewport {
  top: number;
  height: number;
  rowHeight: number;
  totalRows: number;
}

export interface ViewWriter {
  revision: string | null;
  baseline?: string;
  rejected?: string;
}

export type ViewSaveNotice = (message: string, projectId: string, kind: "conflict" | "error") => void;
export interface ViewSaveFeedback {
  notify: ViewSaveNotice;
  notifyOnError?: boolean;
}

/** Inactive tabs retain controls and row IDs, never row data or page caches. */
export interface WorkspaceSession {
  projectId: string;
  view: ViewState;
  sourceColumns: readonly string[];
  rowSelection: RowSelection;
  selectionSignature: string;
  qualifiedSearch?: string;
  cancelledSearchPage?: number;
  history: History;
  scrollLeft: number;
  viewport?: WorkspaceViewport;
  writable: boolean;
  writer?: ViewWriter;
  saving?: Promise<void>;
  canReload?: boolean;
  extractPanel?: ExtractPanelState;
  analysisInputs?: AnalysisInputs;
}

export function matchesSavedView(writer: ViewWriter | undefined, state: ViewState) {
  return writer?.baseline === JSON.stringify(state);
}

const pendingSaves = new Map<string, Promise<void>>();

/** Serialize writes across old/new component instances for the same project. */
export function saveWorkspaceView(
  backend: Pick<Backend, "saveViewState">,
  projectId: string,
  state: ViewState,
  writer: ViewWriter = { revision: "missing" },
  feedback?: ViewSaveFeedback,
  signature = JSON.stringify(state),
): Promise<void> {
  return acceptSave(() => {
    const snapshot = structuredClone(state);
    const previous = pendingSaves.get(projectId) ?? Promise.resolve();
    const next = previous.catch(() => {}).then(async () => {
      if (writer.revision === null) return;
      writer.revision = await backend.saveViewState({ projectId, state: snapshot, expectedRevision: writer.revision });
      if (writer.revision === null) {
        feedback?.notify("View settings changed elsewhere. Close and reopen the tab to use the saved settings. Annotations still save normally.", projectId, "conflict");
      } else {
        writer.baseline = signature;
        writer.rejected = undefined;
      }
    });
    pendingSaves.set(projectId, next);
    void next.finally(() => {
      if (pendingSaves.get(projectId) === next) pendingSaves.delete(projectId);
    }).catch(() => {});
    return next;
  }).catch(error => {
    // An incomplete query can be edited again, but cannot be flushed by retrying close.
    const rejected = !isJobLimitError(error) && isStorageRejected(error);
    if (feedback && (rejected || feedback.notifyOnError)) feedback.notify(errorMessage(error, "View settings were not saved."), projectId, "error");
    if (!feedback || !rejected) throw error;
    writer.rejected = signature;
  });
}

/** A just-closed tab must not reload a file before its last save completes. */
export async function waitForWorkspaceSave(projectId: string, session?: WorkspaceSession | null): Promise<void> {
  let queued = pendingSaves.get(projectId);
  let saving = session?.saving;
  while (queued || saving) {
    await Promise.allSettled([queued, saving]);
    const next = pendingSaves.get(projectId);
    if (queued === next && saving === session?.saving) break;
    queued = next;
    saving = session?.saving;
  }
}
