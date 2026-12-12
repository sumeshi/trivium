import { get, writable } from "svelte/store";
import type { Backend, ExportProjectArgs } from "./backend";
import { errorMessage, isJobCancelled } from "./errors.ts";
import type {
  ExportOptions,
  ExportSnapshot,
} from "./components/project_view/state";

const padNumber = (value: number) => value.toString().padStart(2, "0");

/** Timestamped, filesystem-safe default name shown by the save dialog. */
export function exportFileName(projectStem: string, date = new Date()): string {
  const stem = projectStem || "trivium-export";
  const timestamp = `${date.getFullYear()}${padNumber(date.getMonth() + 1)}${padNumber(
    date.getDate()
  )}-${padNumber(date.getHours())}${padNumber(date.getMinutes())}${padNumber(
    date.getSeconds()
  )}`;
  return `${timestamp}_trivium_${stem}.csv`;
}

/**
 * Builds the IPC payload from the frozen export snapshot. Selection ids are
 * sent only for the selected scope; output columns only when requested.
 * Search scope remains `searchColumns`, never the output columns.
 */
export function buildExportArgs(
  projectId: string,
  snapshot: ExportSnapshot,
  options: ExportOptions,
  destination: string
): ExportProjectArgs {
  return {
    projectId,
    destination,
    scope: options.scope,
    ...(options.scope === "filtered" && snapshot.resultToken ? { expectedResultToken: snapshot.resultToken } : {}),
    search: snapshot.search,
    searchColumns: snapshot.searchColumns,
    condition: snapshot.condition,
    flagFilter: snapshot.flagFilter,
    bookmarkedOnly: snapshot.bookmarkedOnly,
    sortKey: snapshot.sortKey,
    sortDirection: snapshot.sortDirection,
    ...(options.scope === "selected"
      ? { rowIndices: snapshot.rowIndices }
      : {}),
    ...(options.columns ? { columns: options.columns } : {}),
    includeAnnotations: options.includeAnnotations,
  };
}

type PendingExport = {
  requestId: string;
  projectId: string;
  sourceName: string;
  cancelling: boolean;
};

/** The app owns accepted exports so their progress survives tab changes. */
export function createProjectExports(
  backend: Pick<Backend, "exportProject" | "cancelOperation">,
  notify: (message: string, tone: "success" | "error") => void,
  notifyCancelError = notify,
) {
  const pending = writable<PendingExport[]>([]);

  async function start(args: ExportProjectArgs, sourceName: string): Promise<void> {
    if (get(pending).some(task => task.projectId === args.projectId)) return;
    const requestId = crypto.randomUUID();
    pending.update(tasks => [...tasks, { requestId, projectId: args.projectId, sourceName, cancelling: false }]);
    try {
      const result = await backend.exportProject({ ...args, requestId });
      const warnings = result.warnings.length ? ` ${result.warnings.join(" ")}` : "";
      const count = `${result.rows.toLocaleString()} ${result.rows === 1 ? "row" : "rows"}`;
      notify(`Exported ${count} to CSV for ${sourceName}.${warnings}`, "success");
    } catch (error) {
      if (!isJobCancelled(error)) {
        const detail = errorMessage(error, "");
        const message = `Failed to export CSV for ${sourceName}.`;
        notify(detail ? `${message} ${detail}` : message, "error");
      }
    } finally {
      pending.update(tasks => tasks.filter(task => task.requestId !== requestId));
    }
  }

  async function cancel(requestId: string): Promise<void> {
    const task = get(pending).find(item => item.requestId === requestId);
    if (!task || task.cancelling) return;
    const setCancelling = (cancelling: boolean) => pending.update(tasks => tasks.map(item =>
      item.requestId === requestId ? { ...item, cancelling } : item));
    setCancelling(true);
    try {
      await backend.cancelOperation(requestId);
    } catch (error) {
      if (!get(pending).some(item => item.requestId === requestId)) return;
      setCancelling(false);
      notifyCancelError(errorMessage(error, "Could not cancel CSV export."), "error");
    }
  }

  return { pending: { subscribe: pending.subscribe }, start, cancel };
}
