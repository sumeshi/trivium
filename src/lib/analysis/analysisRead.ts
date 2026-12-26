import type { AnalysisQuery, Backend } from "../backend";
import type { LoadProjectResponse } from "../types";
import type { WorkspaceController } from "../workspace/controller";
import { createPanelRequest } from "../panelRequest.ts";

export function analysisKey(
  detail: LoadProjectResponse | null, query: AnalysisQuery, annotationRevision: number, inputs: unknown,
) {
  const meta = detail?.project.meta;
  return JSON.stringify([meta?.id, meta?.datetime_formats ?? {}, query, annotationRevision, inputs]);
}

type Run = <T>(read: (requestId: string) => Promise<T>, apply: (result: T) => void) => Promise<void>;
type Load = (api: Backend, run: Run) => Promise<void> | string;

export function createAnalysisRead(
  workspace: Pick<WorkspaceController, "createReadScope" | "requestAnnotationRefresh">,
  setStatus: (loading: boolean, error: string) => void,
  clear: () => void,
) {
  const reads = workspace.createReadScope();
  let active: { api: Backend; key: string; load: Load } | null = null;
  let pending = false;
  const status = (busy: boolean, message: string) => {
    pending = busy;
    setStatus(busy, message);
  };
  const request = createPanelRequest(status, workspace.requestAnnotationRefresh);

  function cancel(message: string) {
    request.invalidate();
    reads.cancelAll();
    status(false, message);
  }

  function start() {
    if (!active) return;
    const { api, load } = active;
    clear();
    const result = load(api, (read, apply) => request.run(() => reads.run("analysis", api, read), apply));
    if (typeof result === "string") cancel(result);
  }

  return {
    update(api: Backend | null, ready: boolean, key: string, load: Load) {
      if (!api || !ready) {
        // A table refresh can reuse a finished scan if the result key stays the same.
        if (!active || (api && !pending)) return;
        active = null;
        clear();
        cancel("");
        return;
      }
      if (active?.api === api && active.key === key) return;
      active = { api, key, load };
      start();
    },
    matches: (key: string) => active?.key === key,
    retry: start,
    dispose() {
      active = null;
      request.dispose();
      reads.dispose();
    },
  };
}
