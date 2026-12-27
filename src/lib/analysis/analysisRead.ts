import type { AnalysisQuery, Backend } from "../backend";
import type { LoadProjectResponse } from "../types";
import type { WorkspaceController } from "../workspace/controller";
import { createPanelRequest } from "../panelRequest.ts";

export function analysisKey(
  detail: LoadProjectResponse | null, filters: string, query: AnalysisQuery, annotationRevision: number, inputs: unknown,
  numericInputs?: number | Record<string, number> | null,
) {
  const meta = detail?.project.meta;
  const scope = JSON.stringify([meta?.id, meta?.datetime_formats ?? {}, query.sortKey, query.sortDirection,
    query.expectedResultToken, annotationRevision, inputs]);
  return { filters, scope, numbers: JSON.stringify(numericInputs) };
}

type Key = ReturnType<typeof analysisKey>;
type Run = <T>(read: (requestId: string) => Promise<T>, apply: (result: T) => void) => Promise<void>;
type Load = (api: Backend, run: Run) => Promise<void>;

export function createAnalysisRead(
  workspace: Pick<WorkspaceController, "createReadScope" | "requestAnnotationRefresh">,
  setStatus: (loading: boolean, error: string) => void,
  clear: (sameScope: boolean) => void,
) {
  const reads = workspace.createReadScope();
  let active: { api: Backend; key: Key; load: Load | string } | null = null;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let pending = false;
  const status = (busy: boolean, message: string) => {
    pending = busy;
    setStatus(busy, message);
  };
  const request = createPanelRequest(status, workspace.requestAnnotationRefresh);
  const matchesScope = (key: Key) => active?.key.scope === key.scope && active.key.filters === key.filters;

  function cancel() {
    clearTimeout(timer);
    request.invalidate();
    reads.cancelAll();
  }

  function start() {
    if (!active || typeof active.load === "string") return;
    clearTimeout(timer);
    const { api, load } = active;
    void load(api, (read, apply) => request.run(() => reads.run("analysis", api, read), apply));
  }

  return {
    update(api: Backend | null, ready: boolean, key: Key, load: Load | string, reusable = false) {
      if (!api || !ready) {
        // A table refresh can reuse a finished scan if the result key stays the same.
        if (!active || (api && !pending)) return;
        active = null;
        clear(false);
        cancel();
        status(false, "");
        return;
      }
      const sameScope = active?.api === api && matchesScope(key);
      if (sameScope && active?.key.numbers === key.numbers) return;
      active = { api, key, load };
      if (pending) cancel();
      if (sameScope && reusable) return status(false, "");
      clear(sameScope);
      if (typeof load === "string") status(false, load);
      else if (sameScope) {
        status(true, "");
        timer = setTimeout(start, 160);
      } else start();
    },
    matchesScope,
    retry: start,
    dispose() {
      clearTimeout(timer);
      active = null;
      request.dispose();
      reads.dispose();
    },
  };
}
