import { errorMessage } from "./errors.ts";
import { createLatestRequest } from "./utils/latestRequest.ts";

/**
 * Whether an auxiliary panel should send its request.
 *
 * Closed panels must not read data. The function is pure so the gate can be
 * tested without mounting a Svelte component.
 */
export type PanelRequestState = {
  open: boolean;
  projectId: string;
  column: string;
};

export const shouldRequestPanel = ({
  open,
  projectId,
  column,
}: PanelRequestState): boolean => open && projectId.length > 0 && column.length > 0;

export function createPanelRequest(setStatus: (loading: boolean, error: string) => void) {
  const latest = createLatestRequest();
  return {
    invalidate: latest.invalidate,
    dispose: latest.dispose,
    async run<T>(load: (current: () => boolean) => Promise<T>, apply: (result: T) => void) {
      const ticket = latest.next();
      const current = () => latest.isCurrent(ticket);
      setStatus(true, "");
      try {
        const result = await load(current);
        if (current()) apply(result);
      } catch (error) {
        if (current()) setStatus(false, errorMessage(error));
        return;
      }
      if (current()) setStatus(false, "");
    },
  };
}
