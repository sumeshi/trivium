import { errorMessage, isResultChanged } from "./errors.ts";
import { createLatestRequest } from "./utils/latestRequest.ts";

export function createPanelRequest(
  setStatus: (loading: boolean, error: string) => void,
  refreshResult?: () => void,
) {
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
        if (current()) {
          setStatus(false, errorMessage(error));
          if (isResultChanged(error)) refreshResult?.();
        }
        return;
      }
      if (current()) setStatus(false, "");
    },
  };
}
