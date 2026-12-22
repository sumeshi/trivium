/**
 * Tracks a monotonically increasing request ticket and whether it is still
 * current. Components use one instance per independently loading panel.
 */
export type LatestRequest = {
  next(): number;
  isCurrent(ticket: number): boolean;
  invalidate(): void;
  dispose(): void;
};

export function createLatestRequest(cancel?: () => void): LatestRequest {
  let ticket = 0;
  let alive = true;
  const next = () => {
    ticket += 1;
    cancel?.();
    return ticket;
  };
  return {
    next,
    isCurrent(candidate: number) {
      return alive && candidate === ticket;
    },
    invalidate: next,
    dispose() {
      alive = false;
      next();
    },
  };
}
