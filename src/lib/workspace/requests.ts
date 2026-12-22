import type { Backend } from "../backend";

type RequestBackend = Pick<Backend, "cancelRequest">;
type PendingRequest = { id: string; backend: RequestBackend; onCancel?: () => void };

/** Own native read jobs independently of a component's rendered DOM. */
export function createOwnedRequests() {
  const pending = new Map<string, PendingRequest>();
  let disposed = false;

  const cancel = async (entry: PendingRequest) => {
    entry.onCancel?.();
    try {
      await entry.backend.cancelRequest(entry.id);
    } catch {
      // A transport can already be gone during application teardown.
    }
  };

  const cancelAll = () => {
    for (const entry of pending.values()) void cancel(entry);
    pending.clear();
  };

  async function run<T>(key: string, backend: RequestBackend, work: (requestId: string) => Promise<T>,
    onCancel?: () => void): Promise<T> {
    if (disposed) throw new Error("Read request scope is disposed.");
    const previous = pending.get(key);
    if (previous) void cancel(previous);
    const entry = { id: crypto.randomUUID(), backend, onCancel };
    pending.set(key, entry);
    try {
      return await work(entry.id);
    } finally {
      if (pending.get(key) === entry) pending.delete(key);
    }
  }

  return {
    run,
    // Free a caller's slot without waiting for a cancelled IPC reply.
    runUntilCancelled<T>(key: string, backend: RequestBackend, work: (requestId: string) => Promise<T>) {
      return new Promise<T | undefined>((resolve, reject) => {
        run(key, backend, work, () => resolve(undefined)).then(resolve, reject);
      });
    },
    cancel(key: string) {
      const entry = pending.get(key);
      if (entry) { void cancel(entry); pending.delete(key); }
    },
    cancelAll,
    dispose() {
      if (disposed) return;
      disposed = true;
      cancelAll();
    },
  };
}
