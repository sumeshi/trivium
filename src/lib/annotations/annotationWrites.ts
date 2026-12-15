import { acceptSave } from "../workspace/saveDrain.ts";
import { isJobCancelled, isResultChanged } from "../errors.ts";

interface AnnotationQueue {
  tail: Promise<unknown>;
  filterWrites: number;
  failures: number;
  acknowledgedFailures: number;
}

/** Pending annotations outlive a tab; failed saves remain visible to an export. */
const pendingWrites = new Map<string, AnnotationQueue>();

function queueFor(projectId: string): AnnotationQueue {
  let queue = pendingWrites.get(projectId);
  if (!queue) {
    queue = { tail: Promise.resolve(), filterWrites: 0, failures: 0, acknowledgedFailures: 0 };
    pendingWrites.set(projectId, queue);
  }
  return queue;
}

function enqueue<T>(projectId: string, queue: AnnotationQueue, operation: () => Promise<T>): Promise<T> {
  const next = queue.tail.catch(() => {}).then(operation);
  queue.tail = next;
  void next.finally(() => {
    if (queue.tail !== next || pendingWrites.get(projectId) !== queue) return;
    if (queue.failures === queue.acknowledgedFailures) pendingWrites.delete(projectId);
    else queue.tail = Promise.resolve(); // Keep only the failure counters, not its error/stack.
  }).catch(() => {});
  return next;
}

export function hasPendingFilterWrites(projectId: string): boolean {
  return (pendingWrites.get(projectId)?.filterWrites ?? 0) > 0;
}

/** Preserve mutation order within a case without blocking another case. */
export function queueAnnotationWrite<T>(
  projectId: string, write: () => Promise<T>,
  { expectedFailure, affectsFilters = true }: {
    expectedFailure?: (error: unknown) => boolean;
    affectsFilters?: boolean;
  } = {},
): Promise<T> {
  return acceptSave(() => {
    const queue = queueFor(projectId);
    if (affectsFilters) queue.filterWrites++;
    return enqueue(projectId, queue, async () => {
      try {
        return await write();
      } catch (error) {
        if (!expectedFailure?.(error)) queue.failures += 1;
        throw error;
      } finally {
        if (affectsFilters) queue.filterWrites--;
      }
    });
  }, expectedFailure);
}

/** A strict snapshot runs after earlier saves and before later ones. */
export function queueAfterAnnotationWrites<T>(projectId: string, read: () => Promise<T>, cancelled?: () => boolean): Promise<T> {
  return acceptSave(() => queueSnapshot(projectId, read, "Export", cancelled),
    error => isJobCancelled(error) || isResultChanged(error));
}

/** A cancellable analysis shares the snapshot order without becoming a save. */
export type AnnotationReadLabel = "Extraction" | "Grouping" | "Nearby events";

export function queueAnnotationRead<T>(
  projectId: string, read: () => Promise<T>, cancelled: () => boolean, label: AnnotationReadLabel = "Extraction",
): Promise<T> {
  return queueSnapshot(projectId, read, label, cancelled);
}

function queueSnapshot<T>(projectId: string, read: () => Promise<T>, label: "Export" | AnnotationReadLabel, cancelled?: () => boolean): Promise<T> {
  const queue = queueFor(projectId);
  const acknowledgedAtRequest = queue.acknowledgedFailures;
  return enqueue(projectId, queue, async () => {
    // A dismissed scan cannot show a warning or acknowledge a failed write.
    if (cancelled?.()) throw new Error("Cancelled.");
    if (queue.failures > acknowledgedAtRequest) {
      // Every snapshot requested before this warning must stop. A fresh explicit
      // retry may use the confirmed state after the user has checked it.
      queue.acknowledgedFailures = queue.failures;
      throw new Error(`${label} stopped because an annotation could not be saved. Check the annotations before retrying the ${label.toLowerCase()}.`);
    }
    return read();
  });
}

/** A successfully deleted case no longer needs its remembered save failures. */
export function forgetAnnotationWrites(projectId: string): void {
  pendingWrites.delete(projectId);
}

/** A newly mounted case must not query a snapshot older than its pending edits. */
export async function waitForAnnotationWrites(projectId: string): Promise<void> {
  let pending = pendingWrites.get(projectId)?.tail;
  while (pending) {
    await pending.catch(() => {});
    const latest = pendingWrites.get(projectId)?.tail;
    if (latest === pending) return;
    pending = latest;
  }
}
