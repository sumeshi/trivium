import { acceptSave } from "../workspace/saveDrain.ts";
import { ERROR_MESSAGES, isExpectedStorageFailure, isJobCancelled, isResultChanged } from "../errors.ts";

interface AnnotationQueue {
  tail: Promise<void>;
  lastWrite?: Promise<void>;
  filterWrites: number;
  failures: number;
  acknowledgedFailures: number;
}

const queues = new Map<string, AnnotationQueue>();
const idle = Promise.resolve();

/** A read/export stopped because an earlier annotation write failed. */
class AnnotationSaveBlockedError extends Error {}

function queueFor(projectId: string): AnnotationQueue {
  let queue = queues.get(projectId);
  if (!queue) {
    queue = { tail: idle, filterWrites: 0, failures: 0, acknowledgedFailures: 0 };
    queues.set(projectId, queue);
  }
  return queue;
}

function reserve(projectId: string, queue: AnnotationQueue, done: Promise<void>) {
  queue.tail = done;
  void done.then(() => {
    if (queue.lastWrite === done) queue.lastWrite = undefined;
    if (queue.tail !== done) return;
    queue.tail = idle;
    if (queues.get(projectId) === queue && queue.failures === queue.acknowledgedFailures) queues.delete(projectId);
  });
}

export function hasPendingFilterWrites(projectId: string): boolean {
  return (queues.get(projectId)?.filterWrites ?? 0) > 0;
}

/** Snapshot only the writes already accepted, without consuming save failures. */
export function pendingAnnotationWrite(projectId: string): Promise<void> | undefined {
  return queues.get(projectId)?.lastWrite;
}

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
    const result = queue.tail.then(async () => {
      try {
        return await write();
      } catch (error) {
        if (!isExpectedStorageFailure(error, expectedFailure)) queue.failures += 1;
        throw error;
      } finally {
        if (affectsFilters) queue.filterWrites--;
      }
    });
    queue.lastWrite = result.then(() => {}, () => {});
    reserve(projectId, queue, queue.lastWrite);
    return result;
  }, expectedFailure);
}

export function queueAfterAnnotationWrites<T>(projectId: string, read: () => Promise<T>, signal?: AbortSignal): Promise<T> {
  return acceptSave(() => reserveAnnotationRead([projectId], read, "Export", signal, false), error =>
    error instanceof AnnotationSaveBlockedError || isJobCancelled(error) || isResultChanged(error));
}

export type AnnotationReadLabel = "Extraction" | "Grouping" | "Nearby events" | "Log results" | "Project" | "Bookmark jump" | "Bookmarks";

function checkAnnotationFailures(
  sources: ReadonlyArray<{ queue: AnnotationQueue; acknowledgedFailures: number }>,
  label: AnnotationReadLabel | "Export",
): void {
  const failed = sources.filter(({ queue, acknowledgedFailures }) => queue.failures > acknowledgedFailures);
  if (!failed.length) return;
  for (const { queue } of failed) queue.acknowledgedFailures = queue.failures;
  throw new AnnotationSaveBlockedError(`${label} stopped because an annotation could not be saved. Check the annotations before retrying the ${label.toLowerCase()}.`);
}

/** Reserve all sources together, after earlier saves and before later edits. */
export function queueAnnotationRead<T>(
  projectIds: readonly string[], read: () => Promise<T>, label: AnnotationReadLabel, signal?: AbortSignal,
): Promise<T> {
  return reserveAnnotationRead(projectIds, read, label, signal, true);
}

async function reserveAnnotationRead<T>(
  projectIds: readonly string[], read: () => Promise<T>, label: AnnotationReadLabel | "Export",
  signal: AbortSignal | undefined, releaseOnCancel: boolean,
): Promise<T> {
  let release!: () => void;
  const done = new Promise<void>(resolve => { release = () => resolve(); });
  const sources = [...new Set(projectIds)].map(id => {
    const queue = queueFor(id);
    const { tail, acknowledgedFailures } = queue;
    reserve(id, queue, tail.then(() => done));
    return { queue, tail, acknowledgedFailures };
  });
  // A cancelled analysis may still return a temporary file for its owner to discard.
  // Only exports must keep their reservation through the actual file write.
  if (releaseOnCancel) signal?.addEventListener("abort", release, { once: true });
  try {
    await Promise.all(sources.map(source => source.tail));
    if (signal?.aborted) throw new Error(ERROR_MESSAGES.cancelled);
    checkAnnotationFailures(sources, label);
    return await read();
  } finally {
    signal?.removeEventListener("abort", release);
    release();
  }
}

export function forgetAnnotationWrites(projectId: string): void {
  queues.delete(projectId);
}

/** Wait for writes and reject once if an annotation write failed since it was last acknowledged. */
export async function awaitAnnotationWritesChecked(
  projectIds: readonly string[], label: AnnotationReadLabel, signal?: AbortSignal,
  isActive?: () => boolean,
): Promise<void> {
  const ids = [...new Set(projectIds)];
  const sources = ids.flatMap(id => {
    const queue = queues.get(id);
    return queue ? [{ id, queue, acknowledgedFailures: queue.acknowledgedFailures }] : [];
  });
  await Promise.all(sources.map(({ id }) => waitForQueue(id, "lastWrite")));
  if (signal?.aborted) throw new Error(ERROR_MESSAGES.cancelled);
  if (isActive && !isActive()) return;
  for (const { id, queue } of sources) {
    if (queue.tail === idle && queues.get(id) === queue) queues.delete(id);
  }
  checkAnnotationFailures(sources, label);
}

/** Deletion also waits for active snapshots, without acknowledging prior failures. */
export function drainAnnotationsForDeletion(projectId: string): Promise<void> {
  return waitForQueue(projectId, "tail");
}

async function waitForQueue(projectId: string, key: "tail" | "lastWrite"): Promise<void> {
  let pending = queues.get(projectId)?.[key];
  while (pending) {
    await pending;
    const latest = queues.get(projectId)?.[key];
    if (latest === pending) return;
    pending = latest;
  }
}
