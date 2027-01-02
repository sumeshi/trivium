import { acceptSave } from "../workspace/saveDrain.ts";
import { ERROR_MESSAGES, isExpectedStorageFailure, isJobCancelled, isResultChanged } from "../errors.ts";

interface AnnotationQueue {
  tail: Promise<void>;
  lastWrite?: Promise<void>;
  filterWrites: number;
  rollbacks: number;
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
    queue = { tail: idle, filterWrites: 0, rollbacks: 0, failures: 0, acknowledgedFailures: 0 };
    queues.set(projectId, queue);
  }
  return queue;
}

function releaseIfIdle(id: string, queue: AnnotationQueue) {
  if (queue.tail === idle && queue.failures === queue.acknowledgedFailures && queues.get(id) === queue) queues.delete(id);
}

function reserve(projectId: string, queue: AnnotationQueue, done: Promise<void>) {
  queue.tail = done;
  void done.then(() => {
    if (queue.lastWrite === done) queue.lastWrite = undefined;
    if (queue.tail !== done) return;
    queue.tail = idle;
    releaseIfIdle(projectId, queue);
  });
}

export function hasPendingFilterWrites(projectId: string): boolean {
  return (queues.get(projectId)?.filterWrites ?? 0) > 0;
}

export function queueAnnotationWrite<T>(
  projectId: string, write: () => Promise<T>,
  { expectedFailure, affectsFilters = true, optimistic = false }: {
    expectedFailure?: (error: unknown) => boolean;
    affectsFilters?: boolean;
    optimistic?: boolean;
  } = {},
): Promise<T> {
  return acceptSave(() => {
    const queue = queueFor(projectId);
    if (affectsFilters) queue.filterWrites++;
    const result = queue.tail.then(async () => {
      try {
        return await write();
      } catch (error) {
        if (!isExpectedStorageFailure(error, expectedFailure)) queue.failures++;
        else if (optimistic) queue.rollbacks++;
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
  return acceptSave(() => reserveAnnotationRead([projectId], read, "Export", signal), error =>
    error instanceof AnnotationSaveBlockedError || isJobCancelled(error) || isResultChanged(error));
}

export type AnnotationReadLabel = "Extraction" | "Grouping" | "Nearby events" | "Log results" | "Project" | "Bookmark jump" | "Bookmarks" | "Tags";

function checkpoint(id: string, queue: AnnotationQueue) {
  return { id, queue, acknowledgedFailures: queue.acknowledgedFailures, rollbacks: queue.rollbacks };
}

function pendingSources(projectIds: readonly string[]) {
  return [...new Set(projectIds)].flatMap(id => {
    const queue = queues.get(id);
    return queue ? [checkpoint(id, queue)] : [];
  });
}

function checkAnnotationFailures(
  sources: ReadonlyArray<ReturnType<typeof checkpoint>>,
  label: AnnotationReadLabel | "Export",
): void {
  // Reads can refresh after a rollback. A pending export would write values the user did not see.
  const failed = sources.filter(({ queue, acknowledgedFailures, rollbacks }) =>
    queue.failures > acknowledgedFailures || (label === "Export" && queue.rollbacks !== rollbacks));
  if (!failed.length) return;
  for (const { id, queue } of failed) {
    queue.acknowledgedFailures = queue.failures;
    releaseIfIdle(id, queue);
  }
  throw new AnnotationSaveBlockedError(`${label} stopped because an annotation could not be saved. Check the annotations before retrying the ${label.toLowerCase()}.`);
}

/** Cover the dialog and file picker before the export joins the write queue. */
export function captureExportCheck(projectId: string) {
  const sources = pendingSources([projectId]);
  return () => checkAnnotationFailures(sources, "Export");
}

/** Reserve all sources together, after earlier saves and before later edits. */
export function queueAnnotationRead<T>(
  projectIds: readonly string[], read: () => Promise<T>, label: AnnotationReadLabel, signal?: AbortSignal,
): Promise<T> {
  return reserveAnnotationRead(projectIds, read, label, signal);
}

// Stop waiting without cancelling or overtaking the writes themselves.
function waitForRead(tails: Promise<void>[], signal?: AbortSignal) {
  if (signal?.aborted) return;
  const ready = Promise.all(tails);
  if (!signal || !tails.length) return ready;
  let cancel!: () => void;
  const cancelled = new Promise<void>(resolve => { cancel = resolve; });
  signal.addEventListener("abort", cancel, { once: true });
  return Promise.race([ready, cancelled]).finally(() => signal.removeEventListener("abort", cancel));
}

async function reserveAnnotationRead<T>(
  projectIds: readonly string[], read: () => Promise<T>, label: AnnotationReadLabel | "Export",
  signal?: AbortSignal,
): Promise<T> {
  let release!: () => void;
  const done = new Promise<void>(resolve => { release = () => resolve(); });
  const sources = [...new Set(projectIds)].map(id => {
    const queue = queueFor(id);
    const { tail } = queue;
    reserve(id, queue, tail.then(() => done));
    return { ...checkpoint(id, queue), tail };
  });
  try {
    await waitForRead(sources.map(source => source.tail), signal);
    if (signal?.aborted) throw new Error(ERROR_MESSAGES.cancelled);
    checkAnnotationFailures(sources, label);
    // Once dispatched, exports keep their reservation until the file write finishes.
    if (label !== "Export") signal?.addEventListener("abort", release, { once: true });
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
  const sources = pendingSources(projectIds);
  await waitForRead(sources.map(({ id }) => waitForQueue(id, "lastWrite")), signal);
  if (signal?.aborted) throw new Error(ERROR_MESSAGES.cancelled);
  if (isActive && !isActive()) return;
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
