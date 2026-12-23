/** Fixed engine and desktop rejection messages used for control flow. */
export const ERROR_MESSAGES = {
  memoConflict: "The saved note changed. Review it before saving again.",
  previewTargetChanged: "Target changed; preview again.",
  previewAnnotationsChanged: "Annotations changed; preview again.",
  currentResultsChanged: "The current results changed. Refresh the table and try again.",
  annotationsChanged: "Annotations changed. Refresh the results and try again.",
  selectionChanged: "Selected rows are no longer in the current result. Select again.",
  cancelled: "Cancelled.",
  operationQueueFull: "The operation queue is full. Wait for an operation to finish.",
  storageQueueFull: "The storage queue is full. Wait for a save to finish.",
} as const;

const BULK_PREVIEW_STALE_MESSAGES = new Set<string>([
  ERROR_MESSAGES.previewTargetChanged,
  ERROR_MESSAGES.previewAnnotationsChanged,
]);
const RESULT_CHANGED_MESSAGES = new Set<string>([
  ERROR_MESSAGES.currentResultsChanged,
  ERROR_MESSAGES.annotationsChanged,
  ERROR_MESSAGES.selectionChanged,
]);
const JOB_LIMIT_MESSAGES = new Set<string>([
  ERROR_MESSAGES.operationQueueFull,
  ERROR_MESSAGES.storageQueueFull,
]);

/** One error-normalization rule for Tauri's string rejections and JS errors. */
export function errorMessage(error: unknown, fallback = "Operation failed."): string {
  if (typeof error === "string" && error.trim().length > 0) {
    return error;
  }
  if (error instanceof Error && error.message) {
    return error.message;
  }
  return fallback;
}

function matchesError(error: unknown, predicate: (error: unknown, message: string) => boolean): boolean {
  const seen = new Set<unknown>();
  for (let current: unknown = error;
    current !== undefined && current !== null && !seen.has(current);) {
    seen.add(current);
    if (predicate(current, errorMessage(current, ""))) return true;
    current = typeof current === "object" && "cause" in current
      ? (current as { cause?: unknown }).cause
      : undefined;
  }
  return false;
}

export class CatalogRejectedError extends Error {}

export function rethrowCatalogError(error: unknown): never {
  if (typeof error === "object" && error !== null && "catalogError" in error
    && typeof error.catalogError === "string") {
    throw new CatalogRejectedError(error.catalogError);
  }
  throw error;
}

export function isMemoConflict(error: unknown): boolean {
  return matchesError(error, (_, message) => message === ERROR_MESSAGES.memoConflict);
}

export class BulkPreviewStaleError extends Error {}

export function isBulkPreviewStale(error: unknown): boolean {
  return matchesError(error, (current, message) =>
    current instanceof BulkPreviewStaleError || BULK_PREVIEW_STALE_MESSAGES.has(message));
}

export function isResultChanged(error: unknown): boolean {
  return matchesError(error, (current, message) =>
    current instanceof BulkPreviewStaleError ||
    BULK_PREVIEW_STALE_MESSAGES.has(message) ||
    RESULT_CHANGED_MESSAGES.has(message));
}

export function isJobCancelled(error: unknown): boolean {
  return matchesError(error, (_, message) => message === ERROR_MESSAGES.cancelled);
}

export function importSourceErrorMessage(error: unknown): string | null {
  return typeof error === "object" && error !== null && "sourceError" in error
    && typeof error.sourceError === "string" ? error.sourceError : null;
}

export class BulkUndoRejectedError extends Error {}

export function isBulkUndoRejected(error: unknown): boolean {
  return matchesError(error, current => current instanceof BulkUndoRejectedError);
}

export function isJobLimitError(error: unknown): boolean {
  return matchesError(error, (_, message) => JOB_LIMIT_MESSAGES.has(message));
}
