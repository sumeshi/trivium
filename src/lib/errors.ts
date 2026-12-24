import { ERROR_MESSAGES } from "./generated/engine.ts";
export { ERROR_MESSAGES };

const BULK_PREVIEW_STALE_MESSAGES = new Set<string>([
  ERROR_MESSAGES.previewTargetChanged,
  ERROR_MESSAGES.previewAnnotationsChanged,
]);
const RESULT_CHANGED_MESSAGES = new Set<string>([
  ERROR_MESSAGES.currentResultsChanged,
  ERROR_MESSAGES.selectionChanged,
]);
const JOB_LIMIT_MESSAGES = new Set<string>([
  ERROR_MESSAGES.operationQueueFull,
  ERROR_MESSAGES.storageQueueFull,
]);

/** One error-normalization rule for Tauri's string rejections and JS errors. */
function rejectionMessage(error: unknown): string | null {
  if (typeof error !== "object" || error === null) return null;
  for (const key of ["rejection", "catalogError"] as const) {
    const value = (error as Record<string, unknown>)[key];
    if (typeof value === "string" && value.trim().length > 0) return value;
  }
  return null;
}

export function errorMessage(error: unknown, fallback = "Operation failed."): string {
  if (typeof error === "string" && error.trim().length > 0) {
    return error;
  }
  if (error instanceof Error && error.message) {
    return error.message;
  }
  return rejectionMessage(error) ?? fallback;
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

export class StorageRejectedError extends Error {}

export function rethrowStorageRejection(error: unknown): never {
  const message = rejectionMessage(error);
  if (message !== null) throw new StorageRejectedError(message);
  throw error;
}

const STORAGE_REJECTION_MESSAGES = new Set<string>([
  "Project not found.",
  "Column not found.",
  "Choose a regular file as the output destination.",
  "Unsupported view state version.",
  "View row is outside the supported range.",
  "View column widths must be positive.",
  "Duplicate view column.",
  "Invalid preset search columns.",
  "Invalid preset column order.",
  "Invalid preset column widths.",
]);
const STORAGE_REJECTION_PREFIXES = [
  "The description changed.",
  "The date/time format changed.",
  "Overwrite confirmation required: ",
  "Choose a different file name: ",
  "Unknown view column: ",
  "Duplicate view column.",
  "Invalid column format. ",
  "Invalid grouping settings ",
  "View condition must be ",
  "Existing view state is ",
  "Unknown preset search column: ",
  "Preset search column ",
];

export function isStorageRejected(error: unknown): boolean {
  return matchesError(error, (current, message) =>
    current instanceof StorageRejectedError
    || STORAGE_REJECTION_MESSAGES.has(message)
    || STORAGE_REJECTION_PREFIXES.some(prefix => message.startsWith(prefix)));
}

const DATE_TIME_FORMAT_REJECTION_MESSAGES = new Set<string>([
  "Enter a valid date/time format.",
  "Include yyyy, MM, and dd in the format.",
  "Column not found.",
  "Project not found.",
]);
const DATE_TIME_FORMAT_REJECTION_PREFIXES = [
  "Unknown format token: ",
  "The format repeats the ",
  "Include HH and mm together",
  "Close the quoted literal",
  "The date/time format changed.",
];

export function isDateTimeFormatRejection(error: unknown): boolean {
  return matchesError(error, (current, message) =>
    current instanceof StorageRejectedError
    || DATE_TIME_FORMAT_REJECTION_MESSAGES.has(message)
    || DATE_TIME_FORMAT_REJECTION_PREFIXES.some(prefix => message.startsWith(prefix)));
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
