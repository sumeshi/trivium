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

export class CatalogRejectedError extends Error {}

export function rethrowCatalogError(error: unknown): never {
  if (typeof error === "object" && error !== null && "catalogError" in error
    && typeof error.catalogError === "string") {
    throw new CatalogRejectedError(error.catalogError);
  }
  throw error;
}

export function isMemoConflict(error: unknown): boolean {
  return errorMessage(error) === "The saved note changed. Review it before saving again.";
}

export function isBulkPreviewStale(error: unknown): boolean {
  const message = errorMessage(error);
  return message === "Target changed; preview again." || message === "Annotations changed; preview again.";
}

export class BulkPreviewStaleError extends Error {}

export function isResultChanged(error: unknown): boolean {
  return error instanceof BulkPreviewStaleError || isBulkPreviewStale(error) ||
    errorMessage(error) === "Selected rows are no longer in the current result. Select again." ||
    errorMessage(error) === "The current results changed. Refresh the table and try again.";
}

export function isJobCancelled(error: unknown): boolean {
  return errorMessage(error) === "Cancelled.";
}

export function importSourceErrorMessage(error: unknown): string | null {
  return typeof error === "object" && error !== null && "sourceError" in error
    && typeof error.sourceError === "string" ? error.sourceError : null;
}

export class BulkUndoRejectedError extends Error {}

export function isBulkUndoRejected(error: unknown): boolean {
  return error instanceof BulkUndoRejectedError;
}

export function isJobLimitError(error: unknown): boolean {
  return errorMessage(error).includes("Too many long-running operations");
}
