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

export function isResultChanged(error: unknown): boolean {
  return errorMessage(error) === "The current results changed. Refresh the table and try again.";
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
