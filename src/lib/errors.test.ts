import assert from "node:assert/strict";
import { test } from "node:test";

import {
  BulkPreviewStaleError,
  ERROR_MESSAGES,
  StorageRejectedError,
  errorMessage,
  importSourceErrorMessage,
  isBulkPreviewStale,
  requestsAnnotationRefresh,
  isJobCancelled,
  isJobLimitError,
  isMemoConflict,
  isResultChanged,
  isStorageRejected,
  rethrowStorageRejection,
} from "./errors.ts";

const wrapped = (cause: unknown) => new Error("Rules saved. Apply failed: context", { cause });

test("Tauri string errors are kept instead of becoming [object Object]", () => {
  assert.equal(errorMessage("Project not found."), "Project not found.");
  assert.equal(errorMessage(new Error("Disk full")), "Disk full");
  assert.equal(errorMessage(undefined, "Fallback"), "Fallback");
  assert.equal(errorMessage("", "Fallback"), "Fallback");
});

test("memo conflicts match the engine message, including a preserved cause", () => {
  const message = ERROR_MESSAGES.memoConflict;
  for (const error of [message, new Error(message), wrapped(new Error(message))]) {
    assert.equal(isMemoConflict(error), true);
  }
  for (const error of ["Project not found.", "The saved note changed.", undefined]) {
    assert.equal(isMemoConflict(error), false);
  }
});

test("bulk preview staleness and stale results match every current engine rejection", () => {
  for (const message of [
    ERROR_MESSAGES.previewTargetChanged,
    ERROR_MESSAGES.previewAnnotationsChanged,
  ]) {
    for (const error of [message, new Error(message), wrapped(new Error(message))]) {
      assert.equal(isBulkPreviewStale(error), true, message);
      assert.equal(isResultChanged(error), true, message);
    }
  }
  assert.equal(isBulkPreviewStale(new BulkPreviewStaleError("Target changed. Apply again.")), true);
  assert.equal(isBulkPreviewStale(ERROR_MESSAGES.currentResultsChanged), false);
});

test("result changes include annotation, result-token and selection staleness", () => {
  for (const message of [
    ERROR_MESSAGES.currentResultsChanged,
    ERROR_MESSAGES.selectionChanged,
    ERROR_MESSAGES.previewTargetChanged,
    ERROR_MESSAGES.previewAnnotationsChanged,
  ]) {
    for (const error of [message, new Error(message), wrapped(new Error(message))]) {
      assert.equal(isResultChanged(error), true, message);
    }
  }
  assert.equal(isResultChanged(new BulkPreviewStaleError("Target changed. Apply again.")), true);
  assert.equal(isResultChanged(wrapped(new BulkPreviewStaleError("Target changed. Apply again."))), true);
  for (const error of [
    "The source data changed. Run extraction again.",
    "This pattern changed. Reload patterns before editing it again.",
    ERROR_MESSAGES.memoConflict,
    undefined,
  ]) {
    assert.equal(isResultChanged(error), false, String(error));
  }
});

test("cancellation and capacity errors match current engine and desktop messages", () => {
  for (const error of [
    ERROR_MESSAGES.cancelled,
    new Error(ERROR_MESSAGES.cancelled),
    wrapped(new Error(ERROR_MESSAGES.cancelled)),
  ]) {
    assert.equal(isJobCancelled(error), true);
  }
  for (const error of ["Closing was cancelled.", "Preview cancelled.", ERROR_MESSAGES.operationQueueFull]) {
    assert.equal(isJobCancelled(error), false, error);
  }

  for (const message of [ERROR_MESSAGES.operationQueueFull, ERROR_MESSAGES.storageQueueFull]) {
    for (const error of [message, new Error(message), wrapped(new Error(message))]) {
      assert.equal(isJobLimitError(error), true, message);
    }
  }
  for (const error of ["Project not found.", "The operation queue is closed.", `Write failed: ${ERROR_MESSAGES.operationQueueFull}`, undefined]) {
    assert.equal(isJobLimitError(error), false, String(error));
  }
});

test("only marked storage rejections request an annotation refresh", () => {
  const rejection = "The annotation changed.";
  assert.equal(requestsAnnotationRefresh({ rejection, refreshAnnotations: true }), true);
  assert.equal(requestsAnnotationRefresh({ rejection }), false);
  assert.equal(requestsAnnotationRefresh({ refreshAnnotations: true }), false);
});

test("import source errors retain their own messages", () => {
  assert.equal(importSourceErrorMessage({ sourceError: "IOC CSV line 3: invalid flag" }), "IOC CSV line 3: invalid flag");
  for (const error of [null, undefined, "Import failed.", new Error("Import failed."), { sourceError: 1 }]) {
    assert.equal(importSourceErrorMessage(error), null);
  }
});

test("storage rejections preserve their message and classify expected failures", () => {
  assert.throws(
    () => rethrowStorageRejection({ rejection: "Enter a valid date/time format." }),
    error => error instanceof StorageRejectedError
      && error.message === "Enter a valid date/time format.",
  );
  assert.throws(
    () => rethrowStorageRejection({ rejection: "The date/time format changed. Reload the saved project before editing it again." }),
    error => error instanceof StorageRejectedError,
  );
  const rejection = new StorageRejectedError("Invalid format regex: bad");
  assert.equal(isStorageRejected(rejection), true);
  assert.equal(isStorageRejected(wrapped(rejection)), true);
  assert.equal(isStorageRejected("Unknown format token: q."), false);
  assert.equal(isStorageRejected("Invalid preset search columns."), false);
  assert.equal(isStorageRejected("Disk full."), false);
  assert.equal(errorMessage({ rejection: "Enter a valid date/time format." }), "Enter a valid date/time format.");
  assert.equal(isStorageRejected({ rejection: "Enter a valid date/time format." }), true);
  const plain = new Error("Disk full.");
  assert.throws(() => rethrowStorageRejection(plain), error => error === plain);
  const malformed = { rejection: 1 };
  assert.throws(() => rethrowStorageRejection(malformed), error => error === malformed);
});
