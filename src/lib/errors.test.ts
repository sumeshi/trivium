import assert from "node:assert/strict";
import { test } from "node:test";

import { errorMessage, isJobLimitError } from "./errors.ts";

test("Tauri string errors are kept instead of becoming [object Object]", () => {
  assert.equal(errorMessage("Project not found."), "Project not found.");
  assert.equal(errorMessage(new Error("Disk full")), "Disk full");
  assert.equal(errorMessage(undefined, "Fallback"), "Fallback");
  assert.equal(errorMessage("", "Fallback"), "Fallback");
});

test("only engine concurrency-limit errors are retried", () => {
  const message = "Too many long-running operations. Wait for one to finish.";
  assert.equal(isJobLimitError(message), true);
  assert.equal(isJobLimitError(new Error(message)), true);
  assert.equal(isJobLimitError("Project not found."), false);
  assert.equal(isJobLimitError(undefined), false);
});
