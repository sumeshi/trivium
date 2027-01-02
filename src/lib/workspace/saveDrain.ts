import { isExpectedStorageFailure } from "../errors.ts";

/** Accepted saves outlive components and tabs; closing drains this shared set. */
const pending = new Set<Promise<unknown>>();
let sealed = false;
let unreportedFailure = false;
let draining: Promise<void> | null = null;

/** Seal only after accepted flows and the final active-view flush have drained. */
export function sealSaveAdmission(): void {
  sealed = true;
}

/** A failed close keeps the app usable while the user checks or retries saves. */
export function reopenSaveAdmission(): void {
  sealed = false;
}

/** Track an already accepted callback without rejecting it after admission seals. */
export function trackAcceptedSave<T>(operation: Promise<T>, expectedFailure?: (error: unknown) => boolean): Promise<T> {
  pending.add(operation);
  void operation.then(
    () => { pending.delete(operation); },
    (error) => {
      if (!isExpectedStorageFailure(error, expectedFailure)) unreportedFailure = true;
      pending.delete(operation);
    },
  );
  return operation;
}

/** Gate at enqueue time. Its accepted callback may execute after admission seals. */
export function acceptSave<T>(start: () => Promise<T>, expectedFailure?: (error: unknown) => boolean): Promise<T> {
  if (sealed) return Promise.reject(new Error("The app is closing. Wait for it to finish saving."));
  let operation: Promise<T>;
  try {
    operation = start();
  } catch (error) {
    operation = Promise.reject(error);
  }
  return trackAcceptedSave(operation, expectedFailure);
}

/** Wait for an accepted picker or validation, and track its actual writes separately. */
export function acceptSavePreparation<T>(start: () => Promise<T>): Promise<T> {
  return acceptSave(start, () => true);
}

/** Wait every accepted save/export, including work owned by closed tabs. */
export function flushAllSaves(): Promise<void> {
  return draining ??= drainSaves().finally(() => { draining = null; });
}

async function drainSaves(): Promise<void> {
  while (pending.size > 0) await Promise.allSettled([...pending]);
  if (unreportedFailure) {
    unreportedFailure = false;
    throw new Error("A save or export failed. Check your changes before closing again.");
  }
}
