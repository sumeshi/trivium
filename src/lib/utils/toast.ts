import { writable } from "svelte/store";

interface ToastMessage {
  message: string;
  tone: "success" | "error";
}

export const toast = writable<ToastMessage | null>(null);

interface CloseWarning {
  projectId: string;
  message: string;
}

let queued: (ToastMessage & { closeWarning?: CloseWarning })[] = [];
let activeQueued: ToastMessage | undefined;
let timer: ReturnType<typeof setTimeout> | undefined;

export function clearToasts(): void {
  clearTimeout(timer);
  timer = undefined;
  activeQueued = undefined;
  queued.length = 0;
  toast.set(null);
}

function display(entry: ToastMessage, queuedMessage = false): void {
  clearTimeout(timer);
  activeQueued = queuedMessage ? entry : undefined;
  timer = setTimeout(() => {
    const next = queued.shift();
    if (next) display({ message: next.message, tone: next.tone }, true);
    else clearToasts();
  }, 3200);
  toast.set(entry);
}

export function showToast(message: string, tone: ToastMessage["tone"] = "success"): void {
  // Immediate feedback can interrupt a completion without discarding it.
  if (activeQueued) queued.unshift(activeQueued);
  display({ message, tone });
}

export function queueToast(message: string, tone: ToastMessage["tone"], closeWarning?: CloseWarning): void {
  const entry = { message, tone };
  if (timer === undefined) display(entry, true);
  else queued.push({ ...entry, closeWarning });
}

/** A save can settle after a tab switch or while another action reports success. */
export function queueSaveError(message: string, closeWarning?: CloseWarning): void {
  const same = (entry?: ToastMessage) => entry?.tone === "error" && entry.message === message;
  if (!same(activeQueued) && !queued.some(same)) queueToast(message, "error", closeWarning);
}

/** Hand off only warnings that have never reached the screen. */
export function takePendingCloseWarnings(targets?: ReadonlySet<string>): string[] {
  const warnings: string[] = [];
  queued = queued.filter(({ closeWarning }) => {
    if (!closeWarning || (targets && !targets.has(closeWarning.projectId))) return true;
    warnings.push(closeWarning.message);
    return false;
  });
  return warnings;
}
