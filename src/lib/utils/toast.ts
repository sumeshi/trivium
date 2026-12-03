import { writable } from "svelte/store";

interface ToastMessage {
  message: string;
  tone: "success" | "error";
}

export const toast = writable<ToastMessage | null>(null);

const queued: ToastMessage[] = [];
let activeQueued: ToastMessage | undefined;
let timer: ReturnType<typeof setTimeout> | undefined;

function display(entry: ToastMessage, queuedMessage = false): void {
  clearTimeout(timer);
  activeQueued = queuedMessage ? entry : undefined;
  timer = setTimeout(() => {
    const next = queued.shift();
    if (next) display(next, true);
    else {
      activeQueued = undefined;
      timer = undefined;
      toast.set(null);
    }
  }, 3200);
  toast.set(entry);
}

export function showToast(message: string, tone: ToastMessage["tone"] = "success"): void {
  // Immediate feedback can interrupt a completion without discarding it.
  if (activeQueued) queued.unshift(activeQueued);
  display({ message, tone });
}

export function queueToast(message: string, tone: ToastMessage["tone"]): void {
  const entry = { message, tone };
  if (timer === undefined) display(entry, true);
  else queued.push(entry);
}
