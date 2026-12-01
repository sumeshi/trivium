import { writable } from "svelte/store";

export const toast = writable<{
  message: string;
  tone: "success" | "error";
} | null>(null);

let timer: ReturnType<typeof setTimeout> | undefined;

export function showToast(
  message: string,
  tone: "success" | "error" = "success"
) {
  clearTimeout(timer);
  toast.set({ message, tone });
  timer = setTimeout(() => {
    timer = undefined;
    toast.set(null);
  }, 3200);
}
