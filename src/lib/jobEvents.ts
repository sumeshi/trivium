import { listen, type UnlistenFn } from "@tauri-apps/api/event";
import type { JobInfo, JobProgress } from "./types";

interface JobEventHandlers {
  onStarted?: (job: JobInfo) => void;
  onProgress?: (progress: JobProgress) => void;
  onFinished?: (job: JobInfo) => void;
}

export async function listenToJobEvents(handlers: JobEventHandlers): Promise<UnlistenFn> {
  const subscriptions: UnlistenFn[] = [];
  const dispose = () => subscriptions.splice(0).forEach(unlisten => unlisten());
  try {
    subscriptions.push(await listen<JobInfo>("trivium:job-started", event => handlers.onStarted?.(event.payload)));
    subscriptions.push(await listen<JobProgress>("trivium:job-progress", event => handlers.onProgress?.(event.payload)));
    subscriptions.push(await listen<JobInfo>("trivium:job-finished", event => handlers.onFinished?.(event.payload)));
    return dispose;
  } catch (error) {
    dispose();
    throw error;
  }
}
