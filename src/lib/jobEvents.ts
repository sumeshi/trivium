import { listen, type UnlistenFn } from "@tauri-apps/api/event";
import type { JobInfo, JobProgress } from "./types";

interface JobEventHandlers {
  started: (job: JobInfo) => void;
  progress: (progress: JobProgress) => void;
}

export async function listenToJobEvents(handlers: JobEventHandlers): Promise<UnlistenFn> {
  const subscriptions: UnlistenFn[] = [];
  const dispose = () => subscriptions.splice(0).forEach(unlisten => unlisten());
  try {
    subscriptions.push(await listen<JobInfo>("trivium:job-started", event => handlers.started(event.payload)));
    subscriptions.push(await listen<JobProgress>("trivium:job-progress", event => handlers.progress(event.payload)));
    return dispose;
  } catch (error) {
    dispose();
    throw error;
  }
}
