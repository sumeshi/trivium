import { invoke } from "@tauri-apps/api/core";
import { errorMessage, rethrowStorageRejection } from "./errors.ts";
import { queueSaveError } from "./utils/toast.ts";
import { trackAcceptedSave } from "./workspace/saveDrain.ts";

const labels = {
  "theme.json": "theme",
  "appearance.json": "background settings",
  "table-text-size.json": "table text size",
};
type Preference = keyof typeof labels;

export function cachedPreference(key: string): string | null {
  try { return localStorage.getItem(key); } catch { return null; }
}

export async function readPreference(key: Preference, cacheKey: string): Promise<string | null> {
  let saved: string | null = null;
  try { saved = await invoke<string | null>("read_preference", { key }); } catch {}
  return saved ?? cachedPreference(cacheKey);
}

export function writePreference(key: Preference, text: string): Promise<void> {
  return invoke<void>("write_preference", { key, text }).catch(rethrowStorageRejection);
}

/** Track the raw write for close even when its live control has disappeared. */
export async function saveLivePreference(key: Preference, text: string): Promise<void> {
  try { await trackAcceptedSave(writePreference(key, text)); }
  catch (error) {
    queueSaveError(`Could not save ${labels[key]}. ${errorMessage(error)}`);
  }
}
