import { invoke } from "@tauri-apps/api/core";
import { errorMessage, isExpectedStorageFailure, rethrowStorageRejection } from "./errors.ts";
import { showToast } from "./utils/toast.ts";

type Preference = "theme.json" | "appearance.json" | "table-text-size.json";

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

/** Live preferences can outlast their dialog. Report each refused write once. */
export async function saveLivePreference(key: Preference, text: string): Promise<void> {
  try { await writePreference(key, text); }
  catch (error) {
    if (!isExpectedStorageFailure(error)) throw error;
    showToast(errorMessage(error, "Could not save this setting."), "error");
  }
}
