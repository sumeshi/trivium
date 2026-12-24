import { invoke } from "@tauri-apps/api/core";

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
  return invoke("write_preference", { key, text });
}
