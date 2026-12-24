import { invoke } from "@tauri-apps/api/core";

type Preference = "theme.json" | "appearance.json" | "table-text-size.json";

export function cachedPreference(key: string): string | null {
  try { return localStorage.getItem(key); } catch { return null; }
}

export interface PreferenceRead {
  text: string | null;
  source: "native" | "cache" | "none";
  failed: boolean;
}

/** Keep a native read failure distinct from a successfully read value or missing file. */
export async function readPreferenceState(key: Preference, cacheKey: string): Promise<PreferenceRead> {
  let saved: string | null = null;
  let failed = false;
  try { saved = await invoke<string | null>("read_preference", { key }); } catch { failed = true; }
  if (saved !== null) return { text: saved, source: "native", failed: false };
  const cached = cachedPreference(cacheKey);
  if (cached !== null) return { text: cached, source: "cache", failed };
  return { text: null, source: "none", failed };
}

export async function readPreference(key: Preference, cacheKey: string): Promise<string | null> {
  return (await readPreferenceState(key, cacheKey)).text;
}

export function writePreference(key: Preference, text: string): Promise<void> {
  return invoke("write_preference", { key, text });
}
