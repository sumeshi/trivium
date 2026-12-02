import { invoke } from "@tauri-apps/api/core";

type Preference = "theme.json" | "appearance.json" | "table-text-size.json";

export function readPreference(key: Preference): Promise<string | null> {
  return invoke("read_preference", { key });
}

export function writePreference(key: Preference, text: string): Promise<void> {
  return invoke("write_preference", { key, text });
}
