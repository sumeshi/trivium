import { invoke } from "@tauri-apps/api/core";

export type SingleImportKind = "theme" | "pattern" | "preset" | "iocs" | "wallpaper";
export type ImportKind = SingleImportKind | "data";

/** Native file selection creates one purpose-scoped grant for the chosen path. */
export async function chooseImportFile(kind: SingleImportKind): Promise<string | null> {
  const selected = await invoke<string[] | string | null>("choose_import_files", { kind });
  if (!selected) return null;
  return Array.isArray(selected) ? selected[0] ?? null : selected;
}

/** Multi-file data selection creates purpose-scoped grants for every path. */
export async function chooseImportFiles(): Promise<string[] | null> {
  const selected = await invoke<string[] | string | null>("choose_import_files", { kind: "data" });
  if (!selected) return null;
  return Array.isArray(selected) ? selected : [selected];
}

export function forgetImportFile(kind: ImportKind, path: string): Promise<void> {
  return invoke<void>("forget_import_file", { kind, path }).catch(() => {});
}
