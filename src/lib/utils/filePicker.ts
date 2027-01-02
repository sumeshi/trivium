import { invoke } from "@tauri-apps/api/core";

type SingleImportKind = "theme" | "pattern" | "preset" | "iocs" | "wallpaper";
type ImportKind = SingleImportKind | "data";

/** Native selection grants access to each chosen path for the requested purpose. */
export function chooseImportFiles(kind: ImportKind): Promise<string[] | null> {
  return invoke("choose_import_files", { kind });
}

export async function chooseImportFile(kind: SingleImportKind): Promise<string | null> {
  return (await chooseImportFiles(kind))?.[0] ?? null;
}

export function forgetImportFile(kind: ImportKind, path: string): Promise<void> {
  return invoke<void>("forget_import_file", { kind, path }).catch(() => {});
}
