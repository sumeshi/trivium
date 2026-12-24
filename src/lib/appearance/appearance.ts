import { invoke } from "@tauri-apps/api/core";
import { readPreference, writePreference } from "../preferences.ts";
import { get, writable } from "svelte/store";
import { acceptSave, trackAcceptedSave } from "../workspace/saveDrain.ts";
import { DEFAULT_WALLPAPER, parseWallpaperImage, parseWallpaperSettings } from "./appearanceModel.ts";
import type { WallpaperImage, WallpaperSettings } from "./appearanceModel";

const KEY = "trivium:wallpaper";
let settingsRevision = 0;
let enabledRevision = 0;
let pendingWrite = Promise.resolve();
let pendingImage = Promise.resolve();
let scheduled: { settings: WallpaperSettings; timer: ReturnType<typeof setTimeout>; release: () => void; operation: Promise<void> } | null = null;
export const wallpaper = writable<{ settings: WallpaperSettings; image: WallpaperImage | null }>({ settings: { ...DEFAULT_WALLPAPER }, image: null });
export const wallpaperWarning = writable("");
class WallpaperSourceError extends Error {}

function rethrowWallpaperImportError(error: unknown): never {
  if (typeof error === "object" && error !== null && "sourceError" in error &&
    typeof error.sourceError === "string") {
    throw new WallpaperSourceError(error.sourceError);
  }
  throw error;
}

function cacheSettings(settings: WallpaperSettings) {
  try { localStorage.setItem(KEY, JSON.stringify(settings)); } catch {}
}

export async function initWallpaper() {
  const atStart = ++settingsRevision;
  // Load preferences and the image before any later image replacement, which
  // inherits the current settings when it commits.
  const operation = pendingImage.then(async () => {
    let saved: WallpaperSettings | null = null;
    try {
      await pendingWrite;
      saved = parseWallpaperSettings(await readPreference("appearance.json"));
    } catch {}
    if (atStart === settingsRevision) {
      let cached: WallpaperSettings | null = null;
      if (saved) cacheSettings(saved);
      else {
        try { cached = parseWallpaperSettings(localStorage.getItem(KEY)); } catch {}
      }
      const settings = saved ?? cached ?? { ...DEFAULT_WALLPAPER };
      wallpaper.update(current => ({ ...current, settings }));
    }

    let image: WallpaperImage | null = null;
    try {
      const loaded = await invoke<WallpaperImage | null>("load_wallpaper");
      image = loaded ? parseWallpaperImage(loaded) : null;
      wallpaperWarning.set("");
    } catch { wallpaperWarning.set("Could not load the background image. Choose it again or remove it."); }
    wallpaper.update(current => ({ ...current, image }));
  });
  pendingImage = operation.catch(() => {});
  await operation;
}
function writeSettings(settings: WallpaperSettings) {
  return writePreference("appearance.json", JSON.stringify(settings, null, 2));
}
function persist(settings: WallpaperSettings, coalesce = false) {
  cacheSettings(settings);
  if (coalesce && scheduled) {
    scheduled.settings = settings;
    clearTimeout(scheduled.timer);
    scheduled.timer = setTimeout(scheduled.release, 100);
    return scheduled.operation;
  }
  let operation: Promise<void>;
  if (coalesce) {
    let release!: () => void;
    const ready = new Promise<void>(resolve => { release = resolve; });
    const entry = { settings, release, timer: setTimeout(release, 100), operation: Promise.resolve() };
    operation = pendingWrite.then(async () => {
      await ready;
      if (scheduled === entry) scheduled = null;
      await writeSettings(entry.settings);
    });
    entry.operation = operation; scheduled = entry;
  } else {
    // An image commit is an ordering boundary. Later slider input must queue
    // after it, rather than updating an older slot ahead of this snapshot.
    if (scheduled) {
      clearTimeout(scheduled.timer);
      scheduled.release();
      scheduled = null;
    }
    operation = pendingWrite.then(() => writeSettings(settings));
  }
  trackAcceptedSave(operation);
  pendingWrite = operation.catch(() => {});
  return operation;
}
export function setWallpaperSettings(next: WallpaperSettings): Promise<void> {
  const checked = parseWallpaperSettings(next);
  if (!checked) return Promise.reject(new Error("Invalid background settings."));
  return acceptSave(() => {
    if (checked.enabled !== get(wallpaper).settings.enabled) enabledRevision += 1;
    settingsRevision += 1; wallpaper.update(value => ({ ...value, settings: checked }));
    return persist(checked, true);
  });
}
export function importWallpaper(path: string): Promise<void> {
  return acceptSave(() => {
    const enabledAtStart = enabledRevision;
    // Commit each managed-file response in request order, including an earlier
    // successful import followed by a failed one. Settings edits stay independent.
    const operation = pendingImage.then(async () => {
      const image = parseWallpaperImage(await invoke("import_wallpaper", { path }).catch(rethrowWallpaperImportError));
      const current = get(wallpaper).settings;
      const settings = { ...current, enabled: enabledAtStart === enabledRevision ? true : current.enabled };
      wallpaper.set({ settings, image }); wallpaperWarning.set("");
      await persist(settings);
    });
    pendingImage = operation.catch(() => {});
    return operation;
  }, error => error instanceof WallpaperSourceError);
}
export function clearWallpaper(): Promise<void> {
  return acceptSave(() => {
    const enabledAtStart = enabledRevision;
    const operation = pendingImage.then(async () => {
      await invoke("clear_wallpaper");
      const current = get(wallpaper).settings;
      const settings = { ...current, enabled: enabledAtStart === enabledRevision ? false : current.enabled };
      wallpaper.set({ settings, image: null }); wallpaperWarning.set("");
      await persist(settings);
    });
    pendingImage = operation.catch(() => {});
    return operation;
  });
}
