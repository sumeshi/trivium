import { mkdir, readDir } from "@tauri-apps/plugin-fs";
import { cachedPreference, readPreference, saveLivePreference, writePreference } from "../preferences.ts";
import { invoke } from "@tauri-apps/api/core";
import { appLocalDataDir, join } from "@tauri-apps/api/path";
import { derived, get, writable } from "svelte/store";
import { createCachedTheme, createThemePreference, DEFAULT_THEME, EDITABLE_THEME_COLORS, getUserTheme, parseCachedThemePaint,
  parseSavedThemeReference, parseTheme, parseUserTheme, registerUserTheme, THEME_OPTIONS, THEME_PAINT_STORAGE_KEY,
  THEME_STORAGE_KEY, themeBase } from "./themeModel.ts";
import type { Theme, UserTheme } from "./themeModel.ts";
import { acceptSave, acceptSavePreparation, trackAcceptedSave } from "../workspace/saveDrain.ts";
import { rethrowStorageRejection } from "../errors.ts";
import { readImportText } from "../utils/boundedText.ts";
import { formatCount } from "../utils/formatCount.ts";
import { MAX_USER_THEMES } from "../generated/engine.ts";

const THEME_KEY = THEME_STORAGE_KEY;
const THEME_PAINT_KEY = THEME_PAINT_STORAGE_KEY;
let themeRevision = 0;
let explicitSelectionRevision = 0;
let previewOwner: number | null = null;
let writeIntent = 0;
let lastSelectedWrite = 0;
let catalogRevision = 0;
let catalogLoad = 0;
const themeSources = new Map<string, { text: string; revision: number }>();
const catalogIssues = writable({ invalid: [] as string[], message: "" });
let pendingWrite = Promise.resolve();
export const theme = writable<Theme>(DEFAULT_THEME);
export const themeOptions = writable<Array<{ value: Theme; label: string }>>([...THEME_OPTIONS]);
export const themeCatalogWarning = derived(catalogIssues, ({ invalid, message }) => [
  invalid.length ? `Could not load themes: ${invalid.join(", ")}` : "", message,
].filter(Boolean).join(" "));
export const themeSelectionWarning = writable("");

function applyThemeAttr(next: Theme) {
  applyDefinition(themeBase(next), getUserTheme(next)?.colors ?? {});
}
function selectTheme(next: Theme) {
  themeRevision += 1;
  previewOwner = null;
  themeSelectionWarning.set("");
  applyThemeAttr(next);
  theme.set(next);
}
function applyDefinition(base: UserTheme["base"], colors: UserTheme["colors"]) {
  const root = document.documentElement;
  for (const key of EDITABLE_THEME_COLORS) root.style.removeProperty(`--${key}`);
  root.setAttribute("data-theme", base);
  for (const [key, value] of Object.entries(colors)) root.style.setProperty(`--${key}`, value);
}
function updatedSince(filename: string, readAt: number) {
  return (themeSources.get(filename)?.revision ?? 0) > readAt;
}
function addCatalogTheme(definition: UserTheme, text: string, readAt?: number) {
  const value = `user:${definition.id}` as Theme;
  const filename = `${definition.id}.json`;
  if (readAt !== undefined && updatedSince(filename, readAt)) return;
  themeSources.set(filename, { text, revision: readAt ?? ++catalogRevision });
  registerUserTheme(definition);
  themeOptions.update(options => [...options.filter(option => option.value !== value), { value, label: definition.name }]);
  if (readAt === undefined) {
    catalogIssues.update(issues => ({ ...issues, invalid: issues.invalid.filter(name => name !== filename) }));
  }
}
function queueWrite(work: () => Promise<void>, expectedFailure?: (error: unknown) => boolean) {
  const write = pendingWrite.then(work);
  trackAcceptedSave(write, expectedFailure);
  pendingWrite = write.catch(() => {});
  return write;
}
async function themeFiles() {
  const directory = await join(await appLocalDataDir(), "themes");
  await mkdir(directory, { recursive: true });
  const names = (await readDir(directory))
    .filter(entry => entry.isFile && entry.name.endsWith(".json")).map(entry => entry.name);
  return { directory, names };
}
function parseManagedTheme(filename: string, text: string): UserTheme {
  const definition = parseUserTheme(text);
  if (filename !== `${definition.id}.json`) throw new Error("Theme ID does not match its filename.");
  return definition;
}
function cacheThemePreference(theme: Theme, preference: string) {
  try { localStorage.setItem(THEME_KEY, preference); } catch {}
  try { localStorage.setItem(THEME_PAINT_KEY, JSON.stringify(createCachedTheme(theme))); } catch {}
}
function hasMatchingCachedPaint(preference: string | null): boolean {
  const paint = parseCachedThemePaint(cachedPreference(THEME_KEY), cachedPreference(THEME_PAINT_KEY));
  return paint !== null && parseCachedThemePaint(preference, paint) !== null;
}

export async function initTheme() {
  const revision = ++themeRevision;
  explicitSelectionRevision += 1;
  previewOwner = null;
  const load = ++catalogLoad, readAt = catalogRevision;
  await pendingWrite;
  const raw = await readPreference("theme.json", THEME_KEY);
  const reference = parseSavedThemeReference(raw);
  const selectedFile = reference?.startsWith("user:") ? `${reference.slice(5)}.json` : null;
  const invalid: string[] = [];
  let catalogFailed = false;
  try {
    const { directory, names } = await themeFiles();
    names.sort((a, b) => a.localeCompare(b));
    const loadProfile = async (name: string) => {
      try {
        const text = await readImportText(await join(directory, name), "theme");
        const definition = parseManagedTheme(name, text);
        if (load === catalogLoad) addCatalogTheme(definition, text, readAt);
        return true;
      } catch {
        invalid.push(name);
        return false;
      }
    };
    const bounded = names.slice(0, MAX_USER_THEMES);
    let skipped = names.length - bounded.length;
    if (selectedFile && names.indexOf(selectedFile) >= MAX_USER_THEMES) {
      if (await loadProfile(selectedFile)) bounded.pop();
      else skipped--;
    }
    for (const name of bounded) await loadProfile(name);
    if (load === catalogLoad) {
      catalogIssues.set({
        invalid: invalid.filter(name => !updatedSince(name, readAt)),
        message: skipped ? `Skipped ${formatCount(skipped, "file")} beyond the ${MAX_USER_THEMES}-theme limit.` : "",
      });
    }
  } catch (error) {
    catalogFailed = true;
    if (load === catalogLoad) catalogIssues.set({
      invalid: [], message: error instanceof Error ? error.message : "Could not load custom themes.",
    });
  }
  if (revision !== themeRevision) return;
  const saved = parseTheme(reference);
  const next = saved ?? DEFAULT_THEME;
  // Keep matching paint for a custom theme whose file could not be checked.
  const unavailable = !saved && selectedFile && (catalogFailed || invalid.includes(selectedFile));
  if (!unavailable || !hasMatchingCachedPaint(raw)) {
    cacheThemePreference(next, JSON.stringify(createThemePreference(next)));
  }
  themeSelectionWarning.set(raw !== null && !saved ? "Could not load the selected theme. Using the default theme." : "");
  if (previewOwner === null) applyThemeAttr(next);
  theme.set(next);
}
function persistTheme(next: Theme) {
  const preference = JSON.stringify(createThemePreference(next), null, 2);
  cacheThemePreference(next, preference);
  const write = queueWrite(() => saveLivePreference("theme.json", preference));
  // Browser fallback remains usable; the raw failure stays in the close drain.
  return write.catch(() => {});
}
export function setTheme(next: Theme): Promise<void> {
  const selected = parseTheme(next);
  if (!selected) return Promise.resolve();
  return acceptSave(() => {
    explicitSelectionRevision += 1;
    selectTheme(selected);
    return persistTheme(selected);
  });
}
type ConfirmThemeReplacement = (name: string) => boolean | Promise<boolean>;

export function importThemeFile(path: string, confirmReplace: ConfirmThemeReplacement = () => false): Promise<Theme | null> {
  return acceptSavePreparation(async () => {
    const selectionRevision = explicitSelectionRevision, intent = ++writeIntent;
    const definition = parseUserTheme(await readImportText(path, "theme"));
    const saved = await storeUserTheme(definition, selectionRevision, intent, { confirmReplace });
    return saved ? `user:${definition.id}` as const : null;
  });
}

/** Serialize file admission and selection with the existing preference writer. */
async function storeUserTheme(
  definition: UserTheme, selectionRevision: number, intent: number,
  target: { id?: string; text?: string } | { confirmReplace: ConfirmThemeReplacement },
): Promise<boolean> {
  const value = `user:${definition.id}` as Theme;
  const preference = JSON.stringify(createThemePreference(value, definition), null, 2);
  let saved = false;
  let selected = false;
  let writingProfile = false;
  const maySelect = () => selectionRevision === explicitSelectionRevision && intent >= lastSelectedWrite;
  await queueWrite(async () => {
    let expected: string | null;
    if ("confirmReplace" in target) {
      const { directory, names } = await themeFiles();
      const filename = `${definition.id}.json`;
      expected = names.includes(filename) ? await readImportText(await join(directory, filename), "theme") : null;
      let name = getUserTheme(value)?.name;
      if (expected !== null) {
        try { name = parseManagedTheme(filename, expected).name; }
        catch { name = filename; }
      }
      if (name && !await target.confirmReplace(name)) return;
    } else {
      expected = target.id === definition.id ? target.text ?? null : null;
    }
    writingProfile = true;
    const text = JSON.stringify(definition, null, 2);
    await invoke("save_theme_profile", { id: definition.id, text, expected }).catch(rethrowStorageRejection);
    saved = true;
    // The profile is committed even if storing its selection later fails.
    addCatalogTheme(definition, text);
    if (!("confirmReplace" in target)) {
      target.id = definition.id;
      target.text = text;
    }
    // A different theme chosen during the write owns the selection, even if
    // this accepted save/import still completes its catalog entry.
    if (maySelect()) {
      try {
        await writePreference("theme.json", preference);
      } catch (error) {
        if (maySelect() && get(theme) === value) applyThemeAttr(value);
        throw new Error("Theme saved, but its selection preference could not be stored.", { cause: error });
      }
      selected = maySelect();
    }
  }, () => !writingProfile);
  if (selected && maySelect()) {
    lastSelectedWrite = intent;
    selectTheme(value);
    cacheThemePreference(value, preference);
  }
  return saved;
}

/** A preview changes paint only. Its owner can neither cancel nor save over a
 * later explicit theme choice, startup restore, or another editor preview. */
export function beginThemePreview() {
  const selectionRevision = ++explicitSelectionRevision;
  previewOwner = selectionRevision;
  let saving = false;
  const source = getUserTheme(get(theme));
  const target = { id: source?.id, text: source ? themeSources.get(`${source.id}.json`)?.text : undefined };
  applyThemeAttr(get(theme));
  const current = () => previewOwner === selectionRevision;
  return {
    apply(input: UserTheme): boolean {
      if (!current() || saving) return false;
      const definition = parseUserTheme(input);
      applyDefinition(definition.base, definition.colors);
      return true;
    },
    cancel(): void {
      if (!current()) return;
      previewOwner = null;
      explicitSelectionRevision += 1;
      applyThemeAttr(get(theme));
    },
    save(input: UserTheme): Promise<Theme> {
      if (!current()) return Promise.reject(new Error("The selected theme changed. Reopen the color editor."));
      if (saving) return Promise.reject(new Error("The theme is already being saved."));
      const definition = parseUserTheme(input);
      saving = true;
      return acceptSavePreparation(() => storeUserTheme(definition, selectionRevision, ++writeIntent, target))
        .then(() => `user:${definition.id}` as Theme).finally(() => { saving = false; });
    },
  };
}
