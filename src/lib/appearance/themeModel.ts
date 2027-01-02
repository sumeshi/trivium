import { BUILTIN_THEMES } from "./themeCatalog.generated.ts";
import { MAX_THEME_BYTES } from "../generated/engine.ts";

export const DEFAULT_THEME = "light" as const;
export const MAX_THEME_NAME_LENGTH = 64;
export const THEME_STORAGE_KEY = "trivium:theme";
export const THEME_PAINT_STORAGE_KEY = "trivium:theme-paint";
type BuiltinTheme = (typeof BUILTIN_THEMES)[number]["id"];
export type Theme = BuiltinTheme | `user:${string}`;
export const THEME_OPTIONS = BUILTIN_THEMES.map(({ id, name }) => ({ value: id, label: name }));

// Opaque palette values keep fixed cells opaque. Geometry, fonts, semantic flag
// colours, URLs and CSS expressions are deliberately outside a user theme.
export const EDITABLE_THEME_COLORS = ["bg", "fg", "muted", "surface", "surface-weak", "surface-soft",
  "surface-strong", "border", "border-strong", "accent", "accent-contrast", "accent-border"] as const;
export type ThemeColor = (typeof EDITABLE_THEME_COLORS)[number];
export interface UserTheme {
  type: "trivium-theme";
  id: string;
  name: string;
  base: BuiltinTheme;
  colors: Partial<Record<ThemeColor, string>>;
}
interface CachedTheme {
  theme: Theme;
  base: BuiltinTheme;
  colors: Partial<Record<ThemeColor, string>>;
  revision?: string;
}
export function normalizeThemeHex(value: string): string | null {
  if (!/^#(?:[\da-f]{3}|[\da-f]{6})$/i.test(value)) return null;
  const hex = value.slice(1).toLowerCase();
  return "#" + (hex.length === 3 ? [...hex].map(character => character + character).join("") : hex);
}
const userThemes = new Map<string, UserTheme>();
const own = (value: object, key: string) => Object.prototype.hasOwnProperty.call(value, key);
const utf8 = new TextEncoder();
const THEME_REVISION_PATTERN = /^[\da-f]{16}$/;

function validThemeId(id: string): boolean {
  return /^[a-z0-9][a-z0-9_-]{0,63}$/.test(id)
    && !/^(?:con|prn|aux|nul|com[1-9]|lpt[1-9])$/.test(id)
    && !["__proto__", "constructor", "prototype"].includes(id);
}
function parseBuiltinTheme(value: unknown): BuiltinTheme | null {
  return BUILTIN_THEMES.some(definition => definition.id === value) ? value as BuiltinTheme : null;
}
export function parseTheme(value: unknown): Theme | null {
  if (parseBuiltinTheme(value)) return value as BuiltinTheme;
  return typeof value === "string" && value.startsWith("user:") && userThemes.has(value.slice(5)) ? value as Theme : null;
}
function parseColors(value: unknown): UserTheme["colors"] {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("Theme colors must be an object.");
  const colors: UserTheme["colors"] = {};
  for (const [key, color] of Object.entries(value)) {
    if (!EDITABLE_THEME_COLORS.includes(key as ThemeColor)) throw new Error(`Unsupported theme color: ${key}`);
    if (typeof color !== "string" || !/^#(?:[\da-f]{3}|[\da-f]{6})$/i.test(color)) throw new Error(`Use an opaque hex color for ${key}.`);
    colors[key as ThemeColor] = color.toLowerCase();
  }
  return colors;
}
export function parseUserTheme(value: unknown): UserTheme {
  if (typeof value === "string") {
    if (utf8.encode(value).length > MAX_THEME_BYTES) throw new Error(`Theme JSON must be ${MAX_THEME_BYTES / 1024} KiB or smaller.`);
    try { value = JSON.parse(value); } catch { throw new Error("Invalid theme JSON."); }
  }
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("Expected a Trivium theme.");
  const record = value as Record<string, unknown>;
  if (Object.keys(record).some(key => !["type", "id", "name", "base", "colors"].includes(key))
    || record.type !== "trivium-theme") throw new Error("Expected a Trivium theme.");
  if (typeof record.id !== "string" || !validThemeId(record.id)) throw new Error("Theme ID must use lowercase letters, digits, dashes or underscores and a regular filename.");
  if (typeof record.name !== "string" || !record.name.trim() || record.name.length > MAX_THEME_NAME_LENGTH) {
    throw new Error("Theme name must contain 1–" + MAX_THEME_NAME_LENGTH + " characters.");
  }
  const base = parseBuiltinTheme(record.base);
  if (!base) throw new Error("Choose an existing built-in theme as the base.");
  const colors = parseColors(record.colors);
  return { type: "trivium-theme", id: record.id, name: record.name.trim(), base, colors };
}
export function registerUserTheme(definition: UserTheme): Theme {
  const validated = parseUserTheme(definition);
  userThemes.set(validated.id, validated);
  return `user:${validated.id}`;
}
export function getUserTheme(value: Theme): UserTheme | null {
  return value.startsWith("user:") ? userThemes.get(value.slice(5)) ?? null : null;
}
export function themeBase(value: Theme): BuiltinTheme {
  return getUserTheme(value)?.base ?? parseBuiltinTheme(value) ?? DEFAULT_THEME;
}
export function themeDefinitionTokens(definition: UserTheme): Record<string, string> {
  const base = BUILTIN_THEMES.find(entry => entry.id === definition.base);
  return { ...(base?.tokens ?? {}), ...definition.colors };
}
export function themeTokens(value: Theme): Record<string, string> {
  const definition = BUILTIN_THEMES.find(definition => definition.id === themeBase(value))!;
  return { ...definition.tokens, ...getUserTheme(value)?.colors };
}
export function exportTheme(value: Theme, id: string): UserTheme {
  const existing = getUserTheme(value);
  if (existing) return parseUserTheme(existing);
  const definition = BUILTIN_THEMES.find(definition => definition.id === value)!;
  const tokens = themeTokens(value), colors: UserTheme["colors"] = {};
  for (const key of EDITABLE_THEME_COLORS) {
    let color = tokens[key];
    const visited = new Set<string>();
    while (/^var\(--([\w-]+)\)$/.test(color) && !visited.has(color)) {
      visited.add(color); color = tokens[/^var\(--([\w-]+)\)$/.exec(color)![1]];
    }
    if (/^#[\da-f]{3}(?:[\da-f]{3})?$/i.test(color)) colors[key] = color;
  }
  const suffix = " copy";
  const name = definition.name.trim().slice(0, MAX_THEME_NAME_LENGTH - suffix.length).replace(/[\uD800-\uDBFF]$/, "").trimEnd();
  return parseUserTheme({ type: "trivium-theme", id, name: name + suffix, base: definition.id, colors });
}

interface ThemePreference { theme: Theme; revision?: string; }

function themeDefinitionRevision(definition: UserTheme): string {
  const colors = Object.entries(definition.colors).sort(([left], [right]) => left.localeCompare(right));
  const content = JSON.stringify([definition.type, definition.id, definition.name,
    definition.base, colors]);
  let first = 0x811c9dc5, second = 0x9e3779b9;
  for (let index = 0; index < content.length; index++) {
    const code = content.charCodeAt(index);
    first = Math.imul(first ^ code, 0x01000193) >>> 0;
    second = Math.imul(second ^ code, 0x85ebca6b) >>> 0;
  }
  return first.toString(16).padStart(8, "0") + second.toString(16).padStart(8, "0");
}
function parsePreferenceRecord(value: unknown, cached = false): (ThemePreference & Record<string, unknown>) | null {
  let record = value;
  if (typeof record === "string") { try { record = JSON.parse(record); } catch { return null; } }
  if (!record || typeof record !== "object" || Array.isArray(record)) return null;
  const candidate = record as Record<string, unknown>;
  const fields = cached ? ["theme", "revision", "base", "colors"] : ["theme", "revision"];
  if (Object.keys(candidate).some(key => !fields.includes(key))
    || !own(candidate, "theme") || typeof candidate.theme !== "string") return null;
  if (candidate.revision !== undefined
    && (typeof candidate.revision !== "string" || !THEME_REVISION_PATTERN.test(candidate.revision))) return null;
  const theme = candidate.theme;
  if (!parseBuiltinTheme(theme) && !(theme.startsWith("user:") && validThemeId(theme.slice(5)))) return null;
  return candidate as ThemePreference & Record<string, unknown>;
}
export function parseSavedThemeReference(value: unknown): Theme | null {
  return parsePreferenceRecord(value)?.theme ?? null;
}
function matchesPreference(preference: unknown, candidate: ThemePreference): boolean {
  const selected = parsePreferenceRecord(preference);
  return selected?.theme === candidate.theme && selected.revision === candidate.revision;
}
export function sameThemePreference(preference: unknown, cached: unknown): boolean {
  const selection = parsePreferenceRecord(cached);
  return selection !== null && matchesPreference(preference, selection);
}
export function createThemePreference(value: Theme, definition?: UserTheme): ThemePreference {
  const source = value.startsWith("user:") ? definition ?? getUserTheme(value) : null;
  return source
    ? { theme: value, revision: themeDefinitionRevision(source) }
    : { theme: value };
}

export function createCachedTheme(value: Theme): CachedTheme {
  const definition = getUserTheme(value);
  const base = definition?.base ?? parseBuiltinTheme(value) ?? DEFAULT_THEME;
  return definition
    ? { theme: value, base, colors: { ...definition.colors }, revision: themeDefinitionRevision(definition) }
    : { theme: value, base, colors: {} };
}
export function parseCachedThemePaint(preference: unknown, cached: unknown): CachedTheme | null {
  const paint = parsePreferenceRecord(cached, true);
  if (!paint || !matchesPreference(preference, paint)) return null;
  const base = parseBuiltinTheme(paint.base);
  if (!base) return null;
  const { theme, revision } = paint;
  let colors: UserTheme["colors"];
  try { colors = parseColors(paint.colors); } catch { return null; }
  if (theme === base) return Object.keys(colors).length ? null : { theme: base, base, colors };
  return theme.startsWith("user:") && revision ? { theme, base, colors, revision } : null;
}
