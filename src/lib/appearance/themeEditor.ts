import { exportTheme, getUserTheme, normalizeThemeHex, parseUserTheme, themeDefinitionTokens } from "./themeModel.ts";
import type { Theme, ThemeColor, UserTheme } from "./themeModel.ts";

export const THEME_FIELDS: ReadonlyArray<{ key: ThemeColor; label: string }> = [
  { key: "bg", label: "Window background" }, { key: "surface", label: "Table background" },
  { key: "fg", label: "Main text" }, { key: "muted", label: "Secondary text" },
  { key: "accent", label: "Accent" }, { key: "border", label: "Borders" },
];

const OPAQUE_SURFACES = [
  ["bg", "the window background"],
  ["surface", "the table background"],
  ["surface-weak", "the weak surface"],
  ["surface-soft", "the soft surface"],
  ["surface-strong", "the strong surface"],
] as const;
const CONTRAST_FOREGROUNDS = [
  ["fg", "Main text"],
  ["muted", "Secondary text"],
  ["accent", "Accent"],
] as const;
const CONTRAST_BOUNDARIES = [
  ["accent-border", "Focus indicator"],
  ["border-strong", "Control border"],
] as const;

/** Resolve inherited colors once; the draft never changes its base profile. */
export function createThemeDraft(source: Theme, newId: string): UserTheme {
  const definition = exportTheme(source, newId);
  const inherited = exportTheme(definition.base, newId);
  const colors = { ...inherited.colors, ...definition.colors };
  if (getUserTheme(source)?.colors["accent-border"] === undefined) delete colors["accent-border"];
  return { ...definition, colors };
}

export function themeContrastWarning(definition: UserTheme): string {
  const tokens = themeDefinitionTokens(definition);
  const luminance = (value: string | undefined) => {
    const color = value === undefined ? null : normalizeThemeHex(value);
    if (!color) return null;
    const channel = (at: number) => {
      const n = parseInt(color.slice(at, at + 2), 16) / 255;
      return n <= .04045 ? n / 12.92 : ((n + .055) / 1.055) ** 2.4;
    };
    return .2126 * channel(1) + .7152 * channel(3) + .0722 * channel(5);
  };
  const contrast = (foreground: number, background: number) =>
    (Math.max(background, foreground) + .05) / (Math.min(background, foreground) + .05);
  for (const [foregroundKey, label] of CONTRAST_FOREGROUNDS) {
    const foreground = luminance(tokens[foregroundKey]);
    if (foreground === null) continue;
    for (const [backgroundKey, backgroundLabel] of OPAQUE_SURFACES) {
      const background = luminance(tokens[backgroundKey]);
      if (background !== null && contrast(foreground, background) < 4.5) {
        return `${label} has low contrast against ${backgroundLabel}.`;
      }
    }
  }
  const accentText = luminance(tokens["accent-contrast"]);
  const accent = luminance(tokens.accent);
  if (accentText !== null && accent !== null && contrast(accentText, accent) < 4.5) {
    return "Accent text has low contrast against the accent background.";
  }
  for (const [boundaryKey, label] of CONTRAST_BOUNDARIES) {
    const boundary = luminance(tokens[boundaryKey]);
    if (boundary === null) continue;
    const surfaces = boundaryKey === "accent-border" ? OPAQUE_SURFACES : [["surface", "the table background"]] as const;
    for (const [backgroundKey, backgroundLabel] of surfaces) {
      const background = luminance(tokens[backgroundKey]);
      if (background !== null && contrast(boundary, background) < 3) {
        return `${label} has low contrast against ${backgroundLabel}.`;
      }
    }
  }
  return "";
}

export function assertThemeContrast(definition: UserTheme): UserTheme {
  const warning = themeContrastWarning(definition);
  if (warning) throw new Error(warning);
  return definition;
}

export function validThemeDraft(draft: UserTheme): UserTheme | null {
  try {
    const definition = parseUserTheme(draft);
    return themeContrastWarning(definition) ? null : definition;
  } catch { return null; }
}

/** Preview uses the last valid value while a hex field is being typed. */
export function withPreviewColor(definition: UserTheme, key: ThemeColor, input: string): UserTheme {
  const color = normalizeThemeHex(input);
  return color ? { ...definition, colors: { ...definition.colors, [key]: color } } : definition;
}
