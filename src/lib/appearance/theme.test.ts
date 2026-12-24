import assert from "node:assert/strict";
import { test } from "node:test";
import { parseTheme } from "./themeModel.ts";
import { BUILTIN_THEMES } from "./themeCatalog.generated.ts";

test("existing and new stored theme names are validated without coercion", () => {
  for (const saved of ["light", "dark", "yukari", "yozora"]) {
    assert.equal(parseTheme(saved), saved);
  }
  for (const saved of [null, undefined, "", "auto", "unknown", {}, 1]) {
    assert.equal(parseTheme(saved), null);
  }
});

// Measure the actual CSS tokens instead of a second palette kept only in tests.
// Opaque row surfaces also prevent scrolling content from bleeding through a
// pinned cell when the table uses these theme backgrounds.
import { readdirSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { createCachedTheme, createThemePreference, DEFAULT_THEME, parseCachedTheme, parseCachedThemePaint,
  parseSavedTheme, parseSavedThemeReference, parseUserTheme, registerUserTheme, THEME_OPTIONS } from "./themeModel.ts";

const stylesheet = readFileSync(new URL("./themeCatalog.generated.css", import.meta.url), "utf8")
  + readFileSync(new URL("../../app.css", import.meta.url), "utf8");
function cssTokens(themeName: string): Map<string, string> {
  const values = new Map<string, string>();
  for (const block of stylesheet.matchAll(/([^{}]+)\{([^{}]*)\}/g)) {
    if (!block[1].includes(":root") && !block[1].includes(`[data-theme="${themeName}"]`)) continue;
    for (const field of block[2].matchAll(/--([\w-]+)\s*:\s*([^;]+);/g)) {
      values.set(field[1], field[2].trim());
    }
  }
  return values;
}
function colour(tokens: Map<string, string>, name: string, seen = new Set<string>()): string {
  assert.ok(!seen.has(name), `CSS token cycle: ${name}`);
  const visited = new Set([...seen, name]);
  const value = tokens.get(name) ?? "";
  const reference = /^var\(--([\w-]+)\)$/.exec(value);
  if (reference) return colour(tokens, reference[1], visited);
  const mix = /^color-mix\(in srgb, var\(--([\w-]+)\) ([\d.]+)%, var\(--([\w-]+)\)\)$/.exec(value);
  if (!mix) return value;
  const first = colour(tokens, mix[1], visited), second = colour(tokens, mix[3], visited);
  const weight = Number(mix[2]) / 100;
  return "#" + [1, 3, 5].map((offset) => Math.round(
    parseInt(first.slice(offset, offset + 2), 16) * weight +
    parseInt(second.slice(offset, offset + 2), 16) * (1 - weight),
  ).toString(16).padStart(2, "0")).join("");
}

function luminance(hex: string): number {
  assert.match(hex, /^#[\da-f]{6}$/i, `Expected an opaque colour: ${hex}`);
  const channel = (offset: number) => {
    const n = parseInt(hex.slice(offset, offset + 2), 16) / 255;
    return n <= .04045 ? n / 12.92 : ((n + .055) / 1.055) ** 2.4;
  };
  return .2126 * channel(1) + .7152 * channel(3) + .0722 * channel(5);
}
function contrast(a: string, b: string): number {
  const values = [luminance(a), luminance(b)].sort((x, y) => x - y);
  return (values[1] + .05) / (values[0] + .05);
}
function readable(tokens: Map<string, string>, foreground: string, background: string, context: string, minimum = 4.5) {
  const ratio = contrast(colour(tokens, foreground), colour(tokens, background));
  assert.ok(ratio >= minimum, `${context}: ${foreground}/${background} contrast ${ratio.toFixed(2)} < ${minimum}`);
}
function mix(first: string, second: string, weight: number): string {
  return "#" + [1, 3, 5].map((offset) => Math.round(
    parseInt(first.slice(offset, offset + 2), 16) * weight +
    parseInt(second.slice(offset, offset + 2), 16) * (1 - weight),
  ).toString(16).padStart(2, "0")).join("");
}

test("neutral Light and the retained palettes keep their current names and distinct accents", () => {
  assert.equal(DEFAULT_THEME, "light");
  const retained = ["trivium", "light", "dark", "toki", "sakura", "kohaku", "hisui", "nagi", "sora", "yukari", "sumire", "yozora", "shion", "kasumi"];
  assert.deepEqual(THEME_OPTIONS.map(({ value }) => value).filter(value => retained.includes(value)), retained);
  for (const { value } of THEME_OPTIONS) assert.equal(parseTheme(value), value);
  assert.equal(parseTheme(null) ?? DEFAULT_THEME, "light");
  assert.equal(parseTheme("removed-theme") ?? DEFAULT_THEME, "light");
  const pastelThemes = BUILTIN_THEMES.filter(definition => definition.pastel);
  for (const definition of pastelThemes) assert.equal(definition.mode, "light");
  assert.equal(BUILTIN_THEMES.find(definition => definition.id === "shion")?.mode, "dark");
  const baselinePastels = ["yukari", "sakura", "sora", "kohaku", "hisui", "toki", "nagi"];
  const palettes = new Set(pastelThemes.filter(({ id }) => baselinePastels.includes(id)).map(({ id }) => {
    const tokens = cssTokens(id);
    return colour(tokens, "bg") + colour(tokens, "accent");
  }));
  assert.equal(palettes.size, 7);
  const yukari = cssTokens("yukari");
  assert.equal(colour(yukari, "bg"), "#f2f5fa");
  assert.equal(colour(yukari, "accent"), "#5948a5");
  assert.notEqual(colour(cssTokens("light"), "bg"), colour(yukari, "bg"));
  assert.notEqual(colour(cssTokens("light"), "accent"), colour(yukari, "accent"));
  assert.equal(colour(cssTokens("dark"), "surface"), "#171c24");
});

test("only current versioned settings restore a theme", () => {
  for (const { value } of THEME_OPTIONS) {
    const saved = createThemePreference(value);
    assert.equal(saved.version, 2);
    assert.equal(parseSavedTheme(saved), value);
    assert.equal(parseSavedTheme(JSON.stringify(saved)), value);
    assert.equal(parseSavedTheme(value), null);
    assert.equal(parseSavedTheme({ theme: value }), null);
    assert.equal(parseSavedTheme({ version: 1, theme: value }), null);
  }
  for (const invalid of [null, [], {}, "bad json", { version: 3, theme: "light" },
    { version: "2", theme: "light" }, { version: 2, theme: "unknown" }]) {
    assert.equal(parseSavedTheme(invalid), null);
  }
  assert.equal(parseSavedTheme({ version: 2, theme: "light" }), "light");
  assert.equal(parseSavedTheme("light") ?? DEFAULT_THEME, "light");
});

test("cached theme paint requires a matching preference, base and editable hex colours", () => {
  const userPaint = { version: 1, theme: "user:cached-paint", base: "dark", colors: { accent: "#ABC" } };
  const revision = "0123456789abcdef";
  assert.deepEqual(parseCachedTheme(userPaint), { ...userPaint, colors: { accent: "#abc" } });
  assert.deepEqual(parseCachedThemePaint(JSON.stringify({ version: 2, theme: "user:cached-paint" }), userPaint),
    { ...userPaint, colors: { accent: "#abc" } });
  assert.deepEqual(parseCachedTheme({ ...userPaint, revision }),
    { ...userPaint, colors: { accent: "#abc" }, revision });
  assert.deepEqual(parseCachedThemePaint({ version: 2, theme: "user:cached-paint", revision }, { ...userPaint, revision }),
    { ...userPaint, colors: { accent: "#abc" }, revision });
  assert.equal(parseCachedThemePaint({ version: 2, theme: "user:cached-paint", revision: "fedcba9876543210" },
    { ...userPaint, revision }), null);
  assert.equal(parseCachedThemePaint({ version: 2, theme: "user:cached-paint", revision }, userPaint), null);
  assert.equal(parseCachedThemePaint(JSON.stringify({ version: 2, theme: "user:cached-paint" }), { ...userPaint, revision }), null,
    "only paint with its definition revision reaches the startup parser");
  assert.deepEqual(parseCachedTheme(userPaint), { ...userPaint, colors: { accent: "#abc" } });
  assert.equal(parseCachedTheme({ ...userPaint, revision: "bad" }), null);
  assert.deepEqual(parseCachedTheme({ version: 1, theme: "dark", base: "dark", colors: {} }),
    { version: 1, theme: "dark", base: "dark", colors: {} });
  for (const invalid of [
    null, {}, { ...userPaint, version: 2 }, { ...userPaint, base: "user:dark" }, { ...userPaint, base: "missing" },
    { ...userPaint, colors: { positive: "#fff" } }, { ...userPaint, colors: { accent: "transparent" } },
    { ...userPaint, colors: { accent: "#12345678" } }, { ...userPaint, theme: "dark" },
    { ...userPaint, theme: "dark", base: "dark" },
  ]) assert.equal(parseCachedTheme(invalid), null);
  assert.equal(parseCachedThemePaint({ version: 2, theme: "user:other" }, userPaint), null);
  assert.equal(parseCachedThemePaint({ version: 1, theme: "user:cached-paint" }, userPaint), null);
  assert.equal(parseCachedThemePaint("{broken", userPaint), null);
});

test("theme preferences and paint carry content revisions and legacy paint reaches the startup parser", () => {
  const id = "revision-test-theme";
  const definition = parseUserTheme({
    type: "trivium-theme", version: 1, id, name: "Revision", base: "dark", colors: { accent: "#aabbcc" },
  });
  const value = registerUserTheme(definition);
  const preference = createThemePreference(value);
  const paint = createCachedTheme(value);
  assert.match(preference.revision!, /^[0-9a-f]{16}$/);
  assert.equal(preference.revision, paint.revision);
  assert.equal(parseSavedTheme({ ...preference }), value);
  assert.equal(parseSavedTheme({ ...preference, revision: "invalid" }), null);
  assert.equal(parseSavedThemeReference({ version: 2, theme: value }), value);
  assert.equal(parseSavedThemeReference({ version: 2, theme: "user:unloaded-but-valid" }), "user:unloaded-but-valid");
  assert.equal(parseSavedThemeReference({ version: 2, theme: "user:Bad ID" }), null);

  registerUserTheme({ ...definition, colors: { accent: "#112233" } });
  const changedPreference = createThemePreference(value);
  const changedPaint = createCachedTheme(value);
  assert.notEqual(preference.revision, changedPreference.revision);
  assert.notEqual(paint.revision, changedPaint.revision);
  assert.equal(parseCachedThemePaint(changedPreference, paint), null);
  assert.equal(parseCachedThemePaint(preference, changedPaint), null);
  assert.equal(parseCachedThemePaint({ ...preference, revision: undefined }, paint), null);
  assert.equal(parseCachedThemePaint(
    { ...preference, revision: undefined }, { ...paint, revision: undefined })?.theme, value);
});

test("all themes keep ordinary, muted and input text readable on every opaque surface", () => {
  for (const { value } of THEME_OPTIONS) {
    const tokens = cssTokens(value);
    for (const surface of ["bg", "surface", "surface-weak", "surface-soft", "surface-strong"]) {
      readable(tokens, "fg", surface, value);
      readable(tokens, "muted", surface, value);
      readable(tokens, "accent", surface, value);
    }
    readable(tokens, "accent-contrast", "accent", `${value} primary control`);
    readable(tokens, "accent-border", "surface", `${value} focus indicator`, 3);
    readable(tokens, "border-strong", "surface", `${value} checkbox boundary`, 3);
    assert.ok(!tokens.get("accent-soft")?.includes("transparent"));
  }
});

test("flag meanings retain consistent colours and readable selected symbols in every theme", () => {
  const semantic = ["positive", "warning", "danger"];
  const dark = cssTokens("trivium"), light = cssTokens("light");
  const backgrounds = ["surface", "surface-weak", "surface-soft", "surface-strong"];
  for (const { id: value, mode } of BUILTIN_THEMES) {
    const tokens = cssTokens(value), family = mode === "light" ? light : dark;
    for (const flag of semantic) {
      assert.equal(colour(tokens, flag), colour(family, flag), `${value} must preserve the ${flag} meaning`);
      const key = flag === "positive" ? "safe" : flag === "warning" ? "suspicious" : "critical";
      readable(tokens, `flag-${key}-selected-fg`, `flag-${key}-selected-bg`, `${value} soft selected flag`);
      for (const background of backgrounds) readable(tokens, flag, background, `${value} flag on row`);
    }
  }
});


test("removed names and old settings formats are rejected instead of being remapped", () => {
  const removed = ["fuji", "wakaba", "momiji", "paper", "sumi", "midnight", "mauve", "tasogare", "tsukimi", "gin"];
  for (const name of removed) {
    assert.equal(THEME_OPTIONS.some(({ value }) => value === name), false);
    assert.equal(parseTheme(name), null);
    for (const saved of [name, { theme: name }, { version: 1, theme: name }, { version: 2, theme: name }]) {
      assert.equal(parseSavedTheme(saved), null);
      assert.equal(parseSavedTheme(JSON.stringify(saved)), null);
    }
  }
  assert.equal(parseTheme("__proto__"), null);
});

test("colour stays on pastel headers and accents while main backgrounds remain white", () => {
  for (const name of ["sakura", "sora", "kohaku", "hisui", "toki", "nagi"]) {
    const tokens = cssTokens(name);
    assert.equal(colour(tokens, "bg"), "#ffffff", name);
    assert.equal(colour(tokens, "surface"), "#ffffff", name);
    assert.notEqual(colour(tokens, "surface-weak"), "#ffffff", `${name} header needs its pastel colour`);
    assert.notEqual(colour(tokens, "surface-strong"), "#ffffff", `${name} strong surface needs its pastel colour`);
  }
  const yellow = colour(cssTokens("kohaku"), "surface-strong");
  assert.equal(parseInt(yellow.slice(1, 3), 16), 255);
  const green = parseInt(yellow.slice(3, 5), 16), blue = parseInt(yellow.slice(5, 7), 16);
  assert.ok(green >= 210 && green < 240 && blue >= 140 && blue < 195, "Kohaku uses warm amber rather than lemon yellow");
  assert.ok(luminance(yellow) > .7, "Warm amber still stays bright on the white base");
});

test("new night palettes are dark and bookmarks remain a subtle surface tint", () => {
  for (const name of ["yozora", "kasumi", "shion"] as const) {
    assert.equal(parseTheme(name), name);
    assert.equal(BUILTIN_THEMES.find(definition => definition.id === name)?.mode, "dark");
    assert.ok(luminance(colour(cssTokens(name), "bg")) < .03);
  }
  for (const { value } of THEME_OPTIONS) {
    const tokens = cssTokens(value);
    const base = colour(tokens, "surface");
    const stronger = value === "light" || value === "dark";
    assert.equal(tokens.get("bookmark-row-strength"), stronger ? "10%" : "5%");
    const strength = Number.parseFloat(tokens.get("bookmark-row-strength") ?? "5") / 100;
    const tinted = mix(colour(tokens, "bookmark"), base, strength);
    assert.ok(contrast(tinted, base) < (stronger ? 1.4 : 1.3), `${value} bookmark tint must remain moderate`);
  }
});


test("every built-in theme defines selected flag borders and omits unused tokens", () => {
  const borders = ["flag-safe-selected-border", "flag-suspicious-selected-border", "flag-critical-selected-border"];
  const unused = ["overlay", "heading", "bookmark-soft", "shadow-soft"];
  for (const { id, tokens: generated } of BUILTIN_THEMES) {
    const tokens = cssTokens(id), catalog = generated as Record<string, string>;
    for (const key of borders) {
      assert.equal(typeof catalog[key], "string", `${id} catalog defines ${key}`);
      assert.ok(tokens.has(key), `${id} stylesheet defines ${key}`);
      assert.match(colour(tokens, key), /^#[0-9a-f]{6}$/i, `${id} ${key} resolves to a colour`);
    }
    for (const key of unused) {
      assert.equal(Object.hasOwn(catalog, key), false, `${id} catalog omits unused ${key}`);
      assert.equal(tokens.has(key), false, `${id} stylesheet omits unused ${key}`);
    }
  }
});

test("Light and Dark selections stand out while the approved pastel palettes stay unchanged", () => {
  for (const name of ["light", "dark"] as const) {
    const tokens = cssTokens(name);
    for (const flag of ["safe", "suspicious", "critical"]) {
      const fill = colour(tokens, `flag-${flag}-selected-bg`);
      assert.ok(contrast(fill, colour(tokens, "surface")) > 1.25, `${name} ${flag} selection must be visible`);
      assert.match(colour(tokens, `flag-${flag}-selected-border`), /^#[0-9a-f]{6}$/i);
    }
  }
  const approved = { yukari: "#5948a5", sakura: "#923c6a", sora: "#346792", hisui: "#2a694d", toki: "#96424d", nagi: "#2e696d" };
  for (const [name, accent] of Object.entries(approved)) {
    const tokens = cssTokens(name);
    assert.equal(colour(tokens, "accent"), accent);
    assert.equal(tokens.get("flag-safe-selected-bg"), "var(--positive-soft)");
    assert.equal(tokens.get("bookmark-row-strength"), "5%");
  }
});

test("Trivium follows the near-black blue reference and Shion inherits the purple palette", () => {
  const trivium = cssTokens("trivium"), shion = cssTokens("shion");
  assert.equal(colour(trivium, "bg"), "#050716");
  assert.equal(colour(trivium, "surface"), "#11111b");
  assert.equal(colour(trivium, "accent"), "#879de9");
  assert.equal(colour(shion, "accent"), "#cbb8ee");
  assert.equal(parseSavedTheme({ version: 2, theme: "shion" }), "shion");
});


test("Sumire is an offered light neutral with restrained silver surfaces and dark accents", () => {
  assert.equal(THEME_OPTIONS.find(({ value }) => value === "sumire")?.label, "Sumire");
  assert.equal(parseTheme("sumire"), "sumire");
  assert.equal(BUILTIN_THEMES.find(definition => definition.id === "sumire")?.mode, "light");
  const tokens = cssTokens("sumire");
  const surface = colour(tokens, "surface");
  const accent = colour(tokens, "accent");
  const channels = (value: string) => [1, 3, 5].map((offset) => parseInt(value.slice(offset, offset + 2), 16));
  const silver = channels(surface), dark = channels(accent);
  assert.ok(Math.max(...silver) - Math.min(...silver) < 12, "Sumire surfaces remain neutral silver");
  assert.ok(luminance(surface) > .7 && luminance(accent) < .04, "Sumire pairs light silver with near-black controls");
  assert.ok(Math.max(...dark) - Math.min(...dark) < 20, "Sumire accents avoid a strong colour cast");
});

test("every referenced CSS custom property is defined in source or inline styles", () => {
  const root = fileURLToPath(new URL("../..", import.meta.url));
  const definitions = new Set<string>(), uses = new Set<string>();
  const scan = (directory: string) => {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      const file = `${directory}/${entry.name}`;
      if (entry.isDirectory()) { scan(file); continue; }
      if (!/\.(?:css|svelte|ts)$/.test(entry.name) || entry.name.endsWith(".test.ts")) continue;
      const text = readFileSync(file, "utf8");
      for (const match of text.matchAll(/var\(\s*(--[\w-]+)/g)) uses.add(match[1]);
      for (const match of text.matchAll(/(--[\w-]+)\s*:/g)) definitions.add(match[1]);
      for (const match of text.matchAll(/style:(--[\w-]+)\s*=/g)) definitions.add(match[1]);
      for (const match of text.matchAll(/setProperty\(\s*["'](--[\w-]+)/g)) definitions.add(match[1]);
    }
  };
  scan(root);
  assert.deepEqual([...uses].filter(name => !definitions.has(name)).sort(), []);
});
