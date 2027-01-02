import assert from "node:assert/strict";
import { afterEach, test } from "node:test";
import { get } from "svelte/store";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { DEFAULT_THEME, EDITABLE_THEME_COLORS, exportTheme, getUserTheme, parseCachedThemePaint, parseSavedThemeReference, parseUserTheme,
  registerUserTheme, THEME_OPTIONS, themeBase, themeTokens } from "./themeModel.ts";
import type { UserTheme } from "./themeModel.ts";
import { ERROR_MESSAGES, MAX_THEME_BYTES, MAX_USER_THEMES } from "../generated/engine.ts";
import { initTheme, importThemeFile, setTheme, theme, themeCatalogWarning, themeSelectionWarning } from "./theme.ts";
import { setTableTextSize } from "./tableTextSize.ts";
import { clearToasts, showToast, toast } from "../utils/toast.ts";
import { clearWallpaper, importWallpaper, initWallpaper, setWallpaperSettings, wallpaper, wallpaperWarning } from "./appearance.ts";
import { DEFAULT_WALLPAPER, parseWallpaperImage, parseWallpaperSettings, wallpaperVisible } from "./appearanceModel.ts";
import { flushAllSaves, reopenSaveAdmission, sealSaveAdmission } from "../workspace/saveDrain.ts";

const turn = () => new Promise<void>(resolve => setImmediate(resolve));
const custom = (id = "custom-test"): UserTheme => ({ type: "trivium-theme", id, name: "Custom test", base: "dark", colors: { accent: "#bbccee" } });
const image = { dataUrl: "data:image/png;base64,AA==", width: 64, height: 32 };

afterEach(async () => { reopenSaveAdmission(); await flushAllSaves().catch(() => {}); });

test("theme templates round-trip all offered bases without exposing semantic or geometry tokens", () => {
  for (const option of THEME_OPTIONS) {
    const definition = exportTheme(option.value, `${option.value}-test-copy`);
    assert.deepEqual(parseUserTheme(JSON.stringify(definition)), definition);
    assert.equal(definition.base, option.value);
    assert.deepEqual(Object.keys(definition.colors).sort(), [...EDITABLE_THEME_COLORS].sort());
    const registered = registerUserTheme(definition);
    assert.equal(themeBase(registered), option.value);
    assert.equal(parseSavedThemeReference({ theme: registered }), registered);
    const inherited = themeTokens(registered), original = themeTokens(option.value);
    for (const key of ["positive", "warning", "danger", "flag-safe-selected-bg"]) assert.equal(inherited[key], original[key]);
  }
});

test("theme validation rejects other profile kinds, CSS expressions, transparency and unsafe IDs", () => {
  for (const bad of [
    {}, { ...custom(), type: "trivium-view" }, { ...custom(), extra: true }, { ...custom(), base: "user:any" },
    { ...custom(), id: "../other" }, { ...custom(), id: "__proto__" }, { ...custom(), id: "constructor" },
    { ...custom(), id: "prototype" }, { ...custom(), id: "_hidden" }, { ...custom(), id: "CON" },
    { ...custom(), id: "con" }, { ...custom(), id: "com1" },
    { ...custom(), id: "lpt1" }, { ...custom(), id: "MixedCase" },
    { ...custom(), id: "a".repeat(65) }, { ...custom(), name: "" },
    { ...custom(), wallpaper: "file:///source/image.jpg" }, { ...custom(), colors: { positive: "#fff" } },
    { ...custom(), colors: { "font-ui": "Arial" } }, { ...custom(), colors: { surface: "transparent" } },
    { ...custom(), colors: { surface: "#ffffff00" } }, { ...custom(), colors: { accent: "url(https://example.invalid)" } },
    { ...custom(), colors: { accent: "var(--fg)" } }, { ...custom(), colors: { accent: "red;display:none" } },
  ]) assert.throws(() => parseUserTheme(bad));
  assert.equal(parseUserTheme({ ...custom(), id: "0-theme" }).id, "0-theme");
  assert.equal(parseUserTheme({ ...custom(), id: "a".repeat(64) }).id, "a".repeat(64));
  assert.throws(() => parseUserTheme(" ".repeat(MAX_THEME_BYTES + 1)), /64 KiB/);
  assert.equal(parseUserTheme({ ...custom(), colors: { surface: "#ABC" } }).colors.surface, "#abc");
});

test("theme JSON size limit counts UTF-8 bytes rather than UTF-16 code units", () => {
  const name = "紫".repeat(20);
  const base = JSON.stringify({ ...custom("boundary-theme"), name });
  const remaining = MAX_THEME_BYTES - new TextEncoder().encode(base).length;
  const exact = base + " ".repeat(remaining);
  assert.equal(new TextEncoder().encode(exact).length, MAX_THEME_BYTES);
  assert.ok(exact.length < MAX_THEME_BYTES, "UTF-16 length is below the byte limit");
  assert.equal(parseUserTheme(exact).name, name);
  assert.throws(() => parseUserTheme(`${exact} `), /64 KiB/);
  const multibyteOver = "紫".repeat(Math.ceil((MAX_THEME_BYTES + 1) / 3));
  assert.ok(multibyteOver.length <= MAX_THEME_BYTES);
  assert.throws(() => parseUserTheme(multibyteOver), /64 KiB/);
});

test("wallpaper defaults do not change paint, and invalid assets/preferences cannot enable it", () => {
  assert.equal(wallpaperVisible(DEFAULT_WALLPAPER, image), false);
  assert.equal(wallpaperVisible({ ...DEFAULT_WALLPAPER, enabled: true }, null), false);
  assert.equal(wallpaperVisible({ ...DEFAULT_WALLPAPER, enabled: true, strength: 0 }, image), false);
  assert.deepEqual(parseWallpaperSettings(DEFAULT_WALLPAPER), DEFAULT_WALLPAPER);
  for (const bad of [null, [], custom(), { ...DEFAULT_WALLPAPER, extra: true }, { ...DEFAULT_WALLPAPER, strength: 101 },
    { ...DEFAULT_WALLPAPER, strength: -1 }, { ...DEFAULT_WALLPAPER, strength: 30.5 }, { ...DEFAULT_WALLPAPER, enabled: "true" }]) assert.equal(parseWallpaperSettings(bad), null);
  assert.deepEqual(parseWallpaperImage(image), image);
  for (const bad of [{ ...image, dataUrl: "https://example.invalid/image.png" }, { ...image, dataUrl: "data:image/svg+xml;base64,AA==" },
    { ...image, dataUrl: "data:image/webp;base64,AA==" }, { ...image, width: 3841 }, { ...image, width: 3840, height: 3840 }]) assert.throws(() => parseWallpaperImage(bad));
});



async function environment(run: (f: { files: Map<string, string>; cache: Map<string, string>; writes: Array<{ path: string; text: string }>; calls: string[];
  holdWrite: (value: Promise<void> | null) => void; failWrites: (value: boolean) => void;
  readHandler: (handler: (path: string, value: number[]) => Promise<number[]>) => void;
  imageHandler: (handler: (command: string, args: unknown) => Promise<unknown>) => void }) => Promise<void>) {
  reopenSaveAdmission(); await flushAllSaves().catch(() => {});
  const previous = new Map(["window", "document", "localStorage"].map(key => [key, Object.getOwnPropertyDescriptor(globalThis, key)]));
  const files = new Map<string, string>(), cache = new Map<string, string>();
  const writes: Array<{ path: string; text: string }> = [], calls: string[] = [];
  let hold: Promise<void> | null = null, fail = false;
  let handleImage = async (_command: string, _args: unknown): Promise<unknown> => image;
  let handleRead = async (_path: string, value: number[]) => value;
  Object.defineProperty(globalThis, "document", { configurable: true, value: { documentElement: {
    setAttribute() {}, style: { removeProperty() {}, setProperty() {} },
  } } });
  Object.defineProperty(globalThis, "localStorage", { configurable: true, value: { getItem: (key: string) => cache.get(key) ?? null,
    setItem: (key: string, value: string) => { cache.set(key, value); } } });
  Object.defineProperty(globalThis, "window", { configurable: true, value: { __TAURI_INTERNALS__: {
    invoke: async (command: string, args: unknown) => {
      calls.push(command);
      if (command === "plugin:path|resolve_directory") return "/managed";
      if (command === "plugin:path|join") return (args as { paths: string[] }).paths.join("/");
      if (command === "plugin:fs|mkdir") return;
      if (command === "plugin:fs|read_dir") return [...files.keys()].filter(path => path.startsWith("/managed/themes/"))
        .map(path => ({ name: path.split("/").at(-1), isFile: true }));
      if (command === "read_preference" || command === "read_import_text") {
        const path = command === "read_preference" ? `/managed/${(args as { key: string }).key}` : (args as { path: string }).path;
        const text = files.get(path);
        const bytes = await handleRead(path, [...new TextEncoder().encode(text ?? "")]);
        if (command === "read_preference" && text === undefined) return null;
        return new TextDecoder().decode(Uint8Array.from(bytes));
      }
      if (command === "write_preference" || command === "save_theme_profile") {
        const profile = args as { id: string; key: string; text: string };
        const path = command === "save_theme_profile" ? `/managed/themes/${profile.id}.json`
          : `/managed/${profile.key}`;
        const text = profile.text;
        writes.push({ path, text }); await hold;
        if (fail) throw new Error("Appearance disk failure");
        files.set(path, text); return;
      }
      if (["load_wallpaper", "import_wallpaper", "clear_wallpaper"].includes(command)) return handleImage(command, args);
      throw new Error(`Unexpected command: ${command}`);
    },
  } } });
  try { await run({ files, cache, writes, calls, holdWrite: value => { hold = value; }, failWrites: value => { fail = value; },
    readHandler: handler => { handleRead = handler; }, imageHandler: handler => { handleImage = handler; } }); }
  finally {
    reopenSaveAdmission(); await flushAllSaves().catch(() => {});
    for (const [key, descriptor] of previous) {
      if (descriptor) Object.defineProperty(globalThis, key, descriptor); else Reflect.deleteProperty(globalThis, key);
    }
  }
}

test("custom theme import saves an owned copy before registering and restores it on startup", async () => {
  await environment(async f => {
    const definition = custom("roundtrip-theme");
    f.files.set("/source/theme.json", JSON.stringify(definition));
    const imported = await importThemeFile("/source/theme.json");
    assert.equal(imported, "user:roundtrip-theme");
    assert.equal(get(theme), imported);
    assert.equal(getUserTheme(imported!)?.base, "dark");
    assert.equal(f.files.get("/source/theme.json"), JSON.stringify(definition));
    assert.ok(f.files.has("/managed/themes/roundtrip-theme.json"));
    assert.equal(await importThemeFile("/source/theme.json"), null, "duplicate IDs require explicit replacement");
    await setTheme("light");
    const diskOnly = custom("restored-from-disk");
    assert.equal(getUserTheme("user:restored-from-disk"), null);
    f.files.set("/managed/themes/restored-from-disk.json", JSON.stringify(diskOnly));
    f.files.set("/managed/theme.json", JSON.stringify({ theme: "user:restored-from-disk" }));
    // The cache still contains Light, which was selected before the disk write.
    const writes = f.writes.length;
    await initTheme();
    assert.equal(get(theme), "user:restored-from-disk");
    assert.equal(parseSavedThemeReference(f.cache.get("trivium:theme")), "user:restored-from-disk");
    assert.equal(f.writes.length, writes);
  });
});

test("a failed catalog read preserves the selection, but only matching paint can be reused", async () => {
  for (const revision of ["0123456789abcdef", undefined]) {
    await environment(async f => {
      const definition = custom(revision ? "matching-paint" : "uncertain-paint");
      const selected = { theme: `user:${definition.id}`, revision };
      const preference = JSON.stringify(selected);
      const paint = JSON.stringify({ ...selected, base: "dark", colors: definition.colors });
      if (revision) f.files.set("/managed/theme.json", JSON.stringify(selected, null, 2));
      const profile = `/managed/themes/${definition.id}.json`;
      f.files.set(profile, JSON.stringify(definition));
      f.cache.set("trivium:theme", preference);
      f.cache.set("trivium:theme-paint", paint);
      f.readHandler(async (path, bytes) => {
        if (path === profile) throw new Error("Catalog unavailable");
        return bytes;
      });
      await initTheme();
      assert.equal(get(theme), DEFAULT_THEME);
      assert.equal(f.cache.get("trivium:theme"), preference);
      assert.equal(f.cache.get("trivium:theme-paint"), paint);
      assert.equal(parseCachedThemePaint(preference, paint)?.theme, revision ? selected.theme : undefined);
      f.readHandler(async (_, bytes) => bytes);
      await initTheme();
      assert.equal(get(theme), selected.theme);
      assert.equal(parseCachedThemePaint(f.cache.get("trivium:theme"), f.cache.get("trivium:theme-paint"))?.theme, selected.theme);
    });
  }
});

test("catalog errors cannot preserve an unrelated theme or stale paint revision", async () => {
  const selected = { theme: "user:unavailable", revision: "0123456789abcdef" };
  for (const { broken, cached } of [
    { broken: "other", cached: selected },
    { broken: "unavailable", cached: { theme: "dark" } },
    { broken: "unavailable", cached: { ...selected, revision: "fedcba9876543210" } },
  ]) {
    await environment(async f => {
      f.files.set("/managed/theme.json", JSON.stringify(selected));
      f.files.set(`/managed/themes/${broken}.json`, "{");
      f.cache.set("trivium:theme", JSON.stringify(cached));
      f.cache.set("trivium:theme-paint", JSON.stringify({ ...cached, base: "dark", colors: {} }));
      await initTheme();
      assert.equal(get(theme), DEFAULT_THEME);
      assert.match(get(themeSelectionWarning), /selected theme/);
      assert.ok(get(themeCatalogWarning).includes(`${broken}.json`));
      assert.equal(parseCachedThemePaint(f.cache.get("trivium:theme"), f.cache.get("trivium:theme-paint"))?.theme, DEFAULT_THEME);
      assert.equal(f.writes.length, 0);
    });
  }
});

test("cached custom theme paint restores base and colors synchronously before startup", async () => {
  await environment(async f => {
    const definition = custom("cached-paint");
    f.files.set("/source/cached-paint.json", JSON.stringify(definition));
    const imported = await importThemeFile("/source/cached-paint.json");
    const preference = f.cache.get("trivium:theme")!;
    const paint = parseCachedThemePaint(preference, f.cache.get("trivium:theme-paint"));
    assert.ok(paint);
    assert.equal(paint.theme, imported);
    assert.equal(paint.base, "dark");
    assert.deepEqual(paint.colors, definition.colors);
    assert.match(paint.revision!, /^[0-9a-f]{16}$/);
    assert.equal(JSON.parse(preference).revision, paint.revision);
    assert.equal(parseCachedThemePaint(JSON.stringify({ theme: "dark" }), f.cache.get("trivium:theme-paint")), null);
    await setTheme("light");
    assert.deepEqual(parseCachedThemePaint(f.cache.get("trivium:theme"), f.cache.get("trivium:theme-paint")),
      { theme: "light", base: "light", colors: {} });
  });
});

test("theme paint revisions follow catalog content changes", async () => {
  await environment(async f => {
    const definition = custom("paint-revision");
    f.files.set("/source/paint-revision.json", JSON.stringify(definition));
    const imported = await importThemeFile("/source/paint-revision.json");
    const initial = parseCachedThemePaint(f.cache.get("trivium:theme"), f.cache.get("trivium:theme-paint"))!;
    assert.match(initial.revision!, /^[0-9a-f]{16}$/);
    f.files.set("/managed/themes/paint-revision.json", JSON.stringify({
      ...definition, colors: { ...definition.colors, accent: "#123456" },
    }));
    await initTheme();
    assert.equal(get(theme), imported);
    const updated = parseCachedThemePaint(f.cache.get("trivium:theme"), f.cache.get("trivium:theme-paint"))!;
    assert.notEqual(updated.revision, initial.revision);
    assert.equal(updated.colors.accent, "#123456");
    assert.equal(parseCachedThemePaint(
      JSON.stringify({ theme: imported, revision: initial.revision }), f.cache.get("trivium:theme-paint")), null);
    assert.equal(parseCachedThemePaint(
      JSON.stringify({ theme: imported, revision: updated.revision }),
      f.cache.get("trivium:theme-paint"))?.revision, updated.revision);
  });
});

test("appearance startup falls back to valid browser settings when native preferences are unavailable", async () => {
  await environment(async f => {
    const settings = { ...DEFAULT_WALLPAPER, enabled: true, strength: 52 };
    f.cache.set("trivium:theme", JSON.stringify({ theme: "dark" }));
    f.cache.set("trivium:wallpaper", JSON.stringify(settings));
    // First restore with absent files, then with an unavailable native reader.
    await Promise.all([initTheme(), initWallpaper()]);
    assert.equal(get(theme), "dark");
    assert.deepEqual(get(wallpaper).settings, settings);
    f.readHandler(async () => { throw new Error("Native preferences are not available"); });
    await Promise.all([initTheme(), initWallpaper()]);
    assert.equal(get(theme), "dark");
    assert.deepEqual(get(wallpaper).settings, settings);
    assert.equal(f.writes.length, 0);
  });
});

test("invalid native settings cannot revive stale cached preferences", async () => {
  await environment(async f => {
    f.cache.set("trivium:theme", JSON.stringify({ theme: "dark" }));
    f.cache.set("trivium:wallpaper", JSON.stringify({ enabled: true, strength: 60 }));
    f.files.set("/managed/theme.json", JSON.stringify({ theme: "absent" }));
    f.files.set("/managed/appearance.json", JSON.stringify({ enabled: true, strength: -1 }));
    await Promise.all([initTheme(), initWallpaper()]);
    assert.equal(get(theme), DEFAULT_THEME);
    assert.deepEqual(get(wallpaper).settings, DEFAULT_WALLPAPER);
    assert.equal(f.writes.length, 0);
    assert.equal(parseSavedThemeReference(f.cache.get("trivium:theme")), DEFAULT_THEME);
    assert.equal(parseCachedThemePaint(f.cache.get("trivium:theme"), f.cache.get("trivium:theme-paint"))?.theme, DEFAULT_THEME);
    assert.match(get(themeSelectionWarning), /selected theme/);
    f.readHandler(async () => { throw new Error("Native preferences are not available"); });
    await Promise.all([initTheme(), initWallpaper()]);
    assert.equal(get(theme), DEFAULT_THEME, "a later native read failure must not revive the invalid theme");
    assert.deepEqual(get(wallpaper).settings, DEFAULT_WALLPAPER);
  });
});

test("theme selection warnings are separate from catalog warnings and clear on selection", async () => {
  await environment(async f => {
    f.cache.set("trivium:theme", JSON.stringify({ theme: "dark" }));
    f.files.set("/managed/theme.json", JSON.stringify({ theme: "absent" }));
    await initTheme();
    assert.equal(get(theme), DEFAULT_THEME);
    assert.match(get(themeSelectionWarning), /selected theme/);
    assert.equal(get(themeCatalogWarning), "");
    await setTheme("dark");
    assert.equal(get(themeSelectionWarning), "");
    assert.equal(get(themeCatalogWarning), "");
    f.files.set("/managed/themes/broken.json", "{");
    f.files.set("/managed/themes/another.json", "{");
    await initTheme();
    assert.match(get(themeCatalogWarning), /broken\.json/);
    await setTheme("light");
    assert.match(get(themeCatalogWarning), /broken\.json/);
    assert.equal(get(themeSelectionWarning), "");
    f.files.set("/source/broken.json", JSON.stringify(custom("broken")));
    await importThemeFile("/source/broken.json", () => true);
    assert.doesNotMatch(get(themeCatalogWarning), /broken\.json/);
    assert.match(get(themeCatalogWarning), /another\.json/);
  });
});

test("late native appearance reads preserve explicit preferences chosen during startup", async () => {
  await environment(async f => {
    const gate = Promise.withResolvers<void>();
    f.files.set("/managed/theme.json", JSON.stringify({ theme: "light" }));
    f.files.set("/managed/appearance.json", JSON.stringify(DEFAULT_WALLPAPER));
    f.readHandler(async (_path, bytes) => { await gate.promise; return bytes; });
    const startup = Promise.all([initTheme(), initWallpaper()]);
    await turn();
    assert.equal(f.calls.filter(command => command === "read_preference").length, 2);
    const chosen = { ...DEFAULT_WALLPAPER, enabled: true, strength: 61 };
    await Promise.all([setTheme("dark"), setWallpaperSettings(chosen)]);
    gate.resolve();
    await startup;
    assert.equal(get(theme), "dark");
    assert.deepEqual(get(wallpaper).settings, chosen);
    assert.equal(parseSavedThemeReference(f.cache.get("trivium:theme")), "dark");
    assert.deepEqual(parseWallpaperSettings(f.cache.get("trivium:wallpaper")), chosen);
  });
});

test("a corrupt wallpaper keeps committed native preferences when choosing a replacement", async () => {
  await environment(async f => {
    const saved = { ...DEFAULT_WALLPAPER, enabled: true, strength: 77 };
    f.files.set("/managed/appearance.json", JSON.stringify(saved));
    f.cache.set("trivium:wallpaper", JSON.stringify({ ...saved, strength: 12 }));
    f.imageHandler(async command => {
      if (command === "load_wallpaper") throw new Error("Could not decode background image");
      return image;
    });
    await initWallpaper();
    assert.deepEqual(get(wallpaper), { settings: saved, image: null });
    assert.match(get(wallpaperWarning), /Could not load the background image/);
    assert.deepEqual(JSON.parse(f.cache.get("trivium:wallpaper")!), saved);
    assert.equal(f.writes.length, 0);

    await importWallpaper("/source/replacement.png");
    assert.deepEqual(get(wallpaper), { settings: saved, image });
    assert.equal(get(wallpaperWarning), "");
    assert.deepEqual(JSON.parse(f.files.get("/managed/appearance.json")!), saved);
  });
});

test("a replacement requested during startup waits for saved wallpaper strength", async () => {
  await environment(async f => {
    const saved = { ...DEFAULT_WALLPAPER, enabled: false, strength: 82 };
    f.files.set("/managed/appearance.json", JSON.stringify(saved));
    const preference = Promise.withResolvers<void>();
    f.readHandler(async (_path, bytes) => { await preference.promise; return bytes; });
    const startup = initWallpaper();
    const replacing = importWallpaper("/source/replacement.png");
    await turn();
    assert.ok(f.calls.includes("read_preference"));
    assert.ok(!f.calls.includes("import_wallpaper"));
    preference.resolve();
    await Promise.all([startup, replacing]);
    const expected = { ...saved, enabled: true };
    assert.deepEqual(get(wallpaper).settings, expected);
    assert.deepEqual(JSON.parse(f.files.get("/managed/appearance.json")!), expected);
  });
});

test("live settings report failures once and only write errors block close", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  await environment(async f => {
    const invalid = "Preferences must contain at most 4 KiB of valid JSON.";
    for (const [failure, message, blocksClose] of [
      [ERROR_MESSAGES.storageQueueFull, ERROR_MESSAGES.storageQueueFull, false],
      [{ rejection: invalid }, invalid, false],
      [new Error("Disk full"), "Disk full", true],
    ] as const) {
      for (const [label, change] of [
        ["theme", () => setTheme("dark")],
        ["table text size", () => setTableTextSize(115)],
      ] as const) {
        f.holdWrite(Promise.reject(failure));
        try {
          await change();
          showToast("SHA-256 copied.");
          t.mock.timers.tick(3200);
          assert.deepEqual(get(toast), { message: `Could not save ${label}. ${message}`, tone: "error" });
          t.mock.timers.tick(3200);
          assert.equal(get(toast), null);
          if (blocksClose) await assert.rejects(flushAllSaves(), /save or export failed/);
          await flushAllSaves();
        } finally { clearToasts(); }
      }
    }
  });
});

test("failed custom theme writes never replace the active palette or register unsaved definitions", async () => {
  await environment(async f => {
    await setTheme("dark");
    f.files.set("/source/fail.json", JSON.stringify(custom("failed-import-theme")));
    f.failWrites(true);
    await assert.rejects(importThemeFile("/source/fail.json"), /Appearance disk failure/);
    assert.equal(get(theme), "dark");
    assert.equal(getUserTheme("user:failed-import-theme"), null);
    await assert.rejects(flushAllSaves(), /save or export failed/);
  });
});

test("theme imports use the bounded native reader and a rejected source allows close", async () => {
  await environment(async f => {
    await setTheme("dark");
    const source = "/source/rejected.json", before = f.writes.length;
    f.readHandler(async path => { assert.equal(path, source); throw new Error("Choose a regular file."); });
    await assert.rejects(importThemeFile(source), /regular file/);
    assert.equal(get(theme), "dark");
    assert.equal(f.writes.length, before);
    assert.ok(f.calls.includes("read_import_text"));
    assert.ok(!f.calls.includes("plugin:fs|stat") && !f.calls.includes("plugin:fs|read_text_file"));
    await flushAllSaves();
  });
});

test("an invalid theme selected in Appearance reports its error and allows close", () => runSvelteTest(String.raw`
globalThis.window={};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {flushAllSaves}=await import('./src/lib/workspace/saveDrain.ts');
const commands=[];
let finishRead, startRead;
const reading=new Promise(resolve=>{startRead=resolve;});
mockIPC((command,args)=>{
 commands.push(command);
 if(command==='choose_import_files'){assert.equal(args.kind,'theme');return ['/source/invalid.json'];}
 if(command==='read_import_text') return new Promise(resolve=>{finishRead=resolve;startRead();});
 if(command==='forget_import_file') return;
 throw new Error('Unexpected IPC '+command);
});
const Appearance=await compileHeadless('app/AppearanceDialog');
const dialog=await mountHeadless(Appearance);
const importing=dialog.$capture_state().importTheme();
await reading;
let closed=false;
const closing=flushAllSaves().then(()=>{closed=true;});
await tick();
assert.equal(closed,false,'closing waits for the accepted theme read');
finishRead('{ broken json');
await Promise.all([importing,closing]);
assert.equal(closed,true);
assert.equal(dialog.$capture_state().failed,true);
assert.deepEqual(commands,['choose_import_files','read_import_text','forget_import_file']);
dialog.$destroy();clearMocks();
`));

test("a rejected color theme save restores draft protection before close checks again", () => runSvelteTest(String.raw`
document.documentElement={style:{removeProperty(){},setProperty(){}},setAttribute(){}};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {flushAllSaves}=await import('./src/lib/workspace/saveDrain.ts');
const {beginThemePreview}=await import('./src/lib/appearance/theme.ts');
const {createThemeDraft}=await import('./src/lib/appearance/themeEditor.ts');
const Appearance=await compileHeadless('app/AppearanceDialog');
const dialog=await mountHeadless(Appearance);
const initial=createThemeDraft('dark','appearance-draft-test');
const saving=Promise.withResolvers(), started=Promise.withResolvers();
mockIPC(command=>{
 assert.equal(command,'save_theme_profile');
 started.resolve();
 return saving.promise;
});
let focused=0,revealed=0;
dialog.$inject_state({draft:structuredClone(initial),initialDraft:initial,paintedDraft:structuredClone(initial),preview:beginThemePreview(),
 themeNameInput:{
  focus(){focused++;},scrollIntoView(options){assert.equal(options.block,'nearest');revealed++;},
 }});
await tick();
assert.equal(dialog.hasUnsavedTheme(),false,'an untouched editor can close');
dialog.$inject_state({draft:{...initial,name:'Unsaved palette'}});await tick();
assert.equal(dialog.hasUnsavedTheme(),true);
dialog.focusThemeDraft();
assert.equal(focused,1);
assert.equal(revealed,1);
dialog.$capture_state().saveColors();
await started.promise;
assert.equal(dialog.hasUnsavedTheme(),false,'the accepted save can drain during close');
const closing=flushAllSaves();
saving.reject({rejection:'This theme changed.'});
await closing;await tick();
assert.equal(dialog.hasUnsavedTheme(),true);
assert.equal(dialog.$capture_state().draft.name,'Unsaved palette');
dialog.$capture_state().cancelEditing();
assert.equal(dialog.hasUnsavedTheme(),false);
dialog.$destroy();clearMocks();
`));

test("closing Appearance with an unsaved theme draft focuses it while Cancel editing discards explicitly", () => runSvelteTest(String.raw`
document.documentElement={style:{removeProperty(){},setProperty(){}},setAttribute(){}};
const {createThemeDraft}=await import('./src/lib/appearance/themeEditor.ts');
const Appearance=await compileHeadless('app/AppearanceDialog');
const dialog=await mountHeadless(Appearance);
const initial=createThemeDraft('dark','appearance-close-guard');
let focused=0,revealed=0,closed=0;
const preview={cancel(){}};
dialog.$on('close',()=>{closed++;});
dialog.$inject_state({draft:structuredClone(initial),initialDraft:initial,paintedDraft:structuredClone(initial),preview,
 themeNameInput:{focus(){focused++;},scrollIntoView(){revealed++;}}});
await tick();
dialog.$capture_state().requestClose();
assert.equal(closed,1,'an untouched editor closes without a guard');
const low={...initial,colors:{...initial.colors,fg:initial.colors.bg}};
dialog.$inject_state({draft:low,paintedDraft:structuredClone(low)});
await tick();
assert.match(dialog.$capture_state().contrastWarning,/Main text.*window background/);
assert.ok(dialog.$capture_state().validDraft);
dialog.$capture_state().requestClose();
assert.equal(closed,1,'Close must not discard an unsaved draft');
assert.equal(focused,1);
assert.equal(revealed,1);
dialog.$capture_state().discardColors();
await tick();
assert.equal(dialog.$capture_state().draft,null,'Cancel editing explicitly discards');
assert.equal(dialog.$capture_state().message,'Save or cancel your theme changes before closing.');
dialog.$capture_state().requestClose();
assert.equal(closed,2,'the dialog closes after the draft is discarded');
dialog.$destroy();
`));

test("an accepted appearance export writes after its picker resolves and close sees write failures", () => runSvelteTest(String.raw`
globalThis.window={};
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {flushAllSaves,sealSaveAdmission}=await import('./src/lib/workspace/saveDrain.ts');
let choose, rejectWrite, startWrite;
const writing=new Promise(resolve=>{startWrite=resolve;});
mockIPC(command=>{
 if(command==='choose_save_destination') return new Promise(resolve=>{choose=resolve;});
 if(command==='forget_save_destination') return;
 if(command==='export_definition_file') return new Promise((_resolve,reject)=>{rejectWrite=reject;startWrite();});
 throw new Error('Unexpected IPC '+command);
});
const Appearance=await compileHeadless('app/AppearanceDialog');
const dialog=await mountHeadless(Appearance);
const exporting=dialog.$capture_state().exportCurrent();
sealSaveAdmission();
const closing=assert.rejects(flushAllSaves(),/A save or export failed/);
choose('/output/theme.json');
await writing;
rejectWrite('Disk is full');
await Promise.all([exporting,closing]);
assert.equal(dialog.$capture_state().message,'Disk is full');
dialog.$destroy();clearMocks();
`));

test("Appearance can remove an unreadable wallpaper and retry without duplicating save feedback", () => runSvelteTest(String.raw`
globalThis.window={};
const {get}=await import('svelte/store');
const {toast,clearToasts}=await import('./src/lib/utils/toast.ts');
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {initWallpaper,clearWallpaper,importWallpaper}=await import('./src/lib/appearance/appearance.ts');
const {flushAllSaves}=await import('./src/lib/workspace/saveDrain.ts');
let removed=false, saved;
mockIPC((command,args)=>{
 if(command==='read_preference') return null;
 if(command==='load_wallpaper') throw new Error('Corrupt wallpaper');
 if(command==='clear_wallpaper'){removed=true;return;}
 if(command==='import_wallpaper') return {dataUrl:'data:image/png;base64,AA==',width:64,height:32};
 if(command==='write_preference'){
  const settings=JSON.parse(args.text);
  if(settings.strength===47) throw new Error('Disk full');
  saved=settings;
  return;
 }
 throw new Error('Unexpected IPC '+command);
});
const Appearance=await compileHeadless('app/AppearanceDialog');
const dialog=await mountHeadless(Appearance);
const state=()=>dialog.$capture_state();
assert.equal(state().canRemoveWallpaper,false);
await initWallpaper();await tick();
assert.equal(state().canRemoveWallpaper,true);
await state().run(clearWallpaper);
assert.equal(removed,true);
assert.equal(state().canRemoveWallpaper,false);
await importWallpaper('/source/new.png');await tick();
state().changeWallpaper({strength:47});
await assert.rejects(flushAllSaves(),/save or export failed/);
assert.equal(state().message,'');
assert.equal(state().failed,false);
assert.deepEqual(get(toast),{message:'Could not save background settings. Disk full',tone:'error'});
clearToasts();
state().changeWallpaper({strength:75});
await flushAllSaves();await tick();
assert.equal(saved.strength,75);
assert.equal(get(toast),null);
assert.equal(state().failed,false);
assert.equal(state().message,'');
dialog.$destroy();clearMocks();
`));

test("a failed wallpaper write reports once after the dialog closes", () => runSvelteTest(String.raw`
globalThis.window={};
const {get}=await import('svelte/store');
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {flushAllSaves}=await import('./src/lib/workspace/saveDrain.ts');
const {toast,clearToasts}=await import('./src/lib/utils/toast.ts');
const Appearance=await compileHeadless('app/AppearanceDialog');
const invalid='Unexpected file type in application preferences.';
for(const [failure,message,blocksClose] of [[{rejection:invalid},invalid,false],['Disk full','Disk full',true]]){
 let writes=0;
 mockIPC(command=>{
  assert.equal(command,'write_preference');
  writes++;
  throw failure;
 });
 const dialog=await mountHeadless(Appearance);
 dialog.$on('close',()=>dialog.$destroy());
 for(const strength of [20,35,40])dialog.$capture_state().changeWallpaper({strength});
 dialog.$capture_state().requestClose();
 if(blocksClose)await assert.rejects(flushAllSaves(),/save or export failed/);
 await flushAllSaves();
 assert.equal(writes,1);
 assert.deepEqual(get(toast),{message:'Could not save background settings. '+message,tone:'error'});
 clearToasts();
}
clearMocks();
`));

test("wallpaper slider coalesces file writes and normal close drains the last accepted setting", async () => {
  await environment(async f => {
    await initWallpaper();
    const changes = [10, 20, 65].map(strength => setWallpaperSettings({ ...DEFAULT_WALLPAPER, enabled: true, strength }));
    assert.equal(get(wallpaper).settings.strength, 65);
    sealSaveAdmission();
    let closed = false;
    const closing = flushAllSaves().then(() => { closed = true; });
    await turn(); assert.equal(closed, false);
    await assert.rejects(setWallpaperSettings(DEFAULT_WALLPAPER), /app is closing/);
    await Promise.all([...changes, closing]);
    const preferences = f.writes.filter(write => write.path === "/managed/appearance.json");
    assert.equal(preferences.length, 1);
    assert.equal(JSON.parse(preferences[0].text).strength, 65);
  });
});



test("image import/clear use native managed-image commands and persist no source paths or data URLs", async () => {
  await environment(async f => {
    await importWallpaper("/source/photo.webp");
    assert.equal(get(wallpaper).settings.enabled, true);
    assert.deepEqual(get(wallpaper).image, image);
    await clearWallpaper();
    assert.equal(get(wallpaper).image, null);
    assert.equal(get(wallpaper).settings.enabled, false);
    for (const write of f.writes) {
      assert.ok(!write.text.includes("/source") && !write.text.includes("data:image"));
    }
    assert.ok(f.calls.includes("import_wallpaper") && f.calls.includes("clear_wallpaper"));
  });
});

test("slider changes after an image commit persist after its older settings snapshot", async context => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  try {
    await environment(async f => {
      const gate = Promise.withResolvers<void>();
      f.holdWrite(gate.promise);
      const initial = setWallpaperSettings({ enabled: false, strength: 5 });
      context.mock.timers.tick(100);
      await turn();
      assert.equal(f.writes.length, 1, "the preceding file write must hold the queue");

      const earlier = setWallpaperSettings({ enabled: false, strength: 10 });
      const importing = importWallpaper("/source/new.png");
      await turn();
      assert.equal(get(wallpaper).settings.enabled, true, "the imported image must publish before the next slider change");
      const latest = setWallpaperSettings({ ...get(wallpaper).settings, strength: 20 });
      context.mock.timers.tick(100);
      gate.resolve();
      await Promise.all([initial, earlier, importing, latest]);

      const expected = { enabled: true, strength: 20 };
      assert.deepEqual(get(wallpaper).settings, expected);
      assert.deepEqual(JSON.parse(f.files.get("/managed/appearance.json")!), expected);
      assert.deepEqual(JSON.parse(f.cache.get("trivium:wallpaper")!), expected);
    });
  } finally { context.mock.timers.reset(); }
});

test("pending image imports merge later settings and a failed second import retains the first committed copy", async () => {
  await environment(async f => {
    await initWallpaper();
    const gate = Promise.withResolvers<void>(), nextImage = { ...image, dataUrl: "data:image/png;base64,AQ==" };
    let managed = image, imports = 0;
    f.imageHandler(async (command, args) => {
      if (command !== "import_wallpaper") return managed;
      imports += 1;
      if ((args as { path: string }).path === "/source/second") throw { sourceError: "Image decode failed" };
      await gate.promise; managed = nextImage; return managed;
    });
    const first = importWallpaper("/source/first");
    const second = assert.rejects(importWallpaper("/source/second"), /Image decode failed/);
    await turn(); assert.equal(imports, 1, "the second decoder must wait for the first response to commit");
    await setWallpaperSettings({ ...get(wallpaper).settings, strength: 85 });
    gate.resolve(); await Promise.all([first, second]);
    assert.deepEqual(get(wallpaper).image, managed);
    assert.equal(get(wallpaper).settings.strength, 85);
    assert.deepEqual(get(wallpaper).settings, { enabled: true, strength: 85 });
    assert.equal(imports, 2);
    await flushAllSaves();
  });
});

test("managed wallpaper write failures still block normal close", async () => {
  await environment(async f => {
    f.imageHandler(async () => { throw "Could not save the background copy"; });
    await assert.rejects(importWallpaper("/source/image.png"), reason => reason === "Could not save the background copy");
    await assert.rejects(flushAllSaves(), /save or export failed/);
  });
});

test("explicitly disabling a background while an image is importing wins over automatic enable", async () => {
  await environment(async f => {
    await initWallpaper();
    await setWallpaperSettings({ ...get(wallpaper).settings, enabled: true });
    const gate = Promise.withResolvers<void>();
    f.imageHandler(async () => { await gate.promise; return image; });
    const importing = importWallpaper("/source/next");
    await turn();
    await setWallpaperSettings({ ...get(wallpaper).settings, enabled: false });
    gate.resolve(); await importing;
    assert.deepEqual(get(wallpaper).image, image);
    assert.equal(get(wallpaper).settings.enabled, false);
  });
});

test("enabling a background while it is being cleared wins over the automatic disable", async () => {
  await environment(async f => {
    await initWallpaper();
    const gate = Promise.withResolvers<void>();
    f.imageHandler(async command => {
      if (command === "clear_wallpaper") { await gate.promise; return null; }
      return image;
    });
    const clearing = clearWallpaper();
    await turn();
    await setWallpaperSettings({ ...get(wallpaper).settings, enabled: true });
    gate.resolve();
    await clearing;
    assert.equal(get(wallpaper).image, null);
    assert.equal(get(wallpaper).settings.enabled, true);
    assert.equal(JSON.parse(f.files.get("/managed/appearance.json")!).enabled, true);
  });
});

test("late catalog startup reads cannot replace a newly imported definition with the same ID", async () => {
  await environment(async f => {
    const old = custom("catalog-race-theme");
    f.files.set("/managed/themes/catalog-race-theme.json", JSON.stringify(old));
    const gate = Promise.withResolvers<void>();
    let reading = false;
    f.readHandler(async (path, value) => {
      if (!reading && path === "/managed/themes/catalog-race-theme.json") { reading = true; await gate.promise; }
      return value;
    });
    const initial = initTheme();
    await turn(); assert.equal(reading, true);
    const latest = { ...old, name: "New definition", colors: { accent: "#bbddff" } };
    f.files.set("/source/latest.json", JSON.stringify(latest));
    await importThemeFile("/source/latest.json", () => true);
    gate.resolve(); await initial;
    assert.equal(get(theme), "user:catalog-race-theme");
    assert.equal(getUserTheme("user:catalog-race-theme")?.colors.accent, "#bbddff");
  });
});

test("an oversized theme folder includes the saved selection within the read limit", async () => {
  await environment(async f => {
    for (let index = 0; index < MAX_USER_THEMES; index += 1) {
      const id = `bounded-theme-${String(index).padStart(3, "0")}`;
      f.files.set(`/managed/themes/${id}.json`, JSON.stringify(custom(id)));
    }
    f.files.set("/managed/themes/zz-selected.json", JSON.stringify(custom("zz-selected")));
    f.files.set("/managed/theme.json", JSON.stringify({ theme: "user:zz-selected" }));
    await initTheme();
    assert.equal(getUserTheme("user:bounded-theme-000")?.name, "Custom test");
    assert.equal(get(theme), "user:zz-selected");
    assert.equal(f.calls.filter(command => command === "read_import_text").length, MAX_USER_THEMES);
    assert.equal(get(themeSelectionWarning), "");
    assert.match(get(themeCatalogWarning), /Skipped 1 file /);
  });
});

test("a mismatched managed theme cannot shadow another ID or displace the last valid theme", async () => {
  await environment(async f => {
    for (let index = 0; index < MAX_USER_THEMES; index += 1) {
      const id = `regular-${String(index).padStart(3, "0")}`;
      f.files.set(`/managed/themes/${id}.json`, JSON.stringify(custom(id)));
    }
    f.files.set("/managed/themes/zz-mismatch.json", JSON.stringify(custom("foreign-id")));
    f.files.set("/managed/theme.json", JSON.stringify({ theme: "user:zz-mismatch" }));
    await initTheme();
    assert.equal(getUserTheme("user:foreign-id"), null);
    assert.equal(getUserTheme(`user:regular-${MAX_USER_THEMES - 1}`)?.name, "Custom test");
    assert.equal(get(theme), DEFAULT_THEME);
    assert.match(get(themeCatalogWarning), /zz-mismatch.json/);
  });
});

test("a rejected native theme addition keeps the palette and permits confirmed replacement", async () => {
  await environment(async f => {
    f.files.set("/managed/themes/catalog-slot-0.json", JSON.stringify(custom("catalog-slot-0")));
    await setTheme("dark");
    const overflow = custom("catalog-overflow");
    f.files.set("/source/overflow.json", JSON.stringify(overflow));
    f.holdWrite(Promise.reject({ rejection: "Theme catalog is full." }));
    await assert.rejects(importThemeFile("/source/overflow.json"), /Theme catalog is full/);
    f.holdWrite(null);
    assert.equal(get(theme), "dark");
    assert.equal(getUserTheme("user:catalog-overflow"), null);
    assert.equal(f.files.has("/managed/themes/catalog-overflow.json"), false);
    await flushAllSaves();
    registerUserTheme({ ...custom("catalog-slot-0"), name: "Outdated catalog name" });
    const replacement = { ...custom("catalog-slot-0"), name: "Replacement", colors: { accent: "#aaccee" } };
    f.files.set("/source/replacement.json", JSON.stringify(replacement));
    const writesBefore = f.writes.length;
    assert.equal(await importThemeFile("/source/replacement.json", name => {
      assert.equal(name, "Custom test", "use the palette name on disk even when the catalog is stale");
      return false;
    }), null);
    assert.equal(f.writes.length, writesBefore, "cancelling replacement must not write the managed file");
    assert.equal(await importThemeFile("/source/replacement.json", () => true), "user:catalog-slot-0");
    assert.equal(getUserTheme("user:catalog-slot-0")?.colors.accent, "#aaccee");
    assert.equal([...f.files.keys()].filter(path => path.startsWith("/managed/themes/")).length, 1);
  });
});

test("an on-disk duplicate waits for the native replacement decision before writing", async () => {
  await environment(async f => {
    const existing = custom("pending-confirmation");
    const path = "/managed/themes/pending-confirmation.json";
    f.files.set(path, JSON.stringify(existing));
    f.files.set("/source/replacement.json", JSON.stringify({ ...existing, name: "Updated" }));
    const gate = Promise.withResolvers<void>();
    let asked = false;
    const importing = importThemeFile("/source/replacement.json", async name => {
      assert.equal(name, existing.name, "identify the existing palette before the catalog loads");
      asked = true;
      await gate.promise;
      return false;
    });
    await turn();
    assert.equal(asked, true);
    assert.equal(f.writes.length, 0);
    gate.resolve();
    assert.equal(await importing, null);
    assert.equal(f.files.get(path), JSON.stringify(existing));
    assert.equal(f.writes.length, 0);
  });
});

test("a damaged or mismatched theme prompts with its filename even if a cached name exists", async () => {
  await environment(async f => {
    const profile = custom("invalid-target");
    registerUserTheme(profile);
    f.files.set("/source/replacement.json", JSON.stringify(profile));
    for (const text of ["{", JSON.stringify(custom("different-id"))]) {
      f.files.set("/managed/themes/invalid-target.json", text);
      assert.equal(await importThemeFile("/source/replacement.json", name => {
        assert.equal(name, "invalid-target.json");
        return false;
      }), null);
    }
    assert.equal(f.writes.length, 0);
  });
});

test("a denied wallpaper picker source does not block close", async () => {
  await environment(async f => {
    f.imageHandler(async command => {
      assert.equal(command, "import_wallpaper");
      throw { sourceError: "Choose the import file in the file picker first." };
    });
    await assert.rejects(importWallpaper("/source/denied.png"), /Choose the import file/);
    await flushAllSaves();
  });
});
