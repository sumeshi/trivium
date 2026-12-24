import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { beginThemePreview, importThemeFile, initTheme, setTheme, theme } from "./theme.ts";
import { createThemeDraft, THEME_FIELDS, themeContrastWarning, validThemeDraft, withPreviewColor } from "./themeEditor.ts";
import { EDITABLE_THEME_COLORS, getUserTheme, normalizeThemeHex, themeTokens } from "./themeModel.ts";
import { flushAllSaves, reopenSaveAdmission, sealSaveAdmission } from "../workspace/saveDrain.ts";

const turn = () => new Promise<void>(resolve => setImmediate(resolve));
function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>(yes => { resolve = yes; });
  return { promise, resolve };
}

async function environment(run: (f: {
  files: Map<string, string>; cache: Map<string, string>; styles: Map<string, string>; attrs: Map<string, string>;
  writes: string[]; hold: (value: Promise<void> | null) => void;
  fail: (value: boolean | ((destination: string) => boolean)) => void;
  holdRead: (path: string, value: Promise<void>) => void;
}) => Promise<void>) {
  reopenSaveAdmission(); await flushAllSaves().catch(() => {});
  const previous = new Map(["window", "document", "localStorage"].map(key => [key, Object.getOwnPropertyDescriptor(globalThis, key)]));
  const files = new Map<string, string>(), cache = new Map<string, string>(), styles = new Map<string, string>(), attrs = new Map<string, string>();
  const writes: string[] = [], reads = new Map<string, Promise<void>>();
  let gate: Promise<void> | null = null;
  let fail: boolean | ((destination: string) => boolean) = false;
  Object.defineProperty(globalThis, "document", { configurable: true, value: { documentElement: {
    setAttribute: (key: string, value: string) => attrs.set(key, value),
    style: { setProperty: (key: string, value: string) => styles.set(key, value), removeProperty: (key: string) => styles.delete(key) },
  } } });
  Object.defineProperty(globalThis, "localStorage", { configurable: true, value: {
    getItem: (key: string) => cache.get(key) ?? null, setItem: (key: string, value: string) => cache.set(key, value),
  } });
  Object.defineProperty(globalThis, "window", { configurable: true, value: { __TAURI_INTERNALS__: {
    invoke: async (command: string, args: unknown) => {
      if (command === "plugin:path|resolve_directory") return "/managed";
      if (command === "plugin:path|join") return (args as { paths: string[] }).paths.join("/");
      if (command === "plugin:fs|mkdir") return;
      if (command === "plugin:fs|read_dir") return [...files.keys()].filter(path => path.startsWith("/managed/themes/"))
        .map(path => ({ name: path.split("/").at(-1), isFile: true }));
      const path = command === "read_preference" ? `/managed/${(args as { key: string }).key}` : (args as { path: string })?.path;
      if (command === "read_preference" || command === "read_import_text") {
        await reads.get(path);
        const text = files.get(path) ?? "";
        return text;
      }
      if (command === "write_preference" || command === "save_theme_profile") {
        const profile = args as { id: string; key: string; text: string; expected: string | null };
        const destination = command === "save_theme_profile" ? `/managed/themes/${profile.id}.json`
          : `/managed/${profile.key}`;
        writes.push(destination); await gate;
        if (typeof fail === "function" ? fail(destination) : fail) throw new Error("Theme disk failure");
        if (command === "save_theme_profile" && profile.expected !== (files.get(destination) ?? null)) {
          throw { catalogError: "This theme changed." };
        }
        files.set(destination, profile.text); return;
      }
      throw new Error(`Unexpected theme operation: ${command}`);
    },
  } } });
  try { await run({ files, cache, styles, attrs, writes, hold: value => { gate = value; }, fail: value => { fail = value; },
    holdRead: (path, value) => { reads.set(path, value); } }); }
  finally {
    reopenSaveAdmission(); await flushAllSaves().catch(() => {});
    for (const [key, descriptor] of previous) {
      if (descriptor) Object.defineProperty(globalThis, key, descriptor); else Reflect.deleteProperty(globalThis, key);
    }
  }
}

test("six theme controls retain inherited colors without changing built-in or semantic values", () => {
  const original = themeTokens("dark");
  const draft = createThemeDraft("dark", "editor-model-copy");
  assert.deepEqual(THEME_FIELDS.map(field => field.key), ["bg", "surface", "fg", "muted", "accent", "border"]);
  assert.deepEqual(Object.keys(draft.colors).sort(), EDITABLE_THEME_COLORS.filter(key => key !== "accent-border").sort());
  const painted = withPreviewColor(draft, "surface", "#AbC");
  assert.equal(painted.colors.surface, "#aabbcc");
  assert.equal(draft.colors.surface, original.surface);
  assert.equal(themeTokens("dark").positive, original.positive);
  assert.equal(themeTokens("dark").surface, original.surface);
  assert.equal(withPreviewColor(painted, "surface", "#a"), painted);
  assert.equal(normalizeThemeHex("#12345678"), null);
  assert.equal(validThemeDraft({ ...draft, colors: { ...draft.colors, fg: "#1" } }), null);
  assert.equal(validThemeDraft({ ...draft, name: " " }), null);
  assert.ok(validThemeDraft(draft));
  assert.equal(themeContrastWarning(draft), "");
  assert.match(themeContrastWarning({ ...draft, colors: { ...draft.colors, surface: draft.colors.fg } }), /Main text.*table background/);
  const sameBackground = { ...draft, colors: { ...draft.colors, fg: draft.colors.bg } };
  assert.match(themeContrastWarning(sameBackground), /Main text.*window background/);
  assert.equal(validThemeDraft(sameBackground), null);
  assert.match(themeContrastWarning({ ...draft, colors: { ...draft.colors, "surface-weak": draft.colors.fg } }), /Main text.*weak surface/);
  assert.match(themeContrastWarning({ ...draft, colors: { ...draft.colors, muted: draft.colors["surface-weak"] } }), /Secondary text.*low contrast/);
  assert.match(themeContrastWarning({ ...draft, colors: { ...draft.colors, accent: draft.colors.bg } }), /Accent has low contrast/);
  assert.match(themeContrastWarning({ ...draft, colors: { ...draft.colors, "accent-contrast": draft.colors.accent } }), /Accent text.*low contrast/);
  assert.match(themeContrastWarning({ ...draft, colors: { ...draft.colors, "accent-border": draft.colors.surface } }), /Focus indicator.*low contrast/);
  assert.match(themeContrastWarning({ ...draft, colors: { ...draft.colors, "border-strong": draft.colors.surface } }), /Control border.*low contrast/);
});

test("low-contrast drafts and imports are rejected before writing", async () => {
  await environment(async f => {
    const draft = createThemeDraft("dark", "editor-contrast-copy");
    const sameBackground = { ...draft, colors: { ...draft.colors, fg: draft.colors.bg } };
    const weakSurface = { ...draft, colors: { ...draft.colors, "surface-weak": draft.colors.fg } };
    const preview = beginThemePreview();
    assert.ok(preview.apply(sameBackground), "editor preview still paints the warning draft");
    assert.throws(() => preview.save(sameBackground), /Main text.*low contrast/);
    preview.cancel();
    for (const [id, definition] of [["low-contrast-bg", sameBackground], ["low-contrast-weak", weakSurface]] as const) {
      const path = `/source/${id}.json`;
      f.files.set(path, JSON.stringify({ ...definition, id }));
      await assert.rejects(importThemeFile(path), /low contrast/);
      assert.equal(getUserTheme(`user:${id}`), null);
      assert.equal(f.files.has(`/managed/themes/${id}.json`), false);
    }
    assert.deepEqual(f.writes, []);
  });
});

test("editing previews paint only and cancel restores the selected theme without writing preferences", async () => {
  await environment(async f => {
    await setTheme("dark");
    const files = [...f.files], cache = [...f.cache], writes = f.writes.length;
    const preview = beginThemePreview(), draft = createThemeDraft("dark", "editor-cancel-copy");
    preview.apply(withPreviewColor(draft, "accent", "#123456"));
    assert.equal(f.styles.get("--accent"), "#123456");
    assert.equal(f.styles.has("--accent-border"), false);
    assert.equal(get(theme), "dark");
    await turn();
    assert.deepEqual([...f.files], files); assert.deepEqual([...f.cache], cache);
    assert.equal(f.writes.length, writes); assert.equal(getUserTheme("user:editor-cancel-copy"), null);
    assert.throws(() => preview.save({ ...draft, colors: { ...draft.colors, accent: "#1" } }));
    preview.cancel();
    assert.equal(f.styles.size, 0); assert.equal(f.attrs.get("data-theme"), "dark");
    assert.equal(f.writes.length, writes);
    await flushAllSaves();
  });
});

test("a preview cancelled before or after startup finishes restores the saved theme", async () => {
  await environment(async f => {
    for (const closeEarly of [true, false]) {
      await setTheme("light");
      const gate = deferred();
      f.files.set("/managed/theme.json", JSON.stringify({ version: 2, theme: "dark" }));
      f.holdRead("/managed/theme.json", gate.promise);
      const startup = initTheme();
      await turn();
      const preview = beginThemePreview();
      preview.apply(createThemeDraft("trivium", "startup-copy"));
      if (closeEarly) preview.cancel();
      gate.resolve();
      await startup;
      assert.equal(get(theme), "dark");
      if (!closeEarly) {
        assert.equal(f.attrs.get("data-theme"), "trivium");
        preview.cancel();
      }
      assert.equal(f.attrs.get("data-theme"), "dark");
    }
  });
});

test("saving a builtin copy and editing the saved profile retain its ID and persisted colors", async () => {
  await environment(async f => {
    await setTheme("dark");
    const draft = createThemeDraft("dark", "editor-roundtrip-copy");
    draft.name = "Investigation palette"; draft.colors.accent = "#bbddff";
    const preview = beginThemePreview(); preview.apply(draft);
    assert.equal(await preview.save(draft), "user:editor-roundtrip-copy");
    assert.equal(get(theme), "user:editor-roundtrip-copy");
    assert.equal(JSON.parse(f.files.get("/managed/theme.json")!).theme, get(theme));
    assert.equal(JSON.parse(f.cache.get("trivium:theme")!).theme, get(theme));
    const saved = JSON.parse(f.files.get("/managed/themes/editor-roundtrip-copy.json")!);
    assert.equal(saved.name, draft.name); assert.equal(saved.colors.accent, "#bbddff");
    assert.equal(Object.hasOwn(saved.colors, "accent-border"), false);
    const editing = createThemeDraft(get(theme), "unused-new-id");
    assert.equal(editing.id, draft.id);
    editing.colors.accent = "#aaccee";
    const next = beginThemePreview(); await next.save(editing);
    assert.equal(get(theme), "user:editor-roundtrip-copy");
    assert.equal(getUserTheme(get(theme))?.colors.accent, "#aaccee");
    assert.equal([...f.files.keys()].filter(path => path.startsWith("/managed/themes/")).length, 1);
  });
});

test("accent edits inherit focus color unless the imported profile specifies one", async () => {
  await environment(async f => {
    for (const [id, border] of [["editor-auto-focus", undefined], ["editor-fixed-focus", "#729ace"]]) {
      const path = `/source/${id}.json`;
      f.files.set(path, JSON.stringify({ type: "trivium-theme", version: 1, id, name: id, base: "trivium",
        colors: { accent: "#9ec5ef", "accent-border": border, "surface-weak": "#223344" } }));
      const imported = await importThemeFile(path);
      assert.ok(imported);
      const draft = createThemeDraft(imported, "unused-new-id");
      assert.equal(Object.hasOwn(draft.colors, "accent-border"), border !== undefined);
      const preview = beginThemePreview();
      const edited = withPreviewColor(draft, "accent", "#abcdef");
      assert.ok(preview.apply(edited));
      assert.equal(f.styles.get("--accent"), "#abcdef");
      assert.equal(f.styles.get("--accent-border"), border);
      await preview.save(edited);
      const stored = getUserTheme(imported)!;
      assert.equal(stored.colors["accent-border"], border);
      assert.equal(stored.colors["surface-weak"], "#223344");
    }
  });
});

test("a newer explicit theme selection wins over a pending save and its eventual cancel", async () => {
  await environment(async f => {
    await setTheme("dark");
    const gate = deferred(); f.hold(gate.promise);
    const preview = beginThemePreview(), draft = createThemeDraft("dark", "editor-late-copy");
    const saving = preview.save(draft);
    await turn();
    const selected = setTheme("light");
    assert.equal(get(theme), "light");
    gate.resolve(); await Promise.all([saving, selected]);
    preview.cancel();
    assert.equal(get(theme), "light"); assert.equal(f.attrs.get("data-theme"), "light");
    assert.equal(f.styles.size, 0);
    assert.equal(JSON.parse(f.files.get("/managed/theme.json")!).theme, "light");
    assert.ok(f.files.has("/managed/themes/editor-late-copy.json"));
  });
});

test("cancelled and superseded previews cannot save or repaint over a newer choice", async () => {
  await environment(async f => {
    await setTheme("dark");
    const draft = createThemeDraft("dark", "editor-superseded-copy");
    const old = beginThemePreview(); old.apply(draft);
    const latest = beginThemePreview(); latest.apply(withPreviewColor(draft, "accent", "#112233"));
    old.cancel(); assert.equal(f.styles.get("--accent"), "#112233");
    assert.equal(old.apply(draft), false);
    await assert.rejects(old.save(draft), /selected theme changed/);
    latest.cancel(); assert.equal(f.styles.size, 0);
    await flushAllSaves();
  });
});

test("normal close waits for an accepted theme save including its selected preference", async () => {
  await environment(async f => {
    await setTheme("dark");
    const gate = deferred(); f.hold(gate.promise);
    const preview = beginThemePreview(), draft = createThemeDraft("dark", "editor-drained-copy");
    const saving = preview.save(draft); sealSaveAdmission();
    let finished = false;
    const closing = flushAllSaves().then(() => { finished = true; });
    await turn(); assert.equal(finished, false);
    gate.resolve(); await Promise.all([saving, closing]);
    assert.equal(JSON.parse(f.files.get("/managed/theme.json")!).theme, "user:editor-drained-copy");
    assert.ok(f.files.has("/managed/themes/editor-drained-copy.json"));
  });
});

test("failed saves retain the current palette and never register a draft as a saved theme", async () => {
  await environment(async f => {
    await setTheme("dark"); f.fail(true);
    const preview = beginThemePreview(), draft = createThemeDraft("dark", "editor-failed-copy");
    preview.apply(withPreviewColor(draft, "accent", "#445566"));
    await assert.rejects(preview.save(draft), /Theme disk failure/);
    assert.equal(get(theme), "dark"); assert.equal(getUserTheme("user:editor-failed-copy"), null);
    preview.cancel(); assert.equal(f.styles.size, 0);
    await assert.rejects(flushAllSaves(), /save or export failed/);
  });
});

test("stale edits and confirmed imports protect a newer theme without blocking close", async () => {
  await environment(async f => {
    const original = createThemeDraft("dark", "editor-conflict");
    const path = "/managed/themes/editor-conflict.json";
    f.files.set("/source/theme.json", JSON.stringify(original));
    await importThemeFile("/source/theme.json");
    const preview = beginThemePreview();
    const edited = withPreviewColor(original, "accent", "#aaccee");
    const newer = JSON.stringify({ ...original, name: "Newer" });
    f.files.set(path, newer);
    await assert.rejects(preview.save(edited), /theme changed/);
    assert.equal(f.files.get(path), newer);
    assert.ok(preview.apply(edited));
    preview.cancel();
    await assert.rejects(importThemeFile("/source/theme.json", () => {
      f.files.set(path, JSON.stringify(edited));
      return true;
    }), /theme changed/);
    assert.equal(f.files.get(path), JSON.stringify(edited));
    await flushAllSaves();
  });
});

test("a failed replacement retains the saved profile and its selected palette", async () => {
  await environment(async f => {
    await setTheme("dark");
    const draft = createThemeDraft("dark", "editor-preserved-copy");
    const first = beginThemePreview(); await first.save(draft);
    const path = "/managed/themes/editor-preserved-copy.json", original = f.files.get(path);
    const editing = withPreviewColor(createThemeDraft(get(theme), "unused"), "accent", "#aaccee");
    f.fail(true);
    const preview = beginThemePreview(); preview.apply(editing);
    await assert.rejects(preview.save(editing), /Theme disk failure/);
    preview.cancel();
    assert.equal(f.files.get(path), original);
    assert.equal(getUserTheme(get(theme))?.colors.accent, draft.colors.accent);
    assert.equal(f.styles.get("--accent"), draft.colors.accent);
    await assert.rejects(flushAllSaves(), /save or export failed/);
  });
});

test("a preference-only failure reports the committed profile and keeps its palette consistent", async () => {
  await environment(async f => {
    await setTheme("dark");
    const draft = createThemeDraft("dark", "editor-preference-failure");
    await beginThemePreview().save(draft);
    const changed = withPreviewColor(draft, "accent", "#aaccee");
    f.fail(destination => destination === "/managed/theme.json");
    const preview = beginThemePreview(); preview.apply(changed);
    await assert.rejects(preview.save(changed), /Theme saved, but its selection preference could not be stored/);
    assert.equal(JSON.parse(f.files.get("/managed/themes/editor-preference-failure.json")!).colors.accent, "#aaccee");
    assert.equal(getUserTheme(get(theme))?.colors.accent, "#aaccee");
    assert.equal(f.styles.get("--accent"), "#aaccee");
    preview.cancel();
    assert.equal(f.styles.get("--accent"), "#aaccee", "Cancel cannot paint a stale definition over the committed profile");
    await assert.rejects(flushAllSaves(), /save or export failed/);
  });
});

test("a preference failure still advances the editor baseline for a later save", async () => {
  await environment(async f => {
    await setTheme("dark");
    const draft = createThemeDraft("dark", "editor-retry");
    const preview = beginThemePreview();
    f.fail(destination => destination === "/managed/theme.json");
    await assert.rejects(preview.save(draft), /selection preference/);
    await assert.rejects(flushAllSaves(), /save or export failed/);
    f.fail(false);
    await preview.save({ ...draft, name: "Edited again" });
    assert.equal(getUserTheme(get(theme))?.name, "Edited again");
    await flushAllSaves();
  });
});

test("out-of-order file reads cannot make an older import replace a newer successful one", async () => {
  await environment(async f => {
    await setTheme("dark");
    const slow = createThemeDraft("dark", "editor-import-old"), fast = createThemeDraft("dark", "editor-import-new");
    f.files.set("/source/slow.json", JSON.stringify(slow)); f.files.set("/source/fast.json", JSON.stringify(fast));
    const read = deferred(); f.holdRead("/source/slow.json", read.promise);
    const old = importThemeFile("/source/slow.json"); await turn();
    await importThemeFile("/source/fast.json");
    read.resolve(); await old;
    assert.equal(get(theme), "user:editor-import-new");
    assert.equal(JSON.parse(f.files.get("/managed/theme.json")!).theme, "user:editor-import-new");
    assert.ok(f.files.has("/managed/themes/editor-import-old.json"));
  });
});
