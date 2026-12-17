from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any

from row_navigation import wait_for
from runtime import REPO_ROOT

if TYPE_CHECKING:
    from workspace_ui import NativeApp


def verify_themes(app: NativeApp, root: Path, evidence: Path, report: dict[str, Any]) -> None:
    definitions = REPO_ROOT / "definitions"
    theme_definitions = [json.loads(path.read_text(encoding="utf-8")) for path in (definitions / "themes").glob("*.json")]
    catalog = {definition["id"]: definition for definition in theme_definitions}
    base_tokens = json.loads((definitions / "theme-base.json").read_text(encoding="utf-8"))
    web = app.web
    selector = 'select[aria-label="Theme"]'
    web.named("Workspace options")
    if web.script("return CSS.supports('appearance: base-select') && CSS.supports('selector(::picker(select))');"):
        web.script("document.querySelector(arguments[0]).focus();", selector)
        web.press(" ")
        wait_for(lambda: web.script("return document.querySelector(arguments[0]).matches(':open');", selector),
                 bool, "Space opens the theme list")
        assert web.script("""
          const select = document.querySelector(arguments[0]);
          const list = getComputedStyle(select, '::picker(select)');
          const menu = getComputedStyle(select.closest('.workspace-options'));
          return list.borderColor === menu.borderColor && list.backgroundColor === menu.backgroundColor;
        """, selector), "The theme list uses the workspace menu colors"
        web.press("\ue00c")
        wait_for(lambda: web.script("""
          const select = document.querySelector(arguments[0]);
          return !select.matches(':open') && select.closest('details').open && document.activeElement === select;
        """, selector), bool, "Escape dismisses only the theme list")
    available = web.script("return Array.from(document.querySelector(arguments[0]).options, option => option.value);", selector)
    assert len(available) == len(catalog) and set(available) == catalog.keys(), available
    orders = [catalog[theme]["order"] for theme in available]
    assert orders == sorted(orders), available
    # Use a non-default theme for the one restart so fallback cannot pass it.
    representative = next(theme for theme in reversed(available) if theme != "light")

    def saved_themes() -> list[str | None]:
        try:
            return [json.loads(path.read_text(encoding="utf-8")).get("theme") for path in root.rglob("theme.json")]
        except (OSError, json.JSONDecodeError):
            return []

    def apply(theme: str) -> None:
        if web.script("return document.documentElement.dataset.theme;") == theme:
            web.choose(selector, "light" if theme != "light" else representative)
        web.choose(selector, theme)
        wait_for(lambda: web.script("return document.documentElement.dataset.theme;"),
                 lambda value: value == theme, f"{theme} CSS variables applied")
        wait_for(saved_themes, lambda value: theme in value, f"{theme} written to native settings")

    for theme in available:
        apply(theme)
        surfaces = web.script("""
          const canvas = document.createElement('canvas').getContext('2d');
          const style = getComputedStyle(document.documentElement);
          return ['--bg', '--surface'].map(name => {
            canvas.clearRect(0, 0, 1, 1);
            canvas.fillStyle = 'transparent';
            canvas.fillStyle = style.getPropertyValue(name);
            canvas.fillRect(0, 0, 1, 1);
            return [...canvas.getImageData(0, 0, 1, 1).data];
          });
        """)
        tokens = base_tokens | catalog[theme]["tokens"]
        expected = [[*bytes.fromhex(tokens[name][1:]), 255] for name in ("bg", "surface")]
        assert surfaces == expected, (theme, surfaces, expected)
        web.screenshot(evidence / f"theme-{theme}.png")
    if available[-1] != representative:
        apply(representative)
    app.end_session()
    web = app.start()
    wait_for(lambda: web.script("return document.documentElement.dataset.theme;"),
             lambda value: value == representative, f"{representative} survives actual native restart")
    report["themes"] = {"applied_and_rendered": available, "restored_after_native_restart": representative}
