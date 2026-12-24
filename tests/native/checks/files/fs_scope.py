"""Exercise the actual renderer IPC file boundary, without granting test access."""
from __future__ import annotations

import os
import json
from pathlib import Path
import uuid

from checks.appearance.appearance import _profile_directory
from native_file_picker import approve_test_input, approve_test_output


def _read(web, path: Path) -> dict:
    return web.async_script("""
      const done=arguments[arguments.length-1];
      window.__TAURI_INTERNALS__.invoke('plugin:fs|read_text_file',{path:arguments[0]})
        .then(value=>done({ok:true,text:new TextDecoder().decode(
          value instanceof ArrayBuffer?value:Uint8Array.from(value))}),
          error=>done({ok:false,denied:/forbidden|not allowed/i.test(String(error))}));
    """, str(path))


def _write(web, path: Path, text: str) -> dict:
    return web.async_script("""
      const done=arguments[arguments.length-1];
      window.__TAURI_INTERNALS__.invoke('plugin:fs|write_text_file',new TextEncoder().encode(arguments[1]),
        {headers:{path:encodeURIComponent(arguments[0]),options:'{}'}})
        .then(()=>done({ok:true}),error=>done({ok:false,denied:/forbidden|not allowed/i.test(String(error))}));
    """, str(path), text)


def _save_profile(web, profile_id: str, text: str) -> dict:
    return web.async_script("""
      const done=arguments[arguments.length-1];
      window.__TAURI_INTERNALS__.invoke('save_theme_profile',{id:arguments[0],text:arguments[1]})
        .then(()=>done({ok:true}),error=>done({ok:false,error:String(error)}));
    """, profile_id, text)


def _record_refusal(web, before: int, command: str, error: str, report: dict) -> None:
    entries = [entry for entry in web.trace(after=before) if entry["name"] == command and entry.get("error") == error]
    assert len(entries) == 1, "The file boundary must report the expected refusal exactly once"
    report.setdefault("boundary_expected_errors", []).append({
        key: entries[0][key] for key in ("name", "request", "error")
    })


def _import(web, path: Path, kind: str, report: dict) -> dict:
    command = "import_wallpaper" if kind == "wallpaper" else "read_import_text"
    request = {"path": str(path)}
    if kind != "wallpaper":
        request["kind"] = kind
    before = web.checkpoint()
    expected = "Choose the import file in the file picker first."
    result = web.async_script("""
      const [command,request,expected,done]=arguments;
      window.__TAURI_INTERNALS__.invoke(command,request)
        .then(text=>done({ok:true,text}),error=>done({ok:false,
          denied:(command==='import_wallpaper'?error?.sourceError:error)===expected}));
    """, command, request, expected)
    if not result["ok"]:
        _record_refusal(web, before, command, expected, report)
    return result


def _export_theme(web, path: Path, contents: str, *, denied=False, report: dict) -> None:
    command = "export_definition_file"
    before = web.checkpoint()
    error = web.async_script("""
      const done=arguments[arguments.length-1];
      window.__TAURI_INTERNALS__.invoke(arguments[0],{kind:'theme',destination:arguments[1],contents:arguments[2]})
        .then(()=>done(null),error=>done(error?.rejection ?? String(error)));
    """, command, str(path), contents)
    if denied:
        assert error == "Choose the output file in the Save dialog first."
        _record_refusal(web, before, command, error, report)
    else:
        assert error is None, "A single native Save choice must permit one export to the approved path"


def verify_fs_scope(web, root: Path, report: dict) -> None:
    directory = _profile_directory(web, root)
    token = uuid.uuid4().hex[:10]
    themes = directory / "themes"
    themes.mkdir(exist_ok=True)
    external = root / f"fs-private-{token}.json"
    internal = directory / f"fs-private-{token}.json"
    sibling = root / f"fs-sibling-{token}.json"
    destination = root / f"fs-picked-{token}.json"
    profile = themes / f"fs-profile-{token}.json"
    nested = themes / f"fs-nested-{token}"
    nested_profile = nested / "private.json"
    non_json = themes / f"fs-profile-{token}.json.bak"
    linked = themes / f"fs-link-{token}.json"
    preference = directory / "table-text-size.json"
    old_preference = preference.read_bytes() if preference.exists() else None
    sentinel = '{"private":"not selected"}'
    profile_text = json.dumps({"type": "trivium-theme", "id": profile.stem,
                               "name": "Boundary fixture", "base": "dark", "colors": {}})
    try:
        nested.mkdir()
        for path in (nested_profile, non_json):
            path.write_text(sentinel, encoding="utf-8")
            assert _read(web, path) == {"ok": False, "denied": True}
            assert _write(web, path, "changed") == {"ok": False, "denied": True}
            assert _import(web, path, "theme", report) == {"ok": False, "denied": True}
            assert path.read_text(encoding="utf-8") == sentinel
        for path in (external, internal, sibling):
            path.write_text(sentinel, encoding="utf-8")
            assert _read(web, path) == {"ok": False, "denied": True}
            assert _write(web, path, "changed") == {"ok": False, "denied": True}
            assert path.read_text(encoding="utf-8") == sentinel
            for kind in ("theme", "pattern", "wallpaper"):
                assert _import(web, path, kind, report) == {"ok": False, "denied": True}

        preference.write_text("100", encoding="utf-8")
        assert _read(web, preference) == {"ok": False, "denied": True}
        assert _write(web, preference, "85") == {"ok": False, "denied": True}
        assert web.async_script("""
          const done=arguments[arguments.length-1],key='table-text-size.json';
          const invoke=window.__TAURI_INTERNALS__.invoke;
          invoke('write_preference',{key,text:'85'}).then(()=>invoke('read_preference',{key})).then(done);
        """) == "85"
        assert preference.read_text(encoding="utf-8") == "85"

        assert _write(web, profile, profile_text) == {"ok": False, "denied": True}
        assert not profile.exists()
        assert _save_profile(web, profile.stem, profile_text) == {"ok": True}
        assert profile.read_text(encoding="utf-8") == profile_text
        assert _read(web, profile) == {"ok": False, "denied": True}
        assert _import(web, profile, "theme", report) == {"ok": True, "text": profile_text}
        assert _import(web, profile, "pattern", report) == {"ok": False, "denied": True}

        symlink_checked = False
        if os.name != "nt":
            linked.symlink_to(external)
            assert _write(web, linked, "changed") == {"ok": False, "denied": True}
            assert _import(web, linked, "theme", report) == {"ok": False, "denied": True}
            assert external.read_text(encoding="utf-8") == sentinel
            symlink_checked = True
        picked = Path(approve_test_input(web, external, "theme"))
        assert _read(web, picked) == {"ok": False, "denied": True}
        assert _write(web, picked, "changed") == {"ok": False, "denied": True}
        _export_theme(web, picked, profile_text, denied=True, report=report)
        assert _import(web, picked, "theme", report) == {"ok": True, "text": sentinel}
        assert _import(web, picked, "theme", report) == {"ok": False, "denied": True}
        assert _import(web, picked, "pattern", report) == {"ok": False, "denied": True}
        assert _import(web, picked, "wallpaper", report) == {"ok": False, "denied": True}
        approve_test_input(web, external, "pattern")
        assert _import(web, picked, "pattern", report) == {"ok": True, "text": sentinel}
        assert _import(web, picked, "pattern", report) == {"ok": False, "denied": True}
        assert _write(web, destination, profile_text) == {"ok": False, "denied": True}
        assert not destination.exists()
        approve_test_output(web, destination, "theme")
        assert _write(web, destination, profile_text) == {"ok": False, "denied": True}
        _export_theme(web, destination, profile_text, report=report)
        _export_theme(web, destination, sentinel, denied=True, report=report)
        assert _read(web, destination) == {"ok": False, "denied": True}
        assert destination.read_text(encoding="utf-8") == profile_text
        assert external.read_text(encoding="utf-8") == sentinel
        assert _read(web, sibling) == {"ok": False, "denied": True}
        assert _write(web, sibling, "changed") == {"ok": False, "denied": True}
        assert _import(web, sibling, "theme", report) == {"ok": False, "denied": True}
        assert sibling.read_text(encoding="utf-8") == sentinel
        report["fs_scope"] = {"unselected_reads_and_writes_denied": True,
            "unrelated_app_data_denied": True, "unselected_bounded_import_denied": True,
            "unselected_wallpaper_denied_before_decode": True,
            "preference_read_write": True, "managed_theme_atomic_write_and_bounded_read": True,
            "managed_theme_generic_write_denied": True,
            "managed_theme_is_not_pattern_import_permission": True,
            "nested_and_non_json_theme_paths_denied": True,
            "symlink_escape_denied": symlink_checked,
            "native_open_and_save_grants": True, "selected_input_generic_write_denied": True,
            "picked_file_does_not_grant_siblings": True,
            "picker_grants_are_purpose_scoped_and_consumed_once": True}
    finally:
        for path in (linked, profile, external, internal, sibling, destination, nested_profile, non_json):
            path.unlink(missing_ok=True)
        if nested.exists():
            nested.rmdir()
        if old_preference is None:
            preference.unlink(missing_ok=True)
        else:
            preference.write_bytes(old_preference)
