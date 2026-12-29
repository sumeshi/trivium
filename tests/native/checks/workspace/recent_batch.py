"""A mixed import followed by reopening and deleting a subset from Recent."""
from __future__ import annotations

from pathlib import Path

from checks.files.import_recovery import _install_picker
from checks.workspace.feedback import _settle
from checks.workspace.tab_menu import _active, _menu
from fixture_cleanup import wait_for_tab_closed
from native_file_picker import approve_test_input
from row_navigation import wait_for


def verify_recent_batch(web, root: Path, evidence: Path) -> None:
    previous, total = web.query(), web.state()["total"]
    sources = {
        root / "Security-01.csv": b"Time,EventID,User,Raw\n2026-01-01T09:41:00Z,4624,alice,first\n",
        root / "Security-02.csv": b"Time,EventID,User,Raw\n2026-01-01T09:42:00Z,4625,bob,second\n",
        root / "Proxy.csv": b"Time,Host,User,Raw\n09:43,proxy,alice,third\n",
    }
    web.close_drawer()
    web.named("Open project menu")
    _install_picker(web)
    try:
        for path, contents in sources.items():
            path.write_bytes(contents)
        web.script("window.__recoveryPicker.path=arguments[0];", [approve_test_input(web, path) for path in sources])
        web.named("Choose files", ".workspace-drawer")
    finally:
        web.script("window.__recoveryPicker.restore();delete window.__recoveryPicker;")
    web.named("Preview import", ".workspace-drawer")
    for event in ("scroll", "resize"):
        web.named("Choose columns to import", ".workspace-drawer")
        web.node("#import-columns input:focus")
        web.script("""
          const target = arguments[0] === 'resize' ? window : document.querySelector('.drawer-content');
          target.dispatchEvent(new Event(arguments[0]));
        """, event)
        web.node(".import-preview .column-picker button[aria-expanded=false]:focus")
    web.named("Choose columns to import", ".workspace-drawer")
    web.tap(web.node('#import-columns label[title="Raw"]'))
    web.press("\ue00c")
    wait_for(lambda: web.script("return document.activeElement.matches('.import-preview summary');"),
             bool, "refreshing the preview keeps focus on its summary")
    web.named("Apply to matching files", ".import-preview", keyboard=True)
    wait_for(lambda: web.script("return [...document.querySelectorAll('.pending-files button')].map(e=>e.querySelector('.column-count')?.textContent??null)"),
             lambda counts: counts == ["3/4 columns", "3/4 columns", None],
             "only complete matching headers share the selection")
    assert web.script("return document.activeElement.matches('.apply-columns');")
    _settle(web)
    web.screenshot(evidence / "import-matching-columns.png")
    web.click(web.node(".import-options summary"))
    start = web.checkpoint()
    web.choose('select[aria-label="Import encoding"]', "utf-8")
    wait_for(lambda: web.script("return !document.querySelector('.import-panel .primary').disabled"),
             bool, "encoding changes revalidate both column selections")
    reads = [Path(e["request"]["path"]).name for e in web.trace(after=start) if e["name"] == "preview_import"]
    assert sorted(reads) == ["Security-01.csv", "Security-02.csv"], reads
    web.named("Import and open", ".workspace-drawer")
    wait_for(lambda: web.script("return !document.querySelector('.workspace-drawer')"), bool, "multiple logs imported")
    web.results(1)
    saved = {item["meta"]["source_file_name"]: item["meta"] for item in web.saved_projects()}
    projects = [saved[path.name] for path in sources]
    assert all("columns" not in meta and "import_report" not in meta for meta in projects)
    schemas = [web.command("load_log_schema", {"projectId": meta["id"]}, request=True) for meta in projects]
    assert [[c["label"] for c in schema["columns"]] for schema in schemas] == [
        ["Time", "EventID", "User"], ["Time", "EventID", "User"], ["Time", "Host", "User", "Raw"]]
    for meta in projects[:2]:
        web.tab(meta["id"])
        web.results(1)
        web.named("Actions for column User")
        web.named("Hide this column", ".column-context-menu")
        web.write('[aria-label="Search rows"]', "462")
        web.applied(projectId=meta["id"], search="462")
        web.named("Close " + meta["source_file_name"])
        wait_for_tab_closed(web, meta["id"])

    def open_recent():
        web.named("Open project menu")
        wait_for(lambda: web.script("const d=document.querySelector('.workspace-drawer');return d&&!d.getAnimations().some(a=>a.pending||a.playState==='running')"),
                 bool, "Recent is stationary")

    def select(metas):
        for meta in metas:
            web.click(web.node(f'input[aria-label="Select {meta["name"]}"]'))

    open_recent()
    select(projects[:1])
    all_projects = web.node('input[aria-label="Select all recent projects"]')
    assert web.script("return arguments[0].indeterminate", all_projects)
    web.click(web.script("return arguments[0].labels[0]", all_projects))
    assert web.script("return !document.querySelector('.project-row input:not(:checked)')")
    assert web.script("""
        const bar = document.querySelector('.project-selection');
        const row = document.querySelector('.project-row');
        return [...row.querySelectorAll('input, button')].every(control => {
            control.scrollIntoView({block: 'start'});
            return control.getBoundingClientRect().top >= bar.getBoundingClientRect().bottom;
        });
    """), "Scrolling to a single project action keeps it below the bulk actions"
    web.click(all_projects)
    assert web.script("return !document.querySelector('.project-row input:checked')")
    select(projects[:2])
    web.screenshot(evidence / "recent-selection.png")
    start = web.checkpoint()
    web.named("Open selected projects")
    wait_for(lambda: web.script("return !document.querySelector('.workspace-drawer')"), bool, "selected projects opened")
    web.results(1)
    assert len([entry for entry in web.trace(after=start) if entry["name"] == "load_project"]) == 1
    for meta in projects:
        web.node("#project-tab-" + meta["id"])

    active = _active(web)
    unvisited = next(meta["id"] for meta in projects[:2] if meta["id"] != active)
    start = web.checkpoint()
    _menu(web, active)
    web.named("Unified timeline…", ".project-tab-context-menu")
    picker = web.node(f'[aria-controls="event-columns-{unvisited}"]')
    assert not any(e["name"] == "load_project" for e in web.trace(after=start))
    assert web.script("""
        const button=arguments[0];
        return button.textContent.trim()==='1/2' && button.closest('tr').querySelector('[role=img]')?.title.includes('462');
    """, picker), "An unvisited tab must use its saved columns and filters"
    web.tap(web.node(".investigation .controls input"))
    assert web.script("return arguments[0].textContent.trim()==='1/2'", picker)
    web.named("Close", ".investigation")
    wait_for(lambda: web.script("return !document.querySelector('.investigation')"), bool, "Timeline closes")

    open_recent()
    select(projects)
    start = web.checkpoint()
    web.named("Delete selected projects", keyboard=True)
    web.node(".delete-project-dialog")
    names = web.script("return [...document.querySelectorAll('.delete-project-name')].map(e=>e.textContent)")
    assert sorted(names) == sorted(meta["source_file_name"] for meta in projects), names
    web.screenshot(evidence / "recent-confirmation.png")
    web.named("Cancel", ".delete-project-dialog", keyboard=True)
    assert web.script("return document.activeElement.getAttribute('aria-label');") == "Delete selected projects"
    assert not any(entry["name"] == "delete_project" for entry in web.trace(after=start))
    web.named("Delete selected projects", keyboard=True)
    web.named("Delete", ".delete-project-dialog", keyboard=True)
    wait_for(lambda: web.script("return !document.querySelector('.app-shell').inert;"), bool, "batch deletion finishes")
    assert web.script("return document.activeElement.getAttribute('aria-label');") == "Select all recent projects"
    trace = web.trace(after=start)
    requests = [entry for entry in trace if entry["name"] == "delete_project"]
    deleted = [entry["request"]["projectId"] for entry in requests]
    assert sorted(deleted) == sorted(meta["id"] for meta in projects)
    assert not any(entry.get("error") for entry in requests), requests
    assert not any(entry["name"] == "list_projects" and requests[0]["sequence"] < entry["sequence"] < requests[-1]["sequence"]
                   for entry in trace), "Do not reopen projects between deletions"
    for meta in projects:
        wait_for_tab_closed(web, meta["id"])
    web.applied(**previous)
    web.results(total)
    assert not any(item["meta"]["id"] in deleted for item in web.saved_projects())
    assert all(path.read_bytes() == contents for path, contents in sources.items())
    web.named("Close workspace menu", ".workspace-drawer")
    wait_for(lambda: web.script("return !document.querySelector('.workspace-drawer')"), bool, "Recent closes")
