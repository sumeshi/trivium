"""Direct fixture deletion must follow the UI's final project writes."""
from __future__ import annotations

from row_navigation import wait_for


PROJECT_WRITES = frozenset({
    "create_project", "delete_project", "save_project_description",
    "save_datetime_format", "save_view_state", "update_flag",
    "bulk_update", "bulk_undo", "save_iocs", "import_iocs",
    "export_iocs", "save_preset",
})


def wait_for_tab_closed(web, project_id: str) -> None:
    """Wait for a successful close and any switch to the adjacent tab."""
    wait_for(lambda: web.script("""
      const shell=document.querySelector('.app-shell');
      return !!shell && !shell.inert && !document.querySelector(arguments[0]);
    """, f"#project-tab-{project_id}"), bool, "the tab closes and the workspace is interactive again")


def delete_fixture_project(web, project_id: str, *, close_tab: bool = False):
    """Finish tab teardown and its real IPC responses before deleting its data.

    This is test cleanup's direct native invocation, outside the application's
    normal delete action. Completed errors remain in the trace for the final
    strict validation; they are neither hidden nor accepted by this barrier.
    """
    if close_tab:
        # Teardown targets a project even if its tab is offscreen or shares a filename.
        wait_for(lambda: web.script("""
          const tab=document.getElementById(arguments[0]);
          if(!tab) return true;
          const close=tab.closest('.project-tab').querySelector('.tab-close');
          if(close.disabled || close.closest('[inert]')) return false;
          close.click();
          return true;
        """, f"project-tab-{project_id}"), bool, "request fixture tab close")
    wait_for_tab_closed(web, project_id)
    web.async_script("const done=arguments[arguments.length-1];requestAnimationFrame(()=>requestAnimationFrame(()=>done(true)));")

    def pending():
        # A completed write can dispatch its serialized successor in the same
        # JS microtask drain, before WebDriver's next trace-reading task runs.
        return sum(entry["name"] in PROJECT_WRITES and entry.get("request", {}).get("projectId") == project_id
                   and "result" not in entry and "error" not in entry for entry in web.trace())

    wait_for(pending, lambda count: count == 0, "closed fixture finishes its pending project saves")
    return web.command("delete_project", {"projectId": project_id}, request=True)
