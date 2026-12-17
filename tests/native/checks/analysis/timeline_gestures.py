from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

from row_navigation import wait_for

if TYPE_CHECKING:
    from workspace_ui import WorkspaceView


def verify_timeline_gestures(web: WorkspaceView, data: dict[str, Any], report: dict[str, Any]) -> None:
    original_query = web.query()
    assert original_query.get("condition") is None, "The gesture fixture starts without Rules"
    web.drawer("Timeline")
    wait_for(lambda: web.script("return !!document.querySelector('.timeline-chart');"), bool, "timeline before gestures")
    point = web.script("const r=document.querySelector('.timeline-svg').getBoundingClientRect();return {x:Math.round(r.left+r.width/2),y:Math.round(r.top+r.height/2),left:Math.round(r.left),width:Math.round(r.width)};")
    before = web.checkpoint()
    web.script("window.__workspaceWheelEvents=[];window.addEventListener('wheel',event=>{if(event.target.closest?.('.timeline-svg')&&event.deltaY!==0)window.__workspaceWheelEvents.push({delta:event.deltaY,trusted:event.isTrusted});},true);")
    wheel_supported = True
    try:
        web.request("POST", web.route("actions"), {"actions": [{"type": "wheel", "id": "native-wheel", "actions": [
            {"type": "scroll", "x": point["x"], "y": point["y"], "deltaX": 0, "deltaY": -20 * index, "duration": 0} for index in range(1, 11)
        ]}]})
    except AssertionError as error:
        if not any(word in str(error).lower() for word in ["unsupported", "unknown action", "wheel"]):
            raise
        wheel_supported = False
        report["unverified"].append(f"Native wheel action unavailable in WebDriver: {error}")
    if wheel_supported:
        events = web.script("return window.__workspaceWheelEvents;")
        assert len(events) == 10 and all(event["trusted"] for event in events), events
        wait_for(lambda: any(entry["name"] == "histogram" for entry in web.trace(after=before)), bool, "wheel zoom native histogram")
        time.sleep(.3)
        calls = sum(entry["name"] == "histogram" for entry in web.trace(after=before))
        assert calls == 1, f"One rapid10-eventwheelburst must request one histogram, observed {calls}"
    for action in ["Zoom in", "Pan left"]:
        before = web.checkpoint()
        web.named(action, "#analysis-drawer")
        wait_for(lambda: next((entry for entry in reversed(web.trace(after=before)) if entry["name"] == "histogram"), None), lambda entry: bool(entry and "result" in entry), f"{action} completes")
    def drag_period() -> None:
        point = web.script("const r=document.querySelector('.timeline-svg').getBoundingClientRect();return {x:Math.round(r.left+r.width*.3),to:Math.round(r.left+r.width*.7),y:Math.round(r.top+r.height*.5)};")
        mouse = {"type": "pointer", "id": "native-mouse", "parameters": {"pointerType": "mouse"}}
        web.request("POST", web.route("actions"), {"actions": [{**mouse, "actions": [
            {"type": "pointerMove", "x": point["x"], "y": point["y"], "duration": 0, "origin": "viewport"},
            {"type": "pointerDown", "button": 0},
            {"type": "pointerMove", "x": point["to"], "y": point["y"], "duration": 150, "origin": "viewport"}
        ]}]})
        try:
            overlay = web.node(".timeline-svg .selection")
            assert web.script("return Number(getComputedStyle(arguments[0]).fillOpacity) < 1", overlay), "Bars remain visible while dragging"
        finally:
            web.request("POST", web.route("actions"), {"actions": [{**mouse, "actions": [{"type": "pointerUp", "button": 0}]}]})

    def show_full_period() -> None:
        start = web.checkpoint()
        button = web.node('[aria-label="Show all events"]')
        assert not web.script("return arguments[0].disabled;", button), "A time filter can be reset even when its selected period is empty"
        web.click(button)
        web.applied(**original_query)
        web.results(data["total"])
        completed = wait_for(lambda: next((entry for entry in reversed(web.trace(after=start))
            if entry["name"] == "histogram" and "result" in entry
            and entry["request"].get("projectId") == data["id"]
            and entry["request"].get("column") == data["columns"]["timestamp"]
            and entry["request"].get("condition") is None
            and entry["request"].get("range") is None
            and entry["request"].get("focus") is False), None),
            bool, "Show all clears the selected time filter and loads the complete period")
        assert completed["result"]["outside"] == 0 and not completed["result"].get("auto_focused", False)
        wait_for(lambda: web.script("return Number(document.querySelector('.timeline-chart')?.dataset.outside??-1);"),
                 lambda count: count == 0, "full event period is visibly restored")

    drag_period()
    wait_for(lambda: web.query().get("condition"), bool, "pointer drag selects a structured time range")
    web.close_drawer()
    web.drawer("Conditions")
    clauses = web.script("return [...document.querySelectorAll('.condition-row')].map(e=>({op:e.querySelector('select[aria-label=\"Operator\"]').value,value:e.querySelector('.condition-value[aria-label=\"Value\"]').value}));")
    assert [clause["op"] for clause in clauses] == ["regex", "ge", "le"], clauses
    assert clauses[0]["value"] == r"\S", clauses
    values = [clause["value"] for clause in clauses[1:]]
    assert all("." in value and len(value.split(".")[-1].removesuffix("Z")) == 9 for value in values), values
    web.close_drawer()
    web.drawer("Timeline")
    show_full_period()
    # The full fixture spans 2001 to 2026 with no events between them.
    # Selecting its middle interval verifies recovery from a zero-row range.
    drag_period()
    wait_for(lambda: web.query().get("condition"), bool, "dragging after Show all creates another time filter")
    web.results(0)
    show_full_period()
    web.close_drawer()
    web.drawer("Conditions")
    empty_editor = web.script("return {rows:document.querySelectorAll('.condition-row').length,groups:document.querySelectorAll('select[aria-label=\"Combine conditions\"]').length};")
    assert empty_editor == {"rows": 0, "groups": 1}, empty_editor
    web.close_drawer()
    report["timeline_gestures"] = {"native_wheel": wheel_supported, "native_nonzero_wheel_events": len(events) if wheel_supported else None,
                                   "zoom_and_pan": True, "native_pointer_drag": True, "exact_nanosecond_range_values": values,
                                   "show_all_resets_time_filter": True, "native_drag_after_show_all": True,
                                   "show_all_recovers_empty_time_filter": True}
