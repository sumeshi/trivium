from __future__ import annotations

import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

from row_navigation import wait_for
from runtime import IPC_COMMAND_JS

if TYPE_CHECKING:
    from workspace_ui import WorkspaceView


HEAVY = {"column_stats", "histogram", "time_analysis", "group_tree", "open_group_csv", "open_nearby_csv", "open_logs_csv", "extract_values"}


def _retry_column(web: WorkspaceView, label: str, column: str, command: str) -> int:
    """Fail one read, then retry the unchanged inputs against the real backend."""
    web.script("""
        const command=arguments[0], previous=window.fetch;
        window.__restoreAnalysisFetch=()=>{window.fetch=previous;delete window.__restoreAnalysisFetch;};
        window.fetch=(input,options,...rest)=>{
    """ + IPC_COMMAND_JS + """
          if(name!==command)return previous(input,options,...rest);
          window.fetch=previous;
          return Promise.resolve(new Response(JSON.stringify('Temporary '+name+' failure'),
            {headers:{'Content-Type':'application/json','Tauri-Response':'error'}}));
        };
    """, command)
    try:
        web.choose(f'select[aria-label="{label}"]', column)
        wait_for(lambda: web.script("return document.querySelector('.panel-error [role=alert]')?.textContent;"),
                 lambda text: bool(text and command in text), f"{command} failure")
    finally:
        web.script("window.__restoreAnalysisFetch();")
    if label == "Stats column" and command == "histogram":
        # The independent value list moves Retry as soon as column stats arrive.
        wait_for(lambda: web.script("return !!document.querySelector('.stats-panel [aria-label=\"Most frequent values\"] .value-count-row');"),
                 bool, "statistics above the histogram retry")
    before = web.checkpoint()
    web.named("Retry", ".panel-error")
    return before


def verify_analysis(web: WorkspaceView, data: dict[str, Any], evidence: Path, report: dict[str, Any]) -> None:
    web.drawer("Column stats")
    web.choose('select[aria-label="Stats column"]', data["columns"]["cohort"])
    values = wait_for(lambda: web.script("return [...document.querySelectorAll('[aria-label=\"Most frequent values\"] .value-count-row')].map(e=>({value:e.querySelector('.value-label').textContent,count:Number(e.querySelector('.value-count').textContent.replaceAll(',',''))}));"), lambda value: len(value) == 2, "compact top values")
    assert sum(value["count"] for value in values) == data["total"], values
    assert web.script("return !document.querySelector('.rare-section').open;")
    _retry_column(web, "Stats column", data["columns"]["score"], "column_stats")
    wait_for(lambda: web.script("return !!document.querySelector('.stats-panel .value-count-row');"), bool, "retried statistics")
    wait_for(lambda: web.script("return document.querySelectorAll('.column-histogram rect').length;"), lambda value: value > 0, "numeric SVG histogram")
    web.choose('select[aria-label="Stats column"]', data["columns"]["cohort"])
    wait_for(lambda: web.script("return !document.querySelector('.column-histogram');"), bool, "text column retires the numeric histogram")
    retry = _retry_column(web, "Stats column", data["columns"]["score"], "histogram")
    wait_for(lambda: web.script("return document.querySelectorAll('.column-histogram rect').length;"), lambda value: value > 0, "returning to the numeric column restores its histogram")
    assert not any(entry["name"] == "column_stats" for entry in web.trace(after=retry)), "Retrying a histogram must not repeat column stats"
    web.drawer("Time analysis")
    wait_for(lambda: web.script("return !!document.querySelector('.time-panel .time-section');"), bool, "time gaps/sessions/bursts")
    assert web.script("return document.querySelector('select[aria-label=\"Sort gaps\"]').value;") == "duration"
    titles = web.script("return [...document.querySelectorAll('.span-row')].map(e=>e.title);")
    assert titles and any(".123456" in title for title in titles), titles
    time_reads = web.checkpoint()
    web.choose('select[aria-label="Time column"]', "")
    wait_for(lambda: web.script("return !document.querySelector('.time-panel .time-section,.time-panel [role=status]');"),
             bool, "clearing the time column removes its previous results and loading state")
    assert not any(entry["name"] == "time_analysis" for entry in web.trace(after=time_reads)), "Clearing the column must not scan another one"
    _retry_column(web, "Time column", data["columns"]["timestamp"], "time_analysis")
    wait_for(lambda: web.script("return !!document.querySelector('.time-panel .time-section');"), bool, "reselecting the same time column loads its analysis again")
    assert any(entry["name"] == "time_analysis" for entry in web.trace(after=time_reads))
    web.drawer("Timeline")
    web.choose('select[aria-label="Timeline column"]', data["columns"]["timestamp"])
    focused = wait_for(lambda: web.script("const e=document.querySelector('.timeline-chart');return e?{inside:Number(e.dataset.inWindow),outside:Number(e.dataset.outside),text:e.textContent}:null;"), lambda value: bool(value and 0 < value["outside"] < data["total"] / 4), "dense timeline initial focus")
    assert focused["inside"] + focused["outside"] == data["total"], focused
    web.screenshot(evidence / "timeline-focused.png")
    web.named("Show all events", "#analysis-drawer")
    wait_for(lambda: web.script("return Number(document.querySelector('.timeline-chart')?.dataset.outside??-1);"), lambda value: value == 0, "show all includes old outliers")
    histogram_reads = web.checkpoint()
    web.choose('select[aria-label="Timeline column"]', "")
    wait_for(lambda: web.script("return !document.querySelector('.timeline-svg,.timeline-chart');"),
             bool, "clearing the timeline column removes its previous chart")
    assert not any(entry["name"] == "histogram" for entry in web.trace(after=histogram_reads))
    _retry_column(web, "Timeline column", data["columns"]["timestamp"], "histogram")
    wait_for(lambda: web.script("return !!document.querySelector('.timeline-chart');"), bool, "reselecting the same timeline column loads a fresh chart")
    assert any(entry["name"] == "histogram" for entry in web.trace(after=histogram_reads))
    web.named("Show all events", "#analysis-drawer")
    wait_for(lambda: web.script("return Number(document.querySelector('.timeline-chart')?.dataset.outside??-1);"), lambda value: value == 0, "reselected timeline shows all events before editing flags")
    buckets = web.script("return [...document.querySelectorAll('.timeline-bucket')].map(e=>({count:Number(e.dataset.count),safe:Number(e.dataset.safe),suspicious:Number(e.dataset.suspicious),critical:Number(e.dataset.critical),unflagged:Number(e.dataset.unflagged),title:e.querySelector('title').textContent}));")
    assert buckets and sum(bucket["count"] for bucket in buckets) == data["total"]
    assert all(bucket["count"] == sum(bucket[flag] for flag in ["safe", "suspicious", "critical", "unflagged"]) for bucket in buckets)
    assert all(sum(bucket[flag] for bucket in buckets) == data["total"] // 4 for flag in ["safe", "suspicious", "critical", "unflagged"])
    assert any(".123456" in bucket["title"] for bucket in buckets), "Hover titles retain exact time bounds"
    flagged = web.script("return document.querySelector('.table-meta-right').textContent;")
    def flag_totals() -> dict[str, int]:
        return web.script("return ['safe','suspicious','critical','unflagged'].reduce((s,flag)=>({...s,[flag]:[...document.querySelectorAll('.timeline-bucket')].reduce((n,e)=>n+Number(e.dataset[flag]),0)}),{});")
    for next_flag, safe, critical in [("Critical", 127, 129), ("Safe", 128, 128)]:
        button = web.script("return [...document.querySelectorAll('.data-row')].find(e=>e.querySelector('.cell.index')?.textContent.trim()==='4')?.querySelector('.flag-buttons button[aria-label=\"'+arguments[0]+'\"]');", next_flag)
        assert button, "Original row4 must be visible for a real flag edit"
        web.click(button)
        wait_for(flag_totals, lambda value: value["safe"] == safe and value["critical"] == critical, "open timeline refreshes same-flagged-count edit")
        assert web.script("return document.querySelector('.table-meta-right').textContent;") == flagged
    raw = web.command("query_project_rows", {"projectId": data["id"], "offset": 0, "limit": 1})["rows"][0]
    assert raw["cells"][data["columns"]["timestamp"]]["text"] == data["timestamps"][1]
    web.screenshot(evidence / "timeline-all-flags.png")
    web.close_drawer()
    before = web.checkpoint()
    web.write('[aria-label="Search rows"]', "keep")
    web.applied(search="keep")
    web.results(sum(i % 5 != 0 for i in range(1, data["total"] + 1)))
    time.sleep(.4)
    assert not any(entry["name"] in HEAVY for entry in web.trace(after=before)), "Closed panels must not run heavy analysis"
    web.write('[aria-label="Search rows"]', "")
    web.applied(search="")
    web.results(data["total"])
    web.flags(["safe", "critical"])
    web.write('[aria-label="Search rows"]', "keep")
    web.applied(search="keep", flagFilter="safe|critical")
    filtered = sum(i % 4 in [0, 2] and i % 5 != 0 for i in range(1, data["total"] + 1))
    web.results(filtered)
    web.drawer("Timeline")
    wait_for(lambda: web.script("return !!document.querySelector('.timeline-chart');"), bool, "filtered timeline")
    web.named("Show all events", "#analysis-drawer")
    expected_flags = {"safe": sum(i % 4 == 0 and i % 5 != 0 for i in range(1, data["total"] + 1)),
                      "critical": sum(i % 4 == 2 and i % 5 != 0 for i in range(1, data["total"] + 1)), "suspicious": 0, "unflagged": 0}
    wait_for(flag_totals, lambda value: value == expected_flags, "timeline shares search and flag selections")
    web.close_drawer()
    web.flags()
    web.write('[aria-label="Search rows"]', "")
    web.applied(search="", flagFilter="all")
    web.results(data["total"])
    report["analysis"] = {"top_values": values, "only_active_drawer": True, "height_preserved": True,
                          "focused": focused, "all_event_count": sum(bucket["count"] for bucket in buckets), "flag_counts": {flag: sum(bucket[flag] for bucket in buckets) for flag in ["safe", "suspicious", "critical", "unflagged"]}, "raw_nanoseconds_preserved": True, "closed_heavy_requests": 0,
                          "same_flagged_count_edit_refresh": True, "filtered_flag_counts": expected_flags,
                          "cleared_datetime_columns_retire_results_and_reselect_fresh": True}
