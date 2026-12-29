"""Keep the investigation toolbar compact without losing narrow-screen access."""
from __future__ import annotations

from pathlib import Path

from checks.workspace.feedback import _settle, panel_style
from row_navigation import wait_for


def _geometry(web) -> dict:
    return web.script("""
      const controls=[
        ['Back','.history-buttons [aria-label="Back"]'],
        ['Forward','.history-buttons [aria-label="Forward"]'],
        ['Bookmarks','.bookmark-toggle'],['Flag','.flag-trigger'],
        ['Original row','.row-jump input'],['First','.row-jump [aria-label="First"]'],
        ['Last','.row-jump [aria-label="Last"]'],
        ['Filter','#tool-group-filters'],
        ['Analyze','#tool-group-analysis'],['Mark','#tool-group-annotations'],
        ['Search','.search-controls'],['Columns','.column-picker>button'],
        ['Export','.export-button']
      ];
      return {width:innerWidth,overflow:document.documentElement.scrollWidth>innerWidth,
        goButton:!!document.querySelector('.row-jump [aria-label="Go"]'),
        controls:controls.map(([name,selector])=>{
          const e=document.querySelector(selector),r=e.getBoundingClientRect();
          return {name,left:r.left,right:r.right,top:r.top,bottom:r.bottom,center:(r.top+r.bottom)/2};
        })};
    """)


def _verify_projects_drawer_keyboard(web) -> None:
    opener = '[aria-label="Open project menu"]'
    web.script("document.querySelector(arguments[0]).focus();", opener)
    web.press("\ue007")
    wait_for(lambda: web.script("""
      const drawer=document.querySelector('.workspace-drawer');
      return drawer?.contains(document.activeElement)&&document.activeElement.getAttribute('aria-label')==='Close workspace menu';
    """), bool, "opening Projects puts focus on its close button")

    web.press("\ue004", modifier="shift")
    assert web.script("""
      const drawer=document.querySelector('.workspace-drawer');
      return drawer.contains(document.activeElement)&&document.activeElement.textContent.trim()==='Open projects folder';
    """), "Shift+Tab wraps to the projects folder action"
    web.press("\ue004")
    assert web.script("""
      const drawer=document.querySelector('.workspace-drawer');
      return drawer.contains(document.activeElement)&&document.activeElement.getAttribute('aria-label')==='Close workspace menu';
    """), "Tab from the last Projects control wraps to its first"
    web.press("\ue00c")
    wait_for(lambda: web.script("""
      return !document.querySelector('.workspace-drawer')&&document.activeElement===document.querySelector(arguments[0]);
    """, opener), bool, "Escape dismisses Projects and restores focus to its opener")


def verify_toolbar(web, data, evidence: Path, report: dict) -> None:
    web.close_drawer()
    _verify_projects_drawer_keyboard(web)
    checks = []
    try:
        for width in [1280, 800, 320]:
            web.request("POST", web.route("window/rect"), {"width": width, "height": 827})
            _settle(web)
            state = _geometry(web)
            assert not state["overflow"] and not state["goButton"], state
            assert all(item["left"] >= -1 and item["right"] <= state["width"] + 1
                and item["bottom"] > item["top"] for item in state["controls"]), state
            if width == 1280:
                centers = [item["center"] for item in state["controls"]]
                assert max(centers) - min(centers) <= 1, state
                assert all(right["left"] >= left["right"] - 1
                    for left, right in zip(state["controls"], state["controls"][1:])), state
            elif width == 800:
                primary, secondary = state["controls"][:10], state["controls"][10:]
                assert max(item["center"] for item in primary) - min(item["center"] for item in primary) <= 1, state
                assert max(item["center"] for item in secondary) - min(item["center"] for item in secondary) <= 1, state
                assert min(item["top"] for item in secondary) >= max(item["bottom"] for item in primary), state
            else:
                web.tap(web.node('.flag-trigger'))
                menu = web.script("const r=document.querySelector('.flag-menu').getBoundingClientRect();return {left:r.left,right:r.right};")
                assert menu["left"] >= -1 and menu["right"] <= state["width"] + 1, menu
                web.tap(web.node('.flag-trigger'))
                state["flag_menu"] = menu
                web.tap(web.node('.bookmark-toggle'))
                menu = web.script("""
                  const r=document.querySelector('.bookmark-menu').getBoundingClientRect();
                  return {left:r.left,right:r.right,top:r.top,bottom:r.bottom,height:innerHeight};
                """)
                assert menu["left"] >= -1 and menu["right"] <= state["width"] + 1, menu
                assert menu["top"] >= 0 and menu["bottom"] <= menu["height"], menu
                web.tap(web.node('.bookmark-toggle'))
                state["bookmark_menu"] = menu
            web.screenshot(evidence / f"toolbar-{width}.png")
            checks.append(state)
        web.request("POST", web.route("window/rect"), {"width": 1280, "height": 827})
        web.input('.row-jump input[type="number"]', "242", enter=True)
        wait_for(web.state, lambda state: any(row["id"] == 242 and row["top"] >= state["top"] - 1
            and row["bottom"] <= state["bottom"] + 1 for row in state.get("rows", [])), "Enter jumps to the original row")
        web.button("Last")
        wait_for(web.state, lambda state: any(row["id"] == data["total"] for row in state.get("rows", [])), "Last remains accessible")
        report["toolbar"] = {"geometry": checks, "enter_jumps_to_original_row": True}
    finally:
        web.request("POST", web.route("window/rect"), {"width": 1280, "height": 827})
        web.button("First")
        web.results(data["total"])


def _tap_blank(web, selector: str) -> dict:
    point = web.script("""
      const root=document.querySelector(arguments[0]),r=root.getBoundingClientRect();
      const interactive='button,a,input,select,textarea,label,summary,[role=button],[role=tab],[role=menuitem],[contenteditable=true]';
      for(const fraction of [.5,.65,.35,.8,.2]){
        const x=Math.round(r.left+r.width*fraction),y=Math.round(r.top+r.height/2),hit=document.elementFromPoint(x,y);
        if(hit&&root.contains(hit)&&!hit.closest(interactive)&&!hit.closest('#analysis-drawer'))return {x,y,target:hit.className};
      }
      return null;
    """, selector)
    assert point, f"No unobstructed blank point in {selector}"
    web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "drawer-blank", "parameters": {"pointerType": "mouse"}, "actions": [
        {"type": "pointerMove", "x": point["x"], "y": point["y"], "duration": 0, "origin": "viewport"},
        {"type": "pointerDown", "button": 0}, {"type": "pointerUp", "button": 0}]}]})
    wait_for(lambda: web.script("return !document.querySelector('#analysis-drawer');"), bool, f"blank {selector} dismisses the panel")
    return point


def _verify_toolbar_popup_escape(web) -> None:
    web.drawer("Groups")
    menus = {}
    for button, popup in ((".flag-trigger", "#flag-filter-menu"), (".column-picker>button", "#visible-column-menu"),
                          (".scope-trigger", "#search-column-menu"), (".search-help-trigger", "#search-syntax-help"),
                          (".patterns-trigger", "#search-pattern-menu")):
        trigger = web.node(button)
        web.script("arguments[0].focus({preventScroll:true});", trigger)
        web.press("\ue007")
        wait_for(lambda: web.script("return !!document.querySelector(arguments[0]);", popup), bool, f"{popup} opens")
        assert web.script("""
          const button = document.querySelector('#tool-tab-groups');
          button.focus();
          return document.activeElement !== button;
        """), f"The panel under {popup} cannot take keyboard focus"
        if popup != "#flag-filter-menu":
            menus[popup] = panel_style(web, popup)
        if popup == "#search-pattern-menu":
            web.named("New pattern", popup)
            web.write('[aria-label="Pattern name"]', "Keep this draft")
            web.named("Open Filter")
            web.press("\ue00c")
            _settle(web)
            assert web.script("""
              const field=document.querySelector('#search-pattern-menu [aria-label="Pattern name"]');
              return field?.getClientRects().length>0 && document.activeElement===field
                && field.value==='Keep this draft'
                && document.querySelector('#tool-tab-groups')?.getAttribute('aria-selected')==='true';
            """), "Escape keeps the unsaved pattern visible and focused above Groups"
            web.named("Cancel", popup)
        web.press("\ue00c")
        wait_for(lambda: web.script("""
          return !document.querySelector(arguments[0])?.getClientRects().length&&document.activeElement===arguments[1]
            &&document.querySelector('#tool-tab-groups')?.getAttribute('aria-selected')==='true';
        """, popup, trigger), bool, f"Escape dismisses {popup} without closing Groups")
    assert all(style == menus["#visible-column-menu"] for style in menus.values()), menus
    web.press("\ue00c")
    wait_for(lambda: web.script("return !document.querySelector('#analysis-drawer');"), bool, "a second Escape closes Groups")


def _verify_column_chooser_close(web) -> None:
    for button, popup, following in ((".scope-trigger", "#search-column-menu", ".search-help-trigger"),
                                     (".column-picker>button", "#visible-column-menu", ".export-button")):
        trigger = web.node(button)
        web.script("arguments[0].focus({preventScroll:true});", trigger)
        web.press("\ue007")
        close = web.node(f'{popup} .dialog-close')
        web.script("""
          window.__closingColumnList=document.querySelector(arguments[0]+' .column-list');
          arguments[1].focus({preventScroll:true});
        """, popup, close)
        web.press("\ue007")
        wait_for(lambda: web.script("return !document.querySelector(arguments[0])&&document.activeElement===arguments[1];", popup, trigger),
            bool, f"Closing {popup} restores focus to the chooser button")
        # WebKit can deliver a queued scroll after the chooser is detached.
        web.script("""
          window.__closingColumnList.dispatchEvent(new Event('scroll'));
          delete window.__closingColumnList;
        """)
        web.press("\ue004")
        wait_for(lambda: web.script("return document.activeElement===document.querySelector(arguments[0]);", following),
            bool, "Tab continues from the chooser button")


def _verify_toolbar_popup_tab_exit(web) -> None:
    for trigger, popup, last, following in (
        (".flag-trigger", "#flag-filter-menu", ".clear-flag-filter", '.row-jump input[type="number"]'),
        (".column-picker>button", "#visible-column-menu", 'input[type="checkbox"]', ".export-button"),
        (".scope-trigger", "#search-column-menu", 'input[type="checkbox"]', ".column-picker>button"),
    ):
        web.script("document.querySelector(arguments[0]).focus({preventScroll:true});", trigger)
        web.press("\ue007")
        wait_for(lambda: web.script("return !!document.querySelector(arguments[0]);", popup), bool, f"{popup} opens")
        web.script("""
          const controls=document.querySelector(arguments[0]).querySelectorAll(arguments[1]);
          controls[controls.length-1].focus();
        """, popup, last)
        web.press("\ue004")
        wait_for(lambda: web.script("""
          return !document.querySelector(arguments[0])&&document.activeElement===document.querySelector(arguments[1]);
        """, popup, following), bool, f"Tab closes {popup} and keeps focus on the following control")
        web.press("\ue00c")
        _settle(web)
        assert web.script("return document.activeElement===document.querySelector(arguments[0]);", following)


def _verify_workspace_options_keyboard(web) -> None:
    summary = web.node('.workspace-menu summary')

    def open_menu():
        web.script("arguments[0].focus();", summary)
        web.press("\ue007")
        wait_for(lambda: web.script("return !!document.querySelector('.workspace-menu[open]');"), bool,
                 "Workspace options opens from the keyboard")

    def escape_keeps_groups(description):
        web.press("\ue00c")
        wait_for(lambda: web.script("""
          return !document.querySelector('.workspace-menu[open]')&&document.activeElement===arguments[0]
            &&document.querySelector('#tool-tab-groups')?.getAttribute('aria-selected')==='true';
        """, summary), bool, description)

    web.drawer("Groups")
    open_menu()
    web.press("\ue004")
    assert web.script("return document.activeElement.getAttribute('aria-label');") == "Theme"
    escape_keeps_groups("Escape closes Workspace options and keeps Groups open")
    web.close_drawer()

    # Focus can leave before the browser delivers the deferred details toggle event.
    assert web.script("""
      const menu=arguments[0].closest('details');
      const next=document.querySelector('.project-tabs [role=tab][aria-selected=true]');
      arguments[0].click();
      if (!menu.open) return false;
      next.focus();
      return !menu.open && document.activeElement===next;
    """, summary), "immediate focus transfer closes Workspace options"

    open_menu()
    assert web.script("""
      const actions=document.querySelectorAll('.workspace-options .menu-action:not(:disabled)');
      const last=actions[actions.length-1];
      last.focus();
      return document.activeElement===last;
    """), "Tab starts on the final Workspace option"
    web.press("\ue004")
    destination = wait_for(lambda: web.script("""
      const focus=document.activeElement;
      return !document.querySelector('.workspace-menu[open]')&&focus!==document.body
        &&!focus.closest('.workspace-menu')?focus:null;
    """), bool, "Tab closes Workspace options and leaves focus on the following control")
    web.press("\ue00c")
    assert web.script("return document.activeElement===arguments[0];", destination)

    open_menu()
    web.press("\ue004", modifier="shift")
    wait_for(lambda: web.script("""
      const focus=document.activeElement;
      return !document.querySelector('.workspace-menu[open]')&&focus!==document.body&&!focus.closest('.workspace-menu');
    """), bool, "Shift+Tab closes Workspace options and reaches the preceding control")

    web.drawer("Groups")
    try:
        open_menu()
        reset = web.node('.table-text-reset')
        if not web.script("return arguments[0].disabled;", reset):
            web.tap(reset)
        web.script("document.querySelector('[aria-label=\"Increase table text size\"]').focus();")
        web.press("\ue007", 3)
        wait_for(lambda: web.script("""
          return document.activeElement===arguments[0]&&arguments[0].textContent.trim()==='145%';
        """, reset), bool, "reaching the maximum moves focus to Reset table text size")
        escape_keeps_groups("Escape after changing table text keeps Groups open")

        open_menu()
        web.tap(web.node('.build-identity'))
        assert web.script("return !!document.querySelector('.workspace-menu[open]');")
        escape_keeps_groups("Escape after clicking the version closes only Workspace options")
    finally:
        if not web.script("return !!document.querySelector('.workspace-menu[open]');"):
            open_menu()
        if not web.script("return document.querySelector('.table-text-reset').disabled;"):
            web.tap(web.node('.table-text-reset'))
        web.press("\ue00c")
        web.close_drawer()

    open_menu()
    web.script("""
      [...document.querySelectorAll('.workspace-options .menu-action')]
        .find(button=>button.textContent.trim()==='Copy source path').focus();
    """)
    web.press("\ue007")
    wait_for(lambda: web.script("""
      return !document.querySelector('.workspace-menu[open]')&&document.activeElement===arguments[0];
    """, summary), bool, "Copy source path closes Workspace options and restores focus")


def verify_drawer_interaction(web, data, evidence: Path, report: dict) -> None:
    """Panel choices remain reachable, while only unused outside areas dismiss."""
    web.close_drawer()
    baseline = web.view()["viewportHeight"]
    web.named("Open Analyze")
    tabs = web.script("return [...document.querySelectorAll('.analysis-tabs button')].map(e=>e.id);")
    assert tabs == ["tool-tab-timeline", "tool-tab-time", "tool-tab-stats", "tool-tab-groups"], tabs
    assert web.script("return document.querySelector('#tool-tab-timeline').getAttribute('aria-selected');") == "true", "Analyze initially opens Timeline"
    timeline_actions = web.script("""
      const widths = [...document.querySelectorAll('.timeline-actions button')].map(button => button.getBoundingClientRect().width);
      const fullWidth = document.querySelector('[aria-label="Show all events"]').getBoundingClientRect().width;
      return {widths, fullWidth};
    """)
    assert timeline_actions["fullWidth"] > min(timeline_actions["widths"]) + 50, timeline_actions
    web.click(web.element('#tool-tab-stats'))
    web.close_drawer()
    web.named("Open Analyze")
    assert web.script("return document.querySelector('#tool-tab-stats').getAttribute('aria-selected');") == "true", "Reopening a category keeps its last chosen tool"
    web.close_drawer()
    _verify_toolbar_popup_escape(web)
    _verify_column_chooser_close(web)
    _verify_toolbar_popup_tab_exit(web)
    _verify_workspace_options_keyboard(web)
    switches = []
    tab_width = None
    try:
        for width in [1280, 800, 320]:
            web.request("POST", web.route("window/rect"), {"width": width, "height": 827})
            _settle(web)
            for label in ["Filter", "Analyze", "Mark"]:
                trigger = web.node(f'button[aria-label="Open {label}"]')
                web.tap(trigger)  # Native hit testing catches controls covered by the drawer.
                selected = wait_for(lambda: web.script("return document.querySelector('#analysis-tool-label')?.textContent;"),
                                    lambda value: value == label, f"{label} switches with another panel open")
                bounds = web.script("const d=document.querySelector('#analysis-drawer').getBoundingClientRect(),body=document.querySelector('.analysis-body').getBoundingClientRect(),buttons=[...document.querySelectorAll('.filter-row button,.row-jump input')].filter(e=>e.getClientRects().length);return {top:d.top,bottom:d.bottom,height:d.height,bodyBottom:body.bottom,toolbarBottom:Math.max(...buttons.map(e=>e.getBoundingClientRect().bottom)),label:document.querySelector('#analysis-tool-label').textContent};")
                assert bounds["top"] >= bounds["toolbarBottom"] + 2 and bounds["height"] > 200, bounds
                assert bounds["bodyBottom"] <= bounds["bottom"] + 1, bounds
                tab_layout = web.script("""
                  const tablist = document.querySelector('.analysis-tabs');
                  const box = tablist.getBoundingClientRect(), style = getComputedStyle(tablist);
                  const left = box.left + parseFloat(style.paddingLeft), right = box.right - parseFloat(style.paddingRight);
                  const tabs = [...tablist.querySelectorAll('[role="tab"]')].map(tab => tab.getBoundingClientRect());
                  return {widths: tabs.map(tab => tab.width),
                    starts: tabs.filter((tab, index) => !index || tab.top !== tabs[index - 1].top).map(tab => tab.left - left),
                    space: right - Math.max(...tabs.map(tab => tab.right))};
                """)
                if tab_width is None:
                    tab_width = tab_layout["widths"][0]
                assert all(abs(value - tab_width) <= 1 for value in tab_layout["widths"]), tab_layout
                assert len(tab_layout["starts"]) == (2 if width == 320 else 1), tab_layout
                assert all(abs(value) <= 1 for value in tab_layout["starts"]), tab_layout
                assert tab_layout["space"] > 8, tab_layout
                switches.append({"width": width, "label": selected, **bounds, "tab_layout": tab_layout})
            if width == 320:
                web.named("Choose visible columns")
                popup = web.script("""
                  const {left, top, right, bottom} = document.querySelector('#visible-column-menu').getBoundingClientRect();
                  return {left, top, right, bottom, width: innerWidth, height: innerHeight};
                """)
                assert popup["left"] >= 0 and popup["right"] <= popup["width"], popup
                assert popup["top"] >= 0 and popup["bottom"] <= popup["height"], popup
                web.named("Close visible columns", "#visible-column-menu")
            _tap_blank(web, '.brand-name')
        web.request("POST", web.route("window/rect"), {"width": 1280, "height": 827})
        _settle(web)
        assert abs(web.view()["viewportHeight"] - baseline) <= 1
        blanks = []
        for selector in ['.table-meta', '.project-tabs', '.app-header']:
            web.named("Open Filter")
            blanks.append({"selector": selector, **_tap_blank(web, selector)})

        web.named("Open Filter")
        web.tap(web.node('[aria-label="Search rows"]'))
        assert web.script("return !!document.querySelector('#analysis-drawer');"), "Search focus is meaningful, not a blank dismissal"
        web.write('[aria-label="Search rows"]', "keep")
        web.applied(search="keep"); web.results(data["total"] - data["total"] // 5)
        web.named("Clear all filters")
        web.applied(search="", searchColumns=[], flagFilter="all", bookmarkedOnly=False, condition=None)
        web.results(data["total"])
        assert web.script("return !!document.querySelector('#analysis-drawer');"), "Clear filters must act without dismissing its panel"

        web.named("Choose visible columns")
        web.tap(web.node('input[aria-label="Find a column"]'))
        assert web.script("return !!document.querySelector('#analysis-drawer');"), "Column picker interactions keep the panel"
        web.named("Close visible columns", "#visible-column-menu")
        web.named("Search syntax help")
        web.named("Close search syntax", "#search-syntax-help")
        assert web.script("return !!document.querySelector('#analysis-drawer');"), "Other popovers are meaningful controls"

        web.tap(web.node('.data-row button[data-column-id]'))
        wait_for(lambda: web.script("return !!document.querySelector('.row-detail-dialog');"), bool, "Table cell opens the actual row detail")
        assert web.script("return !!document.querySelector('#analysis-drawer');"), "Opening row details does not dismiss the tool panel"
        web.named("Close", ".row-detail-dialog")
        assert web.script("return !!document.querySelector('#analysis-drawer');"), "Closing the row modal is not a blank outside click"

        selection = web.script("const e=document.querySelector('.brand-name'),r=e.getBoundingClientRect();return {x:Math.round(r.left+3),end:Math.round(r.right-3),y:Math.round((r.top+r.bottom)/2)};")
        web.request("POST", web.route("actions"), {"actions": [{"type": "pointer", "id": "drawer-title-selection", "parameters": {"pointerType": "mouse"}, "actions": [
            {"type": "pointerMove", "x": selection["x"], "y": selection["y"], "origin": "viewport"},
            {"type": "pointerDown", "button": 0},
            {"type": "pointerMove", "x": selection["end"], "y": selection["y"], "duration": 80, "origin": "viewport"},
            {"type": "pointerUp", "button": 0}]}]})
        assert web.script("return !!document.querySelector('#analysis-drawer');"), "Dragging across title text must not be treated as a blank click"
        web.script("getSelection()?.removeAllRanges();")
        _tap_blank(web, '.table-meta')
        report["drawer_interaction"] = {"analysis_tabs": tabs, "timeline_first": True, "remembered_tool": True,
            "reachable_switches": switches, "blank_targets": blanks, "controls_popovers_and_modals_preserved": True,
            "clear_filters_performs_its_action": True, "text_drag_does_not_dismiss": True}
        web.screenshot(evidence / "central-panel-controls.png")
    finally:
        web.script("getSelection()?.removeAllRanges();")
        web.request("POST", web.route("window/rect"), {"width": 1280, "height": 827})
        web.close_drawer()


def verify_condition_buttons(web, evidence: Path, report: dict) -> None:
    web.drawer("Conditions")
    try:
        _settle(web)
        rules = web.script("""
          const root=document.querySelector('.condition-editor'),kind=root.querySelector('.group-kind'),s=getComputedStyle(kind);
          return {help:document.querySelector('#tool-tab-conditions').title,
            empty:root.querySelector('.empty-group')?.textContent.trim(),inline:!!root.querySelector('.rules-help'),font:parseFloat(s.fontSize),
            width:kind.getBoundingClientRect().width,oldCount:!!root.querySelector('.condition-count'),
            oldMeaning:!!root.querySelector('.group-meaning'),toolbarPattern:!!root.querySelector('.group-toolbar .add-format')};
        """)
        assert "Changes apply automatically" in rules["help"] and not rules["inline"], rules
        assert rules["empty"] == "No filter rules defined.", rules
        assert rules["font"] == 11 and rules["width"] <= 60, rules
        assert not rules["oldCount"] and not rules["oldMeaning"] and not rules["toolbarPattern"], rules
        buttons = web.script("""
          const root=document.querySelector('.condition-editor .group-toolbar'),c=document.createElement('canvas').getContext('2d');
          return ['Add condition','Add group'].map(name=>{
            const e=root.querySelector('[aria-label="'+name+'"]'),r=e.getBoundingClientRect(),s=getComputedStyle(e),hit=document.elementFromPoint(r.left+r.width/2,r.top+r.height/2);
            c.clearRect(0,0,1,1);c.fillStyle=s.borderTopColor;c.fillRect(0,0,1,1);
            return {name,tag:e.tagName,text:e.textContent.trim(),width:r.width,height:r.height,
              border:parseFloat(s.borderTopWidth),borderAlpha:c.getImageData(0,0,1,1).data[3],
              rect:{left:r.left,top:r.top,right:r.right,bottom:r.bottom},
              reachable:e.contains(hit),hit:hit?{tag:hit.tagName,classes:String(hit.className)}:null};
          });
        """)
        report["condition_layout"] = web.script("""
          return ['#analysis-drawer','.analysis-body','.filters','.project-view'].map(selector=>{
            const e=document.querySelector(selector),r=e.getBoundingClientRect(),s=getComputedStyle(e);
            return {selector,top:r.top,bottom:r.bottom,height:r.height,position:s.position,z:s.zIndex,
              cssTop:s.top,cssBottom:s.bottom,overflow:s.overflow,offsetParent:e.offsetParent?.className};
          });
        """)
        assert all(button["tag"] == "BUTTON" and button["width"] >= 40
            and 24 <= button["height"] <= 28 and button["border"] >= 1
            and button["borderAlpha"] > 0 and button["reachable"] for button in buttons), buttons
        assert "Condition" in buttons[0]["text"] and "Group" in buttons[1]["text"], buttons
        web.script("document.querySelector('.condition-editor [aria-label=\"Add condition\"]').focus();")
        web.press("\ue004")
        web.press("\ue004", modifier="shift")
        focus = web.script("const e=document.activeElement,s=getComputedStyle(e);return {name:e.getAttribute('aria-label'),visible:e.matches(':focus-visible'),outline:parseFloat(s.outlineWidth)};")
        assert focus["name"] == "Add condition" and focus["visible"] and focus["outline"] >= 2, focus
        web.screenshot(evidence / "condition-add-buttons.png")
        report["condition_buttons"] = {"buttons": buttons, "keyboard_focus": focus, "compact_rules": rules}
        web.named("Add condition", ".condition-editor", keyboard=True)
        web.named("Add group", ".condition-editor", keyboard=True)
        for remove, target in [("Remove condition", "Combine conditions"), ("Remove group", "Add condition")]:
            web.named(remove, ".condition-editor", keyboard=True)
            assert web.script("return document.activeElement.getAttribute('aria-label');") == target
    except Exception:
        web.screenshot(evidence / "condition-buttons-failure.png")
        raise
    finally:
        web.close_drawer()
