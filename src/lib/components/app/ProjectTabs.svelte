<script lang="ts">
  import Icon from '../Icon.svelte';
  import { isHistoryShortcut, releaseOffscreenFocus, unmodifiedKey } from '../../utils/keyboard';
  import { createEventDispatcher, onDestroy, tick } from 'svelte';
  import { logTitle, type ProjectTab } from '../../utils/logLabels';
  import { temporaryHint } from '../../analysis/logs';
  import TemporaryIcon from '../TemporaryIcon.svelte';
  import ProjectTabContextMenu from './ProjectTabContextMenu.svelte';

  export let tabs: ProjectTab[] = [];
  export let selectedProjectId: string | null = null;
  export let busy = false;
  export let analysisBusy = false;
  export let canOpenTimeline: (projectId: string) => boolean = () => true;
  const dispatch = createEventDispatcher<{
    timeline: string; select: string; close: string; keyboardClose: string; closeOthers: string; closeRight: string; closeAll: void;
  }>();
  export let tabLabels = new Map<string, string>();
  let tabList: HTMLDivElement;
  let stripEl: HTMLDivElement;
  let hasOverflow = false;
  let atStart = true;
  let atEnd = true;
  let layoutVersion = 0;
  let disposed = false;
  let menuState: { projectId: string; trigger: HTMLButtonElement; x: number; y: number } | null = null;

  const closeMenu = (restoreFocus = false) => {
    const trigger = menuState?.trigger;
    menuState = null;
    if (!restoreFocus || !trigger?.isConnected) return;
    const bounds = trigger.getBoundingClientRect();
    const viewport = tabList?.getBoundingClientRect();
    if (viewport && (bounds.right <= viewport.left || bounds.left >= viewport.right)) return;
    trigger.focus({ preventScroll: true });
  };
  const openMenu = (event: MouseEvent | KeyboardEvent, projectId: string) => {
    event.preventDefault();
    event.stopPropagation();
    if (busy || !tabs.some(project => project.id === projectId)) return;
    const trigger = event.currentTarget as HTMLButtonElement;
    const bounds = trigger.getBoundingClientRect();
    const pointer = 'clientX' in event && (event.clientX !== 0 || event.clientY !== 0);
    menuState = { projectId, trigger, x: pointer ? event.clientX : bounds.left, y: pointer ? event.clientY : bounds.bottom };
  };
  const contextKey = (event: KeyboardEvent, projectId: string) => {
    if (event.key !== 'ContextMenu' && !(event.shiftKey && event.key === 'F10')) return false;
    openMenu(event, projectId);
    return true;
  };
  const closeProject = (projectId: string, click?: MouseEvent) => {
    if (!busy) dispatch(click?.detail ? 'close' : 'keyboardClose', projectId);
  };
  const runMenuAction = (action: 'timeline' | 'close' | 'others' | 'right' | 'all') => {
    const target = menuState?.projectId;
    closeMenu(true);
    const index = tabs.findIndex(project => project.id === target);
    if (busy || !target || index < 0) return;
    if (action === 'timeline') { if (!analysisBusy && canOpenTimeline(target)) dispatch('timeline', target); }
    else if (action === 'close') closeProject(target);
    else if (action === 'others' && tabs.length > 1) dispatch('closeOthers', target);
    else if (action === 'right' && index < tabs.length - 1) dispatch('closeRight', target);
    else if (action === 'all') dispatch('closeAll');
  };
  const selectProject = (projectId: string) => { if (!busy) dispatch('select', projectId); };
  $: if (menuState && (busy || !tabs.some(project => project.id === menuState?.projectId))) closeMenu();
  $: contextIndex = menuState ? tabs.findIndex(project => project.id === menuState?.projectId) : -1;
  $: contextProject = tabs[contextIndex];

  const updateScrollEdges = () => {
    if (!tabList) return;
    atStart = tabList.scrollLeft <= 1;
    atEnd = tabList.scrollLeft + tabList.clientWidth >= tabList.scrollWidth - 1;
  };

  const revealSelected = () => {
    if (!tabList || !selectedProjectId) return;
    const tab = document.getElementById(`project-tab-${selectedProjectId}`)?.parentElement;
    if (!tab || !tabList.contains(tab)) return;
    const viewport = tabList.getBoundingClientRect();
    const bounds = tab.getBoundingClientRect();
    if (bounds.left < viewport.left) tabList.scrollLeft += bounds.left - viewport.left;
    else if (bounds.right > viewport.right) tabList.scrollLeft += bounds.right - viewport.right;
    updateScrollEdges();
  };

  export function focusCurrentTab(): boolean {
    const tab = tabList?.querySelector<HTMLButtonElement>('[role="tab"][tabindex="0"]:not(:disabled)');
    if (!tab) return false;
    revealSelected();
    tab.focus({ preventScroll: true });
    return true;
  }

  const refreshLayout = async (_key: string) => {
    const version = ++layoutVersion;
    await tick();
    if (disposed || version !== layoutVersion || !stripEl || !tabList) return;
    const style = getComputedStyle(stripEl);
    // Compare with the full strip width, independent of whether scroll buttons
    // currently occupy space, so removing the buttons cannot oscillate.
    const available = stripEl.clientWidth - parseFloat(style.paddingLeft) - parseFloat(style.paddingRight);
    hasOverflow = tabList.scrollWidth > available + 1;
    await tick();
    if (!disposed && version === layoutVersion) revealSelected();
  };

  const observeStrip = (node: HTMLDivElement) => {
    const observer = new ResizeObserver(() => { void refreshLayout(layoutKey); });
    observer.observe(node);
    void tick().then(() => {
      if (node.isConnected && tabList) observer.observe(tabList);
    });
    return { destroy: () => observer.disconnect() };
  };

  // Pending exports can change duplicate labels without changing the open tabs.
  $: layoutKey = JSON.stringify([selectedProjectId, tabs.map((project) => [project.id, tabLabels.get(project.id) ?? project.name, project.temporary])]);
  $: void refreshLayout(layoutKey);

  const scrollTabs = (direction: -1 | 1) => {
    tabList?.scrollBy({ left: direction * Math.max(96, tabList.clientWidth * .8) });
    updateScrollEdges();
  };

  const handleWheel = (event: WheelEvent) => {
    if (!hasOverflow || !tabList) return;
    const delta = Math.abs(event.deltaX) > Math.abs(event.deltaY) ? event.deltaX : event.deltaY;
    if (!delta) return;
    event.preventDefault();
    const scale = event.deltaMode === 1 ? 24 : event.deltaMode === 2 ? tabList.clientWidth : 1;
    tabList.scrollLeft += delta * scale;
    updateScrollEdges();
  };

  onDestroy(() => { disposed = true; layoutVersion += 1; });

  const navigate = (event: KeyboardEvent, index: number) => {
    const project = tabs[index];
    if (busy || !project || isHistoryShortcut(event) || contextKey(event, project.id)) return;
    if (unmodifiedKey(event) === 'Delete' && !event.repeat) {
      event.preventDefault();
      closeProject(project.id);
      return;
    }
    const next = event.key === 'ArrowRight' ? (index + 1) % tabs.length
      : event.key === 'ArrowLeft' ? (index + tabs.length - 1) % tabs.length
      : event.key === 'Home' ? 0 : event.key === 'End' ? tabs.length - 1 : -1;
    if (next < 0) return;
    event.preventDefault();
    const target = tabs[next].id;
    selectProject(target);
    void tick().then(() => {
      if (disposed || selectedProjectId !== target) return;
      document.getElementById(`project-tab-${target}`)?.focus({ preventScroll: true });
    });
  };
</script>

{#if tabs.length > 0}
  <div class="project-tab-strip" bind:this={stripEl} use:observeStrip>
    {#if hasOverflow}
      <button class="tab-scroll" type="button" aria-label="Scroll tabs left" title="Scroll tabs left"
        disabled={busy || atStart} on:click={() => scrollTabs(-1)}>
        <Icon name="previous" size={13} />
      </button>
    {/if}
  <div class="project-tabs" bind:this={tabList} role="tablist" aria-label="Open projects"
    tabindex="-1" on:wheel|nonpassive={handleWheel} on:scroll={releaseOffscreenFocus} on:scroll={updateScrollEdges}>
    {#each tabs as project, index (project.id)}
      {@const temporary = project.temporary}
      {@const { name, suffix, label } = logTitle(project, tabLabels)}
      <div class="project-tab" class:active={selectedProjectId === project.id} role="presentation">
        <button
          class="tab-label"
          type="button"
          role="tab"
          id={`project-tab-${project.id}`}
          aria-selected={selectedProjectId === project.id}
          aria-controls={`project-panel-${project.id}`}
          aria-haspopup="menu" aria-expanded={menuState?.projectId === project.id}
          tabindex={selectedProjectId === project.id || (!selectedProjectId && index === 0) ? 0 : -1}
          disabled={busy}
          title={temporary ? `${label}\n${temporaryHint}` : label}
          aria-label={temporary ? `${label} (temporary view)` : undefined}
          on:click={() => selectProject(project.id)}
          on:contextmenu={(event) => openMenu(event, project.id)}
          on:keydown={(event) => navigate(event, index)}
        >
          {#if temporary}
            <TemporaryIcon />
          {/if}
          <span>{name}</span>{suffix}
        </button>
        <button
          class="tab-close"
          type="button"
          aria-label={`Close ${label}`}
          title={temporary ? 'Close and remove this temporary result' : 'Close tab and keep the project and annotations'}
          tabindex={selectedProjectId === project.id ? 0 : -1}
          disabled={busy} aria-haspopup="menu"
          on:click={(event) => closeProject(project.id, event)}
          on:contextmenu={(event) => openMenu(event, project.id)}
          on:keydown={(event) => contextKey(event, project.id)}
        >
          <Icon name="close" size={12} />
        </button>
      </div>
    {/each}
  </div>
    {#if hasOverflow}
      <button class="tab-scroll" type="button" aria-label="Scroll tabs right" title="Scroll tabs right"
        disabled={busy || atEnd} on:click={() => scrollTabs(1)}>
        <Icon name="next" size={13} />
      </button>
    {/if}
  </div>
{/if}

{#if menuState && contextProject}
  {#key menuState}
    <ProjectTabContextMenu {analysisBusy} label={logTitle(contextProject, tabLabels).label}
      sourcePath={contextProject.temporary ? null : contextProject.sourcePath}
      x={menuState.x} y={menuState.y} canCloseOthers={tabs.length > 1}
      canCloseRight={contextIndex < tabs.length - 1} disabled={busy}
      timelineDisabled={!canOpenTimeline(contextProject.id)}
      on:close={event => closeMenu(event.detail.restoreFocus)} on:action={event => runMenuAction(event.detail)} />
  {/key}
{/if}

<style>
  .project-tab-strip { display: flex; flex: 0 0 auto; align-items: center; min-width: 0; height: 31px; padding: 0 12px; border-bottom: 1px solid var(--border); background: var(--surface-soft); }
  .project-tabs { display: flex; flex: 1 1 auto; min-width: 0; gap: 2px; height: 100%; overflow: hidden; }
  .project-tab { display: flex; flex: 0 0 auto; align-items: center; min-width: 70px; max-width: 240px; border-bottom: 2px solid transparent; color: var(--muted); }
  .project-tab.active { border-bottom-color: var(--accent); background: var(--surface); color: var(--fg); }
  button { height: 27px; border: 0; border-radius: 0; background: transparent; color: inherit; box-shadow: none; }
  .tab-label { display: flex; align-items: center; min-width: 0; padding: 2px 7px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-size: 11.5px; text-align: left; }
  .tab-label :global(.temporary-icon) { margin-right: 5px; }
  .tab-label span { overflow: hidden; text-overflow: ellipsis; margin-right: 3px; }
  .tab-close { display: flex; align-items: center; justify-content: center; flex: 0 0 24px; width: 24px; padding: 0; }
  .tab-scroll { display: inline-flex; align-items: center; justify-content: center; flex: 0 0 22px; width: 22px; padding: 0; color: var(--muted); }
  .tab-scroll:disabled { opacity: .3; cursor: default; }
  button:hover:not(:disabled) { background: var(--hover); }
  .tab-label:disabled, .tab-close:disabled { opacity: .5; cursor: wait; }
  button:focus-visible { outline: var(--focus-ring); outline-offset: -2px; }
</style>
