<script lang="ts">
  import { displayName, previewPrefix } from '../../ipcValues';
  import { createEventDispatcher } from 'svelte';
  import { logTitle } from '../../utils/logLabels';
  import { formatCount } from '../../utils/formatCount';
  import { focusIfLost } from '../../utils/keyboard';
  import { shortSha } from '../../imports/importOptions';
  import type { RecentProject } from '../../types';
  import ReloadAction from '../ReloadAction.svelte';
  import PanelAction from '../PanelAction.svelte';
  import ResultPager from '../ResultPager.svelte';

  export let projects: RecentProject[];
  export let recentLabels: ReadonlyMap<string, string>;
  export let selectedProjectId: string | null;
  export let deleteErrors: ReadonlyMap<string, string>;
  export let deletingProjectIds: ReadonlySet<string>;
  export let isLoadingProjects: boolean;
  export let projectsError: string;

  const dispatch = createEventDispatcher<{ recentInteraction: void; openProjects: string[]; deleteProjects: string[]; loadProjects: void }>();
  const interact = () => dispatch('recentInteraction');
  let selected = new Set<string>();
  let checked: string[] = [];
  let section: HTMLElement;
  let selectAll: HTMLInputElement;
  const pageSize = 100;
  let offset = 0;
  let pager: ResultPager;
  let list: HTMLUListElement;
  $: if (offset && offset >= projects.length) offset = Math.floor(Math.max(0, projects.length - 1) / pageSize) * pageSize;
  $: page = projects.slice(offset, offset + pageSize);
  $: available = projects.map(project => project.meta.id).filter(id => !deletingProjectIds.has(id));
  $: {
    checked = available.filter(id => selected.has(id));
    if (!deletingProjectIds.size && checked.length < selected.size) selected = new Set(checked);
  }
  $: if (selectAll) selectAll.indeterminate = checked.length > 0 && checked.length < available.length;

  function movePage(step: -1 | 1) {
    offset += step * pageSize;
    pager?.showPage(list);
  }

  export function captureFocus(control: EventTarget | null) {
    if (!(control instanceof HTMLElement) || !section?.contains(control)) return;
    const row = control.closest('.project-row');
    const neighbors = [row?.nextElementSibling, row?.previousElementSibling];
    return () => {
      if (document.activeElement !== document.body && document.activeElement !== control) return;
      if (control.isConnected && !control.matches(':disabled')) return focusIfLost(control);
      const cards = neighbors.map(item => item?.querySelector<HTMLButtonElement>('.project-card'));
      focusIfLost(...cards, selectAll, section.querySelector<HTMLButtonElement>('.section-head button'));
      const target = document.activeElement;
      if (target && section.contains(target)) (target.closest('.project-row') ?? target).scrollIntoView({ block: 'nearest' });
    };
  }

  function toggle(id: string, value: boolean) {
    const next = new Set(selected);
    if (value) next.add(id);
    else next.delete(id);
    selected = next;
  }

  function requestDelete(event: MouseEvent, ids: string[]) {
    (event.currentTarget as HTMLButtonElement).focus({ preventScroll: true });
    dispatch('deleteProjects', ids);
  }

  const formatCreatedAt = (timestamp: string) => {
    const date = new Date(timestamp);
    if (!timestamp || !Number.isFinite(date.getTime())) return '—';
    const two = (value: number) => String(value).padStart(2, '0');
    const year = String(date.getFullYear()).padStart(4, '0');
    return `${year}-${two(date.getMonth() + 1)}-${two(date.getDate())} ${two(date.getHours())}:${two(date.getMinutes())}`;
  };

  const truncateText = (text: string, length: number) => {
    return text.length > length ? `${previewPrefix(text, length)}…` : text;
  };
</script>

<section class="project-section" bind:this={section} aria-label="Recent projects" aria-busy={isLoadingProjects}
  on:pointerdown={interact} on:focusin={interact} on:input={interact}>
  <div class="section-head">
    <h3>Recent</h3>
    {#if isLoadingProjects && projects.length > 0}
      <span class="project-count" role="status">Refreshing…</span>
    {/if}
    <ReloadAction label="Refresh projects" loading={isLoadingProjects} reload={() => dispatch('loadProjects')} />
  </div>

  {#if projectsError}
    <p class="project-load-error" role="alert">{projectsError}</p>
  {/if}
  {#if isLoadingProjects && projects.length === 0}
    <p class="empty-list">Loading projects…</p>
  {:else if projects.length === 0 && !projectsError}
    <div class="empty-list">
      <p>No projects yet.</p>
    </div>
  {:else if projects.length > 0}
    <div class="project-controls">
      <div class="project-selection">
        <label>
          <input type="checkbox" bind:this={selectAll} aria-label="Select all recent projects"
            disabled={!available.length} checked={available.length > 0 && checked.length === available.length}
            on:change={event => selected = new Set(event.currentTarget.checked ? available : [])} />
          Select all
        </label>
        {#if checked.length}
          <span class="project-count" role="status">{checked.length} selected</span>
          <PanelAction icon="open" label="Open selected projects" on:click={() => dispatch('openProjects', checked)} />
          <PanelAction icon="delete" label="Delete selected projects" on:click={event => requestDelete(event, checked)} />
        {/if}
      </div>
      {#if projects.length > pageSize}
        <ResultPager bind:this={pager} label="Recent pages" item="project" move={movePage}
          {offset} {pageSize} total={projects.length} />
      {/if}
    </div>
    <ul class="project-list" class:paged={projects.length > pageSize} bind:this={list}>
      {#each page as project (project.meta.id)}
        {@const { name, suffix, label } = logTitle(project.meta, recentLabels)}
        {@const deleting = deletingProjectIds.has(project.meta.id)}
        <li class="project-row" aria-busy={deleting}>
          <input type="checkbox" aria-label={'Select ' + label} disabled={deleting}
            checked={!deleting && selected.has(project.meta.id)} on:change={event => toggle(project.meta.id, event.currentTarget.checked)} />
          <button
            type="button"
            class="project-card"
            class:selected={project.meta.id === selectedProjectId}
            disabled={deleting}
            on:click={() => dispatch('openProjects', [project.meta.id])}
          >
            <span class="project-top">
              <span class="project-name" title={displayName(project.meta.source_path || project.meta.source_file_name || project.meta.name)}>{name}</span>
              <span class="project-date">
                {deleting ? 'Deleting…' : formatCreatedAt(project.meta.created_at)}
              </span>
            </span>
            {#if project.meta.source_sha256 || suffix}
              <span class="project-hash" title={project.meta.source_sha256 ? `SHA-256: ${project.meta.source_sha256}` : undefined}>
                {#if project.meta.source_sha256}
                  <code>{shortSha(project.meta.source_sha256)}</code>
                {/if}
                {#if suffix}
                  <code title={project.meta.id}>{suffix}</code>
                {/if}
              </span>
            {/if}
            {#if !deleting && deleteErrors.has(project.meta.id)}
              <span class="project-load-error">{deleteErrors.get(project.meta.id)}</span>
            {/if}
            {#if project.meta.description}
              <span class="project-desc">{truncateText(project.meta.description, 70)}</span>
            {/if}
            <span class="project-stats">
              <span>{formatCount(project.meta.total_records, 'row')}</span>
              <span class="project-flagged">{project.meta.flagged_records} flagged</span>
              <span class="project-version" title={`Created with Trivium ${project.meta.created_with_version}`}>v{project.meta.created_with_version}</span>
            </span>
          </button>
          <PanelAction icon="delete" label={'Delete ' + label} disabled={deleting}
            on:click={event => requestDelete(event, [project.meta.id])} />
        </li>
      {/each}
    </ul>
  {/if}
</section>

<style>
  .project-load-error { max-height: 9rem; flex-shrink: 0; overflow-y: auto; white-space: pre-line; margin: 0; color: var(--danger); font-size: 11px; overflow-wrap: anywhere; }
  .project-count { color: var(--muted); font-size: 11px; }
  .project-card:disabled { opacity: .6; cursor: progress; }

  .project-section {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }

  .section-head, .project-selection {
    display: flex;
    align-items: center;
    gap: 4px;
  }

  .project-controls {
    position: sticky;
    top: 0;
    z-index: 1;
    background: var(--surface);
  }

  .project-selection { min-height: 27px; }

  .project-selection label {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-right: auto;
    color: var(--muted);
    font-size: 11px;
    cursor: pointer;
  }

  .section-head h3 {
    margin: 0 auto 0 0;
    color: var(--muted);
    font-size: 10px;
    font-weight: 600;
    letter-spacing: 0.1em;
    text-transform: uppercase;
  }

  .empty-list {
    margin: 0;
    padding: 18px 2px;
    color: var(--muted);
    font-size: 12px;
  }

  .empty-list p {
    margin: 0 0 4px;
  }

  .project-list {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 6px;
  }

  .project-list.paged { --controls-margin: 60px; scroll-margin-block-start: var(--controls-margin); }

  .project-row {
    display: flex;
    align-items: center;
    gap: 4px;
    scroll-margin-block: var(--controls-margin, 32px) 32px;
  }

  .project-row > :global(*) { scroll-margin-block: inherit; }

  .project-row input { margin-right: 4px; transition: none; }

  .project-row :global(.icon-button) { color: var(--muted); }

  .project-card {
    flex: 1;
    min-width: 0;
    display: flex;
    flex-direction: column;
    gap: 4px;
    padding: 10px 11px;
    border: 1px solid var(--border);
    border-radius: 9px;
    background: var(--surface);
    text-align: left;
    transition: background 120ms ease, border-color 120ms ease;
  }

  .project-card:hover {
    border-color: var(--border-strong);
    background: var(--surface-weak);
  }

  .project-card.selected {
    border-color: var(--accent-border);
    background: var(--accent-soft);
  }

  .project-top {
    display: flex;
    width: 100%;
    align-items: baseline;
    justify-content: space-between;
    gap: 8px;
    min-width: 0;
  }

  .project-name {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    color: var(--fg);
    font-size: 12.5px;
    font-weight: 600;
  }

  .project-date {
    flex: 0 0 auto;
    color: var(--muted);
    font-family: var(--font-mono);
    font-size: 9.5px;
  }

  .project-desc {
    display: block;
    margin: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    color: var(--muted);
    font-size: 11px;
  }

  .project-hash { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; color: var(--muted); font-size: 10px; }
  .project-hash code { font: 10.5px var(--font-mono); white-space: nowrap; }

  .project-stats {
    display: flex;
    align-items: center;
    gap: 12px;
    color: var(--muted);
    font-size: 10.5px;
  }

  .project-version {
    margin-left: auto;
    font-family: var(--font-mono);
  }
</style>
