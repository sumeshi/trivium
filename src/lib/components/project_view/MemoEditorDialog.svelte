<script lang="ts">
  import { createEventDispatcher, onDestroy, tick } from 'svelte';
  import { get } from 'svelte/store';
  import { createCompositionGuard, isTabKey } from '../../utils/keyboard';
  import { buildMemoPatch } from '../../annotations/memoAnnotation';
  import { errorMessage, isMemoConflict } from '../../errors';
  import type { CachedRow } from '../../table/state';
  import { copyTextareaText, createTextareaTextEditor, pastedTextareaText, textForTextarea } from '../../utils/textareaText';
  import { useWorkspace } from "../../workspace/context";
  const {
    memoEditor, backend, saveAnnotation, currentProjectId,
  } = useWorkspace();

  const dispatch = createEventDispatcher();

  let memoDraft = '';
  let memoSaving = false;
  let memoError: string | null = null;
  let conflictMemo: string | null = null;
  let readingConflict = false;
  let savedNoteEl: HTMLTextAreaElement | null = null;
  let textareaEl: HTMLTextAreaElement | null = null;
  let tagInputEl: HTMLInputElement | null = null;
  let backdropEl: HTMLDivElement | null = null;
  let tagDraft = '';
  let tagList: string[] = [];
  let bookmarkDraft = false;
  let memoText = createTextareaTextEditor();
  const memoComposition = createCompositionGuard();
  const tagComposition = createCompositionGuard();

  const baseline = (row: CachedRow) => conflictMemo === null ? row : { ...row, memo: conflictMemo };
  $: replacing = conflictMemo !== null && memoDraft !== conflictMemo;

  const useSavedNote = () => {
    if (conflictMemo === null) return;
    memoDraft = conflictMemo;
    memoText = createTextareaTextEditor();
    textareaEl?.focus();
  };

  export function hasUnsavedChanges(): boolean {
    const editor = get(memoEditor);
    if (editor && readingConflict) return true;
    if (!editor || memoSaving) return false;
    return tagDraft.trim().length > 0 || Object.keys(buildMemoPatch(baseline(editor.row), {
      memo: memoDraft, tags: tagList, bookmarked: bookmarkDraft,
    })).length > 0;
  }

  // Automatic tab changes must retain the editor until a pending save has
  // succeeded; on failure this component still owns the draft for retry.
  export function hasUncommittedChanges(): boolean {
    return !!get(memoEditor) && (memoSaving || hasUnsavedChanges());
  }

  export function focusDraft(): void {
    textareaEl?.focus();
  }

  const pasteMemo = (event: ClipboardEvent & { currentTarget: HTMLTextAreaElement }) => {
    const value = pastedTextareaText(memoDraft, event);
    if (value !== undefined) memoDraft = value;
  };

  const closeMemoEditor = () => {
    const editor = get(memoEditor);
    memoEditor.set(null);
    memoDraft = '';
    memoError = null;
    memoSaving = false;
    tagDraft = '';
    tagList = [];
    bookmarkDraft = false;
    memoComposition.reset();
    tagComposition.reset();
    if (!editor?.trigger) return;
    void tick().then(() => {
      const { projectId, rowIndex, trigger } = editor;
      if (!get(memoEditor) && get(currentProjectId) === projectId && trigger.isConnected && !trigger.disabled
        && document.activeElement === document.body
        && trigger.closest<HTMLElement>('[data-row-index]')?.dataset.rowIndex === String(rowIndex)) {
        trigger.focus({ preventScroll: true });
      }
    });
  };

  const addTags = () => {
    const parts = tagDraft
      .split(',')
      .map((tag) => tag.trim())
      .filter((tag) => tag.length > 0);
    if (parts.length === 0) {
      tagDraft = '';
      return;
    }
    const merged = [...tagList];
    for (const tag of parts) {
      if (!merged.includes(tag)) {
        merged.push(tag);
      }
    }
    tagList = merged;
    tagDraft = '';
  };

  const removeTag = async (tag: string, event?: MouseEvent) => {
    const trigger = event?.currentTarget;
    const hadFocus = trigger && trigger === document.activeElement;
    const editor = get(memoEditor);
    tagList = tagList.filter((existing) => existing !== tag);
    if (!hadFocus) return;
    await tick();
    if (get(memoEditor) === editor && document.activeElement === document.body) {
      tagInputEl?.focus({ preventScroll: true });
    }
  };

  const saveMemo = async () => {
    const editor = get(memoEditor);
    if (!editor || memoSaving) return;
    addTags();
    const row = baseline(editor.row);
    const patch = buildMemoPatch(row, { memo: memoDraft, tags: tagList, bookmarked: bookmarkDraft });
    if (Object.keys(patch).length === 0) {
      closeMemoEditor();
      return;
    }
    const backendInstance = get(backend);
    if (!backendInstance) {
      memoError = 'Backend is not available.';
      return;
    }

    memoSaving = true;
    memoError = null;
    // Disabled controls leave the tab order. Keep keyboard events in the
    // dialog while the accepted save is pending instead of focusing the table.
    backdropEl?.focus();

    try {
      const saved = await saveAnnotation(editor.projectId, row, patch);
      if (!saved || get(currentProjectId) !== editor.projectId) return;

      dispatch('notify', { message: 'Note updated.', tone: 'success' });
      if (get(memoEditor) === editor) {
        closeMemoEditor();
      }
    } catch (error) {
      if (get(currentProjectId) !== editor.projectId || get(memoEditor) !== editor) return;
      if (isMemoConflict(error)) {
        readingConflict = true;
        try {
          // The row may no longer belong to the active filter.
          const page = await backendInstance.queryProjectRows({
            projectId: editor.projectId, offset: editor.rowIndex, limit: 1, pageColumns: [],
            search: '', searchColumns: [], condition: null, flagFilter: 'all', bookmarkedOnly: false,
            sortKey: null, sortDirection: 'asc',
          });
          if (get(memoEditor) !== editor) return;
          const latest = page.rows[0];
          if (latest?.row_index !== editor.rowIndex) throw new Error('Note unavailable.');
          conflictMemo = latest.memo ?? '';
          memoError = errorMessage(error);
        } catch {
          if (get(memoEditor) === editor) memoError = 'The saved note changed and could not be loaded. Retry to check it again.';
        }
        return;
      }
      console.error('saveMemo: Backend updateFlag failed:', error);
      // The saved baseline is restored by the workspace; keep the draft for retry.
      memoError = 'Failed to update note.';
      dispatch('notify', { message: 'Failed to update note.', tone: 'error' });
    } finally {
      if (get(memoEditor) === editor) {
        memoSaving = false;
        readingConflict = false;
      }
      if (get(memoEditor) === editor && memoError) {
        await tick();
        if (get(memoEditor) === editor) (savedNoteEl ?? textareaEl)?.focus();
      }
    }
  };

  const handleMemoBackdropClick = (event: MouseEvent) => {
    if (event.target === event.currentTarget && !hasUncommittedChanges()) {
      closeMemoEditor();
    }
  };

  const handleMemoBackdropKey = (event: KeyboardEvent) => {
    if (isTabKey(event) && !event.altKey && !event.ctrlKey && !event.metaKey) {
      event.preventDefault();
      event.stopPropagation();
      const controls = [...(backdropEl?.querySelectorAll<HTMLElement>('button:not(:disabled), input:not(:disabled), textarea:not(:disabled)') ?? [])]
        .filter(control => control.tabIndex >= 0 && control.getClientRects().length);
      if (!controls.length) { backdropEl?.focus(); return; }
      const index = controls.indexOf(document.activeElement as HTMLElement);
      const next = event.shiftKey ? (index <= 0 ? controls.length - 1 : index - 1)
        : (index + 1) % controls.length;
      (controls[next] ?? backdropEl)?.focus();
      return;
    }
    if (event.key === 'Escape') dismissWithEscape(event);
  };

  export function dismissWithEscape(event: KeyboardEvent) {
    // Escape may cancel the IME candidate window without closing the editor.
    event.stopPropagation();
    if (memoComposition.blocksShortcut(event) || tagComposition.blocksShortcut(event)) return;
    // Keep the dialog (and the draft) open while a save is in flight; the
    // window-level Escape handler must not close it either.
    event.preventDefault();
    if (!memoSaving) {
      closeMemoEditor();
    }
  }

  const stopMemoEditorSubscription = memoEditor.subscribe(async (editor) => {
    if (!editor) return;
    memoText = createTextareaTextEditor();
    memoDraft = editor.row.memo ?? '';
    tagList = [...(editor.row.tags ?? [])];
    tagDraft = '';
    bookmarkDraft = editor.row.bookmarked ?? false;
    memoError = null;
    memoSaving = false;
    conflictMemo = null;
    readingConflict = false;
    memoComposition.reset();
    tagComposition.reset();
    await tick();
    // The dialog may have been closed or retargeted while tick was pending.
    if (get(memoEditor) !== editor) return;
    if (textareaEl) {
      textareaEl.focus();
      // Place caret at end
      const length = textareaEl.value.length;
      textareaEl.setSelectionRange(length, length);
    }
  });

  onDestroy(stopMemoEditorSubscription);
</script>

{#if $memoEditor}
  <!-- svelte-ignore a11y-click-events-have-key-events -->
  <!-- svelte-ignore a11y-no-noninteractive-element-interactions -->
  <div
    class="cell-dialog-backdrop"
    bind:this={backdropEl}
    role="dialog"
    aria-modal="true"
    aria-label={`Edit note for row ${$memoEditor.rowIndex + 1}`}
    on:click={handleMemoBackdropClick}
    tabindex="-1"
    on:keydown={handleMemoBackdropKey}
  >
    <div class="cell-dialog memo-dialog">
      <div class="cell-dialog-header">
        <h3>Note · row {$memoEditor.rowIndex + 1}</h3>
        <button type="button" class="ghost dialog-close" aria-label="Close note editor" title="Close note editor"
          on:click={closeMemoEditor} disabled={memoSaving}>
          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><path d="m6 6 12 12M18 6 6 18" /></svg>
        </button>
      </div>
      <label class="memo-editor-label">
        <span>Note</span>
        <textarea
          aria-label="Note"
          bind:this={textareaEl}
          value={textForTextarea(memoDraft)}
          on:beforeinput={event => memoText.beforeInput(event)}
          on:input={event => { memoDraft = memoText.edit(memoDraft, event.currentTarget); }}
          on:copy={event => copyTextareaText(memoDraft, event)}
          on:paste={pasteMemo}
          rows="8"
          placeholder="Add note"
          spellcheck="true"
          disabled={memoSaving}
          on:compositionstart={memoComposition.start}
          on:compositionend={memoComposition.end}
          on:keydown={(event) => {
            if (memoComposition.blocksShortcut(event)) return;
            if (event.key === 'Enter' && !event.shiftKey && !memoSaving && conflictMemo === null) {
              event.preventDefault();
              event.stopPropagation();
              saveMemo();
            }
          }}
        ></textarea>
      </label>
      <div class="memo-tags">
        <span class="memo-editor-caption">Tags</span>
        <div class="tag-chips">
          {#each tagList as tag}
            <span class="tag-chip">
              {tag}
              <button
                type="button"
                class="tag-chip-remove"
                aria-label={`Remove tag ${tag}`}
                on:click={(event) => removeTag(tag, event)}
                disabled={memoSaving}
              >
                ×
              </button>
            </span>
          {/each}
        </div>
        <input
          class="tag-input"
          bind:this={tagInputEl}
          bind:value={tagDraft}
          placeholder="Add tags (Enter to add)"
          aria-label="Add tags"
          title="Press Enter to add tags. Separate multiple tags with commas."
          disabled={memoSaving}
          on:compositionstart={tagComposition.start}
          on:compositionend={tagComposition.end}
          on:blur={addTags}
          on:keydown={(event) => {
            if (tagComposition.blocksShortcut(event)) return;
            if (event.key === 'Enter' || event.key === ',') {
              event.preventDefault();
              addTags();
            }
          }}
        />
      </div>
      <label class="bookmark-toggle">
        <input
          type="checkbox"
          bind:checked={bookmarkDraft}
          disabled={memoSaving}
        />
        <span>★ Bookmark</span>
      </label>
      {#if memoError}
        <p class="memo-error" role="alert">{memoError}</p>
      {/if}
      {#if conflictMemo !== null}
        <label class="memo-editor-label">
          <span>Saved note</span>
          <textarea bind:this={savedNoteEl} readonly rows="3" value={textForTextarea(conflictMemo)} placeholder="No saved note"
            on:copy={event => copyTextareaText(conflictMemo ?? '', event)}></textarea>
        </label>
      {/if}
      <div class="cell-dialog-actions note-actions dialog-actions">
        <button type="button" class="ghost" on:click={closeMemoEditor} disabled={memoSaving}>Cancel</button>
        {#if replacing}
          <button type="button" class="ghost" on:click={useSavedNote} disabled={memoSaving}>Use saved note</button>
        {/if}
        <button type="button" class="primary" on:click={saveMemo} disabled={memoSaving}>
          {readingConflict ? 'Checking…' : memoSaving ? 'Saving…' : replacing ? 'Replace saved note' : 'Save'}
        </button>
      </div>
    </div>
  </div>
{/if}

<style>
  .memo-editor-label textarea[readonly] { min-height: 5rem; }
  .note-actions { justify-content: flex-end; flex-wrap: wrap; }
</style>
