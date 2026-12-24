<script lang="ts">
  import { createEventDispatcher, onDestroy } from 'svelte';
  import type { Backend } from '../../backend';
  import { errorMessage } from '../../errors';
  import { dismissOnBackdrop } from '../../utils/dialogBackdrop';
  import PanelHeader from '../PanelHeader.svelte';

  export let backend: Backend;
  export let projectId: string;
  export let description: string | null;
  export let closing = false;

  const dispatch = createEventDispatcher<{
    descriptionSaved: { projectId: string; description: string | null };
    close: void;
  }>();
  const original = description;
  let draft = original ?? '';
  let dialog: HTMLDialogElement;
  let field: HTMLTextAreaElement;
  let saving = false;
  let error = '';

  export function hasChanges() { return !saving && draft !== (original ?? ''); }
  export function focusDraft() { field.focus(); }

  $: if (dialog) {
    if (closing && dialog.open) dialog.close();
    if (!closing && !dialog.open) {
      dialog.showModal();
      field.focus();
    }
  }
  onDestroy(() => dialog?.close());

  function cancel() {
    if (!saving) dispatch('close');
  }

  async function save() {
    if (saving || closing || !hasChanges()) return;
    saving = true;
    error = '';
    const value = draft || null;
    try {
      await backend.saveProjectDescription(projectId, original, value);
      dispatch('descriptionSaved', { projectId, description: value });
      dispatch('close');
    } catch (reason) {
      error = errorMessage(reason, 'Could not save the description.');
      saving = false;
      focusDraft();
    }
  }
</script>

<!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
<dialog bind:this={dialog} aria-labelledby="description-title" use:dismissOnBackdrop={cancel}
  on:cancel|preventDefault={cancel} on:keydown|stopPropagation>
  <form aria-busy={saving} on:submit|preventDefault={save}>
    <PanelHeader id="description-title" title="Edit description" disabled={saving} on:click={cancel} />
    <textarea bind:this={field} bind:value={draft} aria-label="Description" rows="4" readonly={saving}></textarea>
    {#if error}<p role="alert">{error}</p>{/if}
    <div class="dialog-actions">
      <button type="button" class="ghost" disabled={saving} on:click={cancel}>Cancel</button>
      <button type="submit" class="primary" disabled={saving || draft === (original ?? '')}>Save</button>
    </div>
  </form>
</dialog>

<style>
  dialog { width: min(420px, calc(100vw - 32px)); }
  form { display: grid; gap: 12px; }
  textarea { min-width: 0; padding: 8px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface-weak); color: var(--fg); font-size: 13px; }
  textarea:focus-visible { outline: var(--focus-ring); }
  p { font-size: 12px; color: var(--danger); overflow-wrap: anywhere; }
  .dialog-actions { display: flex; justify-content: flex-end; gap: 6px; }
</style>
