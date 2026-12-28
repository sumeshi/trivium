<script lang="ts">
  import { createEventDispatcher } from 'svelte';
  import type { Cell } from '../../types';
  import { previewText } from '../../ipcValues';
  import { isDecodeFormat, type DecodeFormat } from '../../columns/decode';
  import { decodeLabels, formatColumnCell, type ColumnDisplayFormat } from '../../columns/columnDisplay';
  import { closeModal, modal } from '../../utils/dialogBackdrop';

  export let columnId: string;
  export let label: string;
  export let samples: Cell[];
  export let initialFormat: ColumnDisplayFormat | undefined;
  export let closing = false;

  const dispatch = createEventDispatcher<{ close: void; format: { columnId: string; format: DecodeFormat } }>();
  let dialog: HTMLDialogElement;
  let format: DecodeFormat = isDecodeFormat(initialFormat) ? initialFormat : 'base64';
  const dismiss = () => {
    closeModal(dialog);
    dispatch('close');
  };
  const apply = () => {
    closeModal(dialog);
    dispatch('format', { columnId, format });
  };

  // Mixed logs may have only one encoded value in the viewport.
  $: preview = samples.map(cell => ({ cell, display: formatColumnCell(cell, format) }))
    .sort((a, b) => Number(!!b.display.decoded) - Number(!!a.display.decoded)).slice(0, 6);
</script>

<dialog class="column-format-dialog decode-dialog" bind:this={dialog} aria-labelledby="decode-title" use:modal={{ closing, dismiss }}>
  <form on:submit|preventDefault={apply}>
    <header>
      <h2 id="decode-title">Decode values</h2>
      <p class="column-name">{label}</p>
    </header>
    <label>
      Encoding
      <select bind:value={format}>
        {#each Object.entries(decodeLabels) as [value, name]}
          <option {value}>{name}</option>
        {/each}
      </select>
    </label>
    {#if samples.length}
      <table aria-label="Preview">
        <thead><tr><th scope="col">Source value</th><th scope="col">Displayed value</th></tr></thead>
        <tbody>
          {#each preview as { cell, display }}
            <tr>
              <td><code>{previewText(cell)}</code></td>
              <td><code>{display.text}</code></td>
            </tr>
          {/each}
        </tbody>
      </table>
    {:else}
      <p>No values to preview in the visible rows.</p>
    {/if}
    <p>Search, filters, copy and export use the original values.</p>
    <div class="dialog-actions">
      <button type="button" class="ghost" on:click={dismiss}>Cancel</button>
      <button type="submit" class="primary">Apply</button>
    </div>
  </form>
</dialog>
