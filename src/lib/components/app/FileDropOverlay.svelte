<script lang="ts">
  import Icon from '../Icon.svelte';
  import { DATA_FILE_TYPES } from '../../imports/fileDrop';
  import type { FileDropState } from '../../imports/fileDrop';
  export let state: FileDropState;
</script>

<div class="file-drop-overlay" role="status" aria-live="polite" aria-atomic="true">
  <div class="file-drop-target" class:unavailable={Boolean(state.blocked) || !state.supported}>
    <Icon name="dropFile" size={36} />
    <p class="file-drop-title">{state.blocked ?? (state.supported ? 'Drop files here' : state.nonUtf8 && !state.ignored ? 'Unsupported path' : 'Unsupported file type')}</p>
    <p>{DATA_FILE_TYPES}</p>
    {#if !state.blocked && state.supported}
      <p class="file-drop-hint">{state.supported} file{state.supported === 1 ? '' : 's'} ready to import</p>
      {#if state.ignored}<p class="file-drop-hint">{state.ignored} unsupported item{state.ignored === 1 ? '' : 's'} will be skipped</p>{/if}
      {#if state.nonUtf8}<p class="file-drop-hint">{state.nonUtf8} item{state.nonUtf8 === 1 ? ' has a path' : 's have paths'} that cannot be represented as UTF-8 and will be skipped</p>{/if}
    {/if}
  </div>
</div>

<style>
  .file-drop-overlay { position: fixed; inset: 0; z-index: 250; display: grid; place-items: center; padding: 20px; background: rgb(0 0 0 / 65%); color: #fff; pointer-events: none; }
  .file-drop-target { display: flex; flex-direction: column; align-items: center; gap: 10px; max-width: 440px; padding: 28px 36px; border: 2px dashed rgb(255 255 255 / 70%); border-radius: 10px; text-align: center; }
  .file-drop-target.unavailable { border-style: solid; }
  p { margin: 0; font-size: 13px; }
  .file-drop-title { font-size: 19px; font-weight: 600; line-height: 1.4; }
  .file-drop-hint { color: rgb(255 255 255 / 80%); font-size: 12px; }
</style>
