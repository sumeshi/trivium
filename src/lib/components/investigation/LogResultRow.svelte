<script lang="ts">
  import type { Readable } from 'svelte/store';
  import type { LogResult } from '../../analysis/logs';

  export let result: Readable<LogResult> | undefined;
  export let name: string;
  export let kind: 'matches' | 'events';
</script>

<tr>
  <slot input={$result?.input} />
  <td class="count {kind}">
    {#if $result?.error}
      <span role="alert" title={$result.error} aria-label={name + ': ' + $result.error}>Unavailable</span>
    {:else}
      {$result?.input?.expectedCount.toLocaleString() ?? (result ? '…' : '—')}
    {/if}
  </td>
  <slot name="action" input={$result?.input} />
</tr>
