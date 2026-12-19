<script lang="ts">
  import type { Readable } from 'svelte/store';
  import type { LogResult } from '../../analysis/logs';

  export let result: Readable<LogResult> | undefined;
  export let errorLabel = '';
  export let columns = 0;
</script>

<tr><slot input={$result?.input} error={$result?.error} /></tr>
{#if errorLabel && $result?.error}
  <tr><td colspan={columns}><span role="alert">{errorLabel}: {$result.error}</span></td></tr>
{/if}
