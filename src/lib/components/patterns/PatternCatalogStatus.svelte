<script lang="ts">
  import { formatCatalogError, formatCatalogWarnings } from '../../patterns/patternCatalog';
</script>

{#if $formatCatalogError}
  <p class="error" role="alert">{$formatCatalogError}</p>
{:else if $formatCatalogWarnings.length}
  <p class="warning" role="status" title={$formatCatalogWarnings.join('\n')}>
    {$formatCatalogWarnings[0]}{#if $formatCatalogWarnings.length > 1} (+{$formatCatalogWarnings.length - 1} more){/if}
  </p>
{/if}

<style>
  p { margin: 0; min-width: 0; flex-shrink: 0; font-size: 11px; }
  .error { color: var(--danger); white-space: pre-wrap; overflow-wrap: anywhere; }
  .warning { color: var(--warning); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
</style>
