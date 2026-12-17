<script lang="ts">
  import { temporaryHint } from '../analysis/logs';
</script>

<svg class="temporary-icon" aria-hidden="true" width="1em" height="1em" viewBox="0 0 24 24"
  fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
  <title>{temporaryHint}</title>
  <path d="M9 21H5a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h8l6 6v1M13 2v6h6" />
  <circle cx="17" cy="17" r="5.5" />
  <path d="M17 14v3l2 1" />
</svg>

<style>
  .temporary-icon { flex: none; color: var(--accent); }
</style>
