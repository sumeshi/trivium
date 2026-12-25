<script lang="ts">
  import Icon from "../Icon.svelte";
  import { useWorkspace } from "../../workspace/context";
  import { keepNavigationFocus } from "../../utils/keyboard";
  const { canGoBack, canGoForward, goBack, goForward } = useWorkspace();
  let controls: HTMLElement;
  $: if (!$canGoBack || !$canGoForward) void keepNavigationFocus(controls);
</script>

<div class="history-buttons" role="group" aria-label="Rule history" bind:this={controls} tabindex="-1">
  <button type="button" disabled={!$canGoBack} on:click={goBack} aria-label="Back" title="Previous rules (Alt+Left)">
    <Icon name="previous" size={14} />
  </button>
  <button type="button" disabled={!$canGoForward} on:click={goForward} aria-label="Forward" title="Next rules (Alt+Right)">
    <Icon name="next" size={14} />
  </button>
</div>

<style>
  .history-buttons { display: inline-flex; align-items: center; gap: 3px; padding-right: 9px; border-right: 1px solid var(--border); }
  button { display: inline-flex; align-items: center; justify-content: center; height: 27px; width: 27px; padding: 0; background: transparent; color: var(--muted); border: 1px solid var(--border); border-radius: 4px; }
  button:hover:not(:disabled) { color: var(--fg); background: var(--surface-weak); }
  button:focus-visible { outline: 1px solid var(--accent-border); outline-offset: 1px; }
  button:disabled { opacity: .4; }
</style>
