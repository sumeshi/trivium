<script lang="ts">
  import PanelAction from './PanelAction.svelte';

  export let label: string;
  export let title: string | undefined = undefined;
  export let loading: boolean;
  export let disabled = false;
  export let reload: () => void;
</script>

<PanelAction icon="reload" {label} {title} {disabled} aria-disabled={loading || undefined}
  on:click={() => { if (!loading) reload(); }} />
