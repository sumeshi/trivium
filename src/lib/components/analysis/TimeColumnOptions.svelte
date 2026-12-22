<script lang="ts">
  import type { datetimeAnalysisColumns } from "../../analysis/analysisColumns";

  export let empty = "Choose a datetime column";
  export let showOther = true;
  export let choices: ReturnType<typeof datetimeAnalysisColumns>;
  export let labels: ReadonlyMap<string, string>;
</script>

<option value="">{empty}</option>
{#if choices.inferred.length > 0}
  <optgroup label="Datetime columns">
    {#each choices.inferred as name}<option value={name}>{labels.get(name) ?? name}</option>{/each}
  </optgroup>
{/if}
{#if showOther && choices.other.length > 0}
  <optgroup label="Other columns — interpret as datetime">
    {#each choices.other as name}<option value={name}>{labels.get(name) ?? name}</option>{/each}
  </optgroup>
{/if}
