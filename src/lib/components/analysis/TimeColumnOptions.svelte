<script lang="ts">
  import type { datetimeAnalysisColumns } from "../../analysis/analysisColumns";
  import { columnOptions } from "../../columns/columnLabelFilter";

  export let empty = "Choose a datetime column";
  export let selected = "";
  export let expandOther = true;
  export let choices: ReturnType<typeof datetimeAnalysisColumns>;
  export let labels: ReadonlyMap<string, string>;

  $: other = columnOptions(choices.other, selected, expandOther);
</script>

<option value="">{empty}</option>
{#if choices.inferred.length > 0}
  <optgroup label="Datetime columns">
    {#each choices.inferred as name}<option value={name}>{labels.get(name) ?? name}</option>{/each}
  </optgroup>
{/if}
{#if other.length > 0}
  <optgroup label="Other columns — interpret as datetime">
    {#each other as name}<option value={name}>{labels.get(name) ?? name}</option>{/each}
  </optgroup>
{/if}
