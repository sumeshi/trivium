<script lang="ts">
  import { createEventDispatcher, tick } from "svelte";
  import { datetimeAnalysisColumns, initialDatetimeColumn } from "../../analysis/analysisColumns";
  import { useWorkspace } from "../../workspace/context";
  const { activePeriod, columnLabels, projectDetail, removeNode } = useWorkspace();
  const dispatch = createEventDispatcher<{ submit: void }>();

  export let column: string | null = null;
  export let caption = "Column";
  export let label = "Datetime column";
  export let source: "timeline" | "time-analysis" | undefined = undefined;

  $: columns = $projectDetail?.columns ?? [];
  $: kinds = $projectDetail?.column_kinds ?? {};
  $: choices = datetimeAnalysisColumns(columns, kinds);
  $: projectId = $projectDetail?.project.meta.id ?? "";
  $: if (projectId && column !== "") {
    const saved = source && activePeriod(source)?.column;
    if (saved && columns.includes(saved)) column = saved;
    else if (column === null || !columns.includes(column)) column = initialDatetimeColumn(columns, kinds);
  }

  const selectColumn = async (next: string) => {
    const period = source && activePeriod(source);
    if (next && period && period.column !== next) {
      removeNode(period.id);
      // Publish the new scope before the panel requests the next column.
      dispatch("submit");
      await tick();
    }
    column = next;
  };
</script>

<label title={source ? "Changing columns clears the interval selected in this panel. Missing and unparseable values are counted and skipped. Source values stay unchanged." : "Missing and invalid timestamps are skipped."}>
  <span>{caption}</span>
  <select value={column} aria-label={label} on:change={event => selectColumn(event.currentTarget.value)}>
    <option value="">Choose a datetime column</option>
    {#if choices.inferred.length > 0}
      <optgroup label="Datetime columns">
        {#each choices.inferred as name}<option value={name}>{$columnLabels.get(name) ?? name}</option>{/each}
      </optgroup>
    {/if}
    {#if choices.other.length > 0}
      <optgroup label="Other columns — interpret as datetime">
        {#each choices.other as name}<option value={name}>{$columnLabels.get(name) ?? name}</option>{/each}
      </optgroup>
    {/if}
  </select>
</label>

<style>
  label { display: flex; align-items: center; gap: 8px; color: var(--muted); font-size: 11px; min-width: 0; }
  select { flex: 1; min-width: 0; max-width: 100%; }
</style>
