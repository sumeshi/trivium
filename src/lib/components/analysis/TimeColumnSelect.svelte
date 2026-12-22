<script lang="ts">
  import { createEventDispatcher, tick } from "svelte";
  import { datetimeAnalysisColumns, initialDatetimeColumn } from "../../analysis/analysisColumns";
  import TimeColumnOptions from "./TimeColumnOptions.svelte";
  import { useWorkspace } from "../../workspace/context";
  const { activePeriod, conditionTree, columnLabels, projectDetail, removeNode } = useWorkspace();
  const dispatch = createEventDispatcher<{ submit: void }>();

  export let column: string | null = null;
  export let caption = "Column";
  export let label = "Datetime column";
  export let source: "timeline" | "time-analysis" | undefined = undefined;

  $: columns = $projectDetail?.columns ?? [];
  $: kinds = $projectDetail?.column_kinds ?? {};
  $: choices = datetimeAnalysisColumns(columns, kinds);
  $: projectId = $projectDetail?.project.meta.id ?? "";
  $: saved = source && activePeriod(source, $conditionTree)?.column;
  $: if (saved && columns.includes(saved)) column = saved;
  $: if (projectId && (column === null || (column && !columns.includes(column)))) {
    column = initialDatetimeColumn(columns, kinds);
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
    <TimeColumnOptions {choices} labels={$columnLabels} />
  </select>
</label>

<style>
  label { display: flex; align-items: center; gap: 8px; color: var(--muted); font-size: 11px; min-width: 0; }
  select { flex: 1; min-width: 0; max-width: 100%; }
</style>
