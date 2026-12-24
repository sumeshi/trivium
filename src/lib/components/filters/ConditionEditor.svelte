<script lang="ts">
  import { createEventDispatcher } from "svelte";
  import type { EditorNode } from "../../stores/condition";
  import PatternCatalogStatus from "../patterns/PatternCatalogStatus.svelte";
  import ConditionBranch from "./ConditionBranch.svelte";
  import { useWorkspace } from "../../workspace/context";
  const { projectDetail, conditionTree, groupRuleIds } = useWorkspace();
  const dispatch = createEventDispatcher<{ convertGroups: void }>();

  const usesPatterns = (node: EditorNode): boolean =>
    node.type === "format" || (node.type === "group" && node.children.some(usesPatterns));

  $: columns = $projectDetail?.columns ?? [];
</script>

<div class="condition-editor">
  {#if $groupRuleIds.length}
    <div class="rules-actions managed-group-actions" aria-label="Rule tools">
      <span>From Groups</span>
      <button type="button" on:click={() => dispatch('convertGroups')}
        title="Keep these filters as editable rules and clear the grouping levels">Convert to Rules</button>
    </div>
  {/if}
  <ConditionBranch node={$conditionTree} {columns} isRoot />
  {#if usesPatterns($conditionTree)}<PatternCatalogStatus />{/if}
</div>

<style>
  .condition-editor { gap: 7px; min-width: 0; }
  .rules-actions { display: flex; align-items: center; flex-wrap: wrap; gap: 5px; font-size: 11px; }
  .rules-actions span { color: var(--muted); }
  .rules-actions button { min-height: 25px; padding: 2px 6px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); font-size: 11px; }
  .rules-actions button:hover { border-color: var(--border-strong); background: var(--hover); }
  .rules-actions button:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
</style>
