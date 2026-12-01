<script lang="ts">
  import ConditionBranch from "./ConditionBranch.svelte";
  import { useWorkspace } from "../../workspaceContext";
  const { projectDetail, conditionTree, groupRuleIds, makeGroupRulesEditable } = useWorkspace();

  $: columns = $projectDetail?.columns ?? [];
</script>

<div class="condition-editor">
  <p class="rules-help" title="AND requires every condition; OR accepts any condition. Blank text rules wait for a value.">Changes apply automatically: show rows matching these rules.</p>
  {#if $groupRuleIds.length}
    <div class="rules-actions managed-group-actions" aria-label="Rule tools">
      <span>From Groups</span>
      <button type="button" on:click={makeGroupRulesEditable} title="Keep this path as editable rules, independent of Groups">Make rule</button>
    </div>
  {/if}
  <ConditionBranch node={$conditionTree} {columns} isRoot />
</div>

<style>
  .condition-editor { gap: 7px; min-width: 0; }
  .rules-help { margin: 0; font-size: 10px; line-height: 1.45; color: var(--muted); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .rules-actions { display: flex; align-items: center; flex-wrap: wrap; gap: 5px; font-size: 11px; }
  .rules-actions span { color: var(--muted); }
  .rules-actions button { min-height: 25px; padding: 2px 6px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); font-size: 11px; }
  .rules-actions button:hover { border-color: var(--border-strong); background: var(--hover); }
  .rules-actions button:focus-visible { outline: 2px solid var(--accent-border); outline-offset: 1px; }
</style>
