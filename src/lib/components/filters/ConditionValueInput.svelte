<script lang="ts">
  import { quoteValue } from "../../ipcValues";
  import { CELL_KINDS } from "../../generated/engine";
  import { get } from "svelte/store";
  import { onDestroy } from "svelte";
  import type { Backend } from "../../backend";
  import { isUnixFormat } from "../../columns/dateTimeFormats";
  import type { ColumnKind } from "../../types";
  import type { EditorCondition } from "../../stores/condition";
  import { conditionValues, hasLiteralValues, isIncompleteTextCondition } from "../../stores/condition";
  import { valueListSummary } from "../../filters/appliedFilterSummary";
  import { conditionValueHelp, createConditionValueChecker, isOrderedCondition, needsConditionCheck } from "../../filters/conditionValueInput";
  import type { ConditionValueCheckState } from "../../filters/conditionValueInput";
  import { filterText } from "../../utils/textareaText";
  import { useWorkspace } from "../../workspace/context";
  const { backend, projectDetail, patchCondition } = useWorkspace();

  export let node: EditorCondition;
  let state: ConditionValueCheckState = { status: "idle" };
  let checkedKey = "";
  let checkedBackend: Backend | null = null;
  const checker = createConditionValueChecker({
    validate: (input) => {
      const service = get(backend);
      if (!service?.validateConditionValues) return Promise.reject(new Error("Format checking is unavailable."));
      return service.validateConditionValues(input);
    },
    publish: (next) => { state = next; },
  });
  onDestroy(() => checker.dispose());

  // Unix columns accept both numeric source values and timestamp bounds.
  $: kind = isUnixFormat($projectDetail?.project.meta.datetime_formats?.[node.column])
    ? "string" : ($projectDetail?.column_kinds?.[node.column] ?? "string") as ColumnKind;
  $: savedValues = node.sourceValues?.length === 1 ? undefined : node.sourceValues;
  $: help = conditionValueHelp(kind, node.op, hasLiteralValues(node) && !savedValues);
  $: savedSummary = savedValues && valueListSummary(savedValues);
  $: savedValuesHint = savedSummary ? `Saved list contains ${savedSummary}`
    : savedValues && `Saved values: ${quoteValue(savedValues)}`;
  $: ordered = isOrderedCondition(node.op);
  $: projectId = $projectDetail?.project.meta.id;
  $: {
    const input = { kind, op: node.op, values: node.sourceValues ?? conditionValues(node) };
    const key = needsConditionCheck(input) ? JSON.stringify([projectId, node.id, node.column, input]) : "";
    if ($backend && (key !== checkedKey || $backend !== checkedBackend)) {
      checkedKey = key;
      checkedBackend = $backend;
      checker.schedule(input);
    }
  }
  $: draft = isIncompleteTextCondition(node);
  $: invalid = state.status === "checked" && !state.result.valid;
  $: checkedValues = state.status === "checked" ? state.result.values : [];
  $: errors = checkedValues.flatMap((value, index) => value.error
    ? [`${checkedValues.length > 1 ? `Value ${index + 1}: ` : ""}${value.error}`] : []);
  $: validationHint = state.status === "checked" ? state.result.hint : null;
  $: statusHint = draft ? "Enter text to apply this rule."
    : state.status === "checking" ? "Checking format…"
      : state.status === "unavailable" ? "Format check unavailable." : null;
  $: inputHint = [savedValuesHint ? `${savedValuesHint}. Editing replaces this list.` : help.hint,
    validationHint && validationHint !== help.hint ? validationHint : null, statusHint]
    .filter(Boolean).join("\n");
  $: checkMessage = invalid ? errors.join(" ") || validationHint || "This value is not valid for the comparison." : "";

  type Literal = Pick<EditorCondition, "exact" | "sourceValues">;
  $: literal = hasLiteralValues(node) ? { sourceValues: node.sourceValues, exact: node.exact } : undefined;
  const setValue = (value: string, saved?: Literal) => patchCondition(node.id, { value, exact: false, ...saved });
</script>

<div class="condition-value-input">
  {#if node.op === "kind"}
    <select class="condition-value" aria-label="Source type" value={node.value} title={inputHint}
      on:change={event => setValue(event.currentTarget.value)}>
      {#if savedValues}<option value={node.value}>{savedSummary ?? savedValues.join(", ")}</option>{/if}
      {#each CELL_KINDS as type}<option value={type}>{type}</option>{/each}
    </select>
  {:else}
    <textarea
      class="condition-value"
      rows={/[\r\n]/.test(node.value) ? 3 : 1}
      inputmode={kind === "int" && ordered ? "numeric" : undefined}
      placeholder={help.placeholder}
      title={inputHint}
      use:filterText={{ value: node.value, metadata: literal, edit: setValue }}
      aria-label="Value"
      aria-describedby={`condition-help-${node.id} condition-check-${node.id}`}
      aria-invalid={invalid ? "true" : undefined}
      aria-busy={state.status === "checking" ? "true" : undefined}
      data-condition-id={node.id}
      autocomplete="off"
      autocapitalize="off"
      spellcheck="false"
    ></textarea>
  {/if}
  <span id={`condition-help-${node.id}`} class="value-help">{inputHint}</span>
  <div id={`condition-check-${node.id}`} class="value-check" class:invalid role="status" aria-live="polite"
    aria-atomic="true" title={checkMessage}>{checkMessage}</div>
</div>

<style>
  .condition-value-input { min-width: 0; display: flex; flex-direction: column; gap: 3px; }
  .value-help { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0,0,0,0); white-space: nowrap; }
  .value-check { margin: 0; font-size: 10px; line-height: 1.45; color: var(--muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .value-check:empty { display: none; }
  .value-check.invalid { color: var(--danger); }
</style>
