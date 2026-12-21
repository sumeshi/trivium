<script lang="ts">
  import { CELL_KINDS } from "../../generated/engine";
  import { get } from "svelte/store";
  import { onDestroy } from "svelte";
  import type { Backend } from "../../backend";
  import type { ColumnKind } from "../../types";
  import type { EditorCondition } from "../../stores/condition";
  import { conditionValues, isIncompleteTextCondition } from "../../stores/condition";
  import { conditionValueHelp, createConditionValueChecker, isOrderedCondition } from "../../filters/conditionValueInput";
  import type { ConditionValueCheckState } from "../../filters/conditionValueInput";
  import { copyTextareaText, createTextareaTextEditor, pastedTextareaText, textForTextarea } from "../../utils/textareaText";
  import { useWorkspace } from "../../workspace/context";
  const { backend, projectDetail, patchCondition } = useWorkspace();
  const conditionText = createTextareaTextEditor();

  export let node: EditorCondition;
  let state: ConditionValueCheckState | null = null;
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

  $: kind = ($projectDetail?.column_kinds?.[node.column] ?? "string") as ColumnKind;
  $: help = conditionValueHelp(kind, node.op, node.exact);
  $: savedValues = node.sourceValues !== undefined && node.sourceValues.length !== 1;
  $: savedValuesHint = savedValues
    ? `Saved values: ${JSON.stringify(node.sourceValues)}. Editing replaces this list.` : undefined;
  $: ordered = isOrderedCondition(node.op);
  $: key = JSON.stringify([$projectDetail?.project.meta.id, node.id, node.column, kind, node.op, node.value, node.exact, node.sourceValues]);
  $: if ($backend && (key !== checkedKey || $backend !== checkedBackend)) {
    checkedKey = key;
    checkedBackend = $backend;
    checker.schedule({ kind, op: node.op, values: conditionValues(node) });
  }
  $: draft = isIncompleteTextCondition(node);
  $: invalid = state?.status === "checked" && !state.result.valid;
  $: checkedValues = state?.status === "checked" ? state.result.values : [];
  $: errors = checkedValues.flatMap((value, index) => value.error
    ? [`${checkedValues.length > 1 ? `Value ${index + 1}: ` : ""}${value.error}`] : []);
  $: validationHint = state?.status === "checked" ? state.result.hint : null;
  $: statusHint = draft ? "Enter text to apply this rule."
    : state?.status === "checking" ? "Checking format…"
      : state?.status === "unavailable" ? "Format check unavailable." : null;
  $: inputHint = [savedValuesHint ?? help.hint, validationHint && validationHint !== help.hint ? validationHint : null, statusHint]
    .filter(Boolean).join("\n");
  $: checkMessage = invalid ? errors.join(" ") || validationHint || "This value is not valid for the comparison." : "";

  const setValue = (value: string) => patchCondition(node.id, { value, exact: false });
  const pasteValue = (event: ClipboardEvent & { currentTarget: HTMLTextAreaElement }) => {
    const pasted = pastedTextareaText(node.value, event);
    if (pasted !== undefined) setValue(pasted);
  };
</script>

<div class="condition-value-input">
  {#if node.op === "kind"}
    <select class="condition-value" aria-label="Source type" value={node.value} title={inputHint}
      on:change={event => setValue(event.currentTarget.value)}>
      {#if savedValues}<option value={node.value}>{node.sourceValues?.join(", ")}</option>{/if}
      {#each CELL_KINDS as type}<option value={type}>{type}</option>{/each}
    </select>
  {:else}
    <textarea
      class="condition-value"
      rows={/[\r\n]/.test(node.value) ? 3 : 1}
      inputmode={kind === "int" && ordered ? "numeric" : undefined}
      value={textForTextarea(node.value)}
      placeholder={help.placeholder}
      title={inputHint}
      on:beforeinput={conditionText.beforeInput}
      on:input={event => setValue(conditionText.edit(node.value, event.currentTarget))}
      on:copy={event => copyTextareaText(node.value, event)}
      on:paste={pasteValue}
      aria-label="Value"
      aria-describedby={`condition-help-${node.id} condition-check-${node.id}`}
      aria-invalid={invalid ? "true" : undefined}
      aria-busy={state?.status === "checking" ? "true" : undefined}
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
  .condition-value { min-width: 0; width: 100%; min-height: 27px; max-height: 160px; padding: 4px 6px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); font: inherit; font-size: 11px; line-height: 17px; white-space: pre; }
  .condition-value[aria-invalid="true"] { border-color: var(--danger); }
  .value-help { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0,0,0,0); white-space: nowrap; }
  .value-check { margin: 0; font-size: 10px; line-height: 1.45; color: var(--muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .value-check:empty { display: none; }
  .value-check.invalid { color: var(--danger); }
  textarea.condition-value { resize: vertical; }
  .condition-value:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
</style>
