<script lang="ts">
  import { get } from "svelte/store";
  import { onDestroy } from "svelte";
  import type { Backend } from "../../backend";
  import type { ColumnKind } from "../../types";
  import type { EditorCondition } from "../../stores/condition";
  import { conditionValues, isIncompleteTextCondition } from "../../stores/condition";
  import { conditionValueForEditor, conditionValueHelp, createConditionValueChecker, editedConditionValue,
    isOrderedCondition, replaceConditionValueRange, utcPickerValue } from "../../conditionValueInput";
  import type { ConditionValueCheckState } from "../../conditionValueInput";
  import { formats } from "../../patternCatalog";
  import { useWorkspace } from "../../workspaceContext";
  const { backend, projectDetail, patchCondition, setConditionFormat } = useWorkspace();

  export let node: EditorCondition;
  let state: ConditionValueCheckState | null = null;
  let checkedKey = "";
  let checkedBackend: Backend | null = null;
  let pickedDate = "";
  let pickedTime = "";
  let pickerOpen = false;
  let inputEl: HTMLTextAreaElement;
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
  $: pickerValue = utcPickerValue(pickedDate, pickedTime);

  const setValue = (value: string) => patchCondition(node.id, { value, exact: false });
  const pasteValue = (event: ClipboardEvent & { currentTarget: HTMLTextAreaElement }) => {
    const pasted = event.clipboardData?.getData("text/plain");
    if (!pasted || (!pasted.includes("\r") && !node.value.includes("\r"))) return;
    event.preventDefault();
    const { selectionStart, selectionEnd } = event.currentTarget;
    event.currentTarget.setRangeText(conditionValueForEditor(pasted), selectionStart, selectionEnd, "end");
    setValue(replaceConditionValueRange(node.value, selectionStart, selectionEnd, pasted));
  };
  const choosePattern = (id: string) => {
    const entry = get(formats).find(item => item.definition.id === id);
    if (entry) setConditionFormat(node.id, entry.definition);
  };
  const insertPicker = () => {
    if (!pickerValue) return;
    setValue(pickerValue);
    pickerOpen = false;
    inputEl?.focus();
  };
</script>

<div class="condition-value-input">
  <div class="value-controls">
    <textarea
      class="condition-value"
      bind:this={inputEl}
      rows={/[\r\n]/.test(node.value) ? 3 : 1}
      inputmode={kind === "int" && ordered ? "numeric" : undefined}
      value={conditionValueForEditor(node.value)}
      placeholder={help.placeholder}
      title={inputHint}
      on:input={(event) => setValue(editedConditionValue(node.value, event.currentTarget.value, event.currentTarget.selectionStart))}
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
    <select class="value-pattern" aria-label="Choose value pattern" title="Use a pattern for this column" value=""
      on:change={(event) => { choosePattern(event.currentTarget.value); event.currentTarget.value = ''; }}>
      <option value="" disabled>Pattern</option>
      {#each $formats as entry (entry.definition.id)}<option value={entry.definition.id}>{entry.definition.name}</option>{/each}
    </select>
    {#if kind === "datetime" && ordered}
      <button type="button" class="date-assist" aria-label="Choose UTC date and time" title="Choose a date and time in UTC"
        aria-controls={`condition-picker-${node.id}`} aria-expanded={pickerOpen} on:click={() => { pickerOpen = !pickerOpen; }}>
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true"><rect x="3" y="5" width="18" height="16" rx="2" /><path d="M16 3v4M8 3v4M3 11h18m-12 4h2m3 0h2" /></svg>
      </button>
    {/if}
  </div>
  <span id={`condition-help-${node.id}`} class="value-help">{inputHint}</span>
  <div id={`condition-check-${node.id}`} class="value-check" class:invalid role="status" aria-live="polite"
    aria-atomic="true" title={checkMessage}>{checkMessage}</div>
  {#if pickerOpen && kind === "datetime" && ordered}
    <div id={`condition-picker-${node.id}`} class="date-picker" role="group" aria-label="UTC date and time helper">
      <label>UTC date<input type="date" bind:value={pickedDate} aria-label="UTC date" /></label>
      <label>UTC time<input type="time" step="1" bind:value={pickedTime} aria-label="UTC time" /></label>
      <button type="button" class="insert-date" disabled={!pickerValue} on:click={insertPicker}
        title="Insert the chosen date and time as UTC (Z). Edit the text for fractional seconds or another timezone.">Insert UTC</button>
    </div>
  {/if}
</div>

<style>
  .condition-value-input { min-width: 0; display: flex; flex-direction: column; gap: 3px; }
  .value-controls { display: flex; gap: 3px; align-items: flex-start; min-width: 0; }
  .condition-value { flex: 1; min-width: 0; width: 100%; min-height: 27px; max-height: 160px; padding: 4px 6px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); font: inherit; font-size: 11px; line-height: 17px; resize: vertical; white-space: pre; }
  .condition-value[aria-invalid="true"] { border-color: var(--danger); }
  .value-pattern { flex: 0 0 82px; min-width: 0; width: 82px; height: 27px; padding: 0 3px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--muted); font-size: 11px; }
  .value-help { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0,0,0,0); white-space: nowrap; }
  .value-check { margin: 0; font-size: 10px; line-height: 1.45; color: var(--muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .value-check:empty { display: none; }
  .value-check.invalid { color: var(--danger); }
  .date-assist { display: inline-flex; align-items: center; justify-content: center; flex: 0 0 27px; height: 27px; padding: 0; border: 1px solid var(--border); border-radius: 4px; color: var(--muted); background: var(--surface); }
  .date-assist:hover { color: var(--fg); border-color: var(--border-strong); }
  input:focus-visible, textarea:focus-visible, button:focus-visible { outline: 1px solid var(--accent-border); outline-offset: 1px; }
  .date-picker { display: flex; flex-wrap: wrap; align-items: end; gap: 5px; padding: 6px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface-weak); }
  .date-picker label { flex: 1; min-width: 110px; display: flex; flex-direction: column; gap: 2px; color: var(--muted); font-size: 10px; }
  .date-picker input { min-width: 0; width: 100%; height: 27px; padding: 0 4px; font-size: 11px; color: var(--fg); background: var(--surface); border: 1px solid var(--border); border-radius: 4px; }
  .insert-date { height: 27px; padding: 0 6px; border: 1px solid var(--accent-border); border-radius: 4px; background: var(--accent-soft); color: var(--fg); font-size: 10px; }
  .insert-date:disabled { opacity: .5; }
</style>
