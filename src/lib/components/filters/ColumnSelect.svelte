<script module lang="ts">
  import { writable } from "svelte/store";

  // Native menus can blur their select before closing. Collapse it when another select opens.
  const active = writable<symbol>();
</script>

<script lang="ts">
  import { columnOptions } from "../../columns/columnLabelFilter";
  import { FULL_COLUMN_LIMIT } from "../../columns/columnWindow";

  export let columns: readonly string[];
  export let labels: ReadonlyMap<string, string>;
  export let value: string;
  export let choose: (column: string) => void;

  const id = Symbol();
  const expand = () => active.set(id);
  $: expanded = $active === id;
  $: choices = columnOptions(columns, value, expanded || columns.length <= FULL_COLUMN_LIMIT);
</script>

<select {...$$restProps} {value} on:pointerdown={expand} on:focus={expand}
  on:change={event => choose(event.currentTarget.value)}>
  <slot />
  <slot name="options" {choices} {labels}>
    {#each choices as column}
      <option value={column}>{labels.get(column) ?? column}</option>
    {/each}
  </slot>
</select>
