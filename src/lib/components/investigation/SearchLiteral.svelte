<script lang="ts">
  import type { LogLiteral } from '../../generated/engine';
  import { exactValueLabel } from '../../ipcValues';

  export let literal: LogLiteral;
  export let compact = false;
  $: label = typeof literal === 'string'
    ? exactValueLabel(literal, '""', undefined, { quoted: literal.startsWith('[') || literal.startsWith('{') })
    : literal.cell;
</script>

<strong class:compact title={label}>{label}</strong>

<style>
  strong { white-space: pre-wrap; overflow-wrap: anywhere; max-height: 12vh; overflow: auto; user-select: text; font-family: var(--font-mono); }
  strong.compact { margin-right: auto; max-width: 50%; white-space: pre; overflow: hidden; text-overflow: ellipsis; }
</style>
