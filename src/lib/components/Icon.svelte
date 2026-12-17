<script lang="ts">
  import { iconPaths, type IconName } from './icons';

  export let name: IconName;
  export let size = 15;
  export let className = '';

  const widths: Partial<Record<IconName, number>> = { more: 3.2, edit: 1.7, tag: 1.7, dropFile: 1.4 };
  $: square = name === 'close' || name === 'previous' || name === 'next' || name === 'down';
</script>

<svg class={className} data-icon={name} width={size} height={size} viewBox="0 0 24 24" fill="none"
  stroke="currentColor" stroke-width={widths[name] ?? 1.8}
  stroke-linecap={square ? 'butt' : 'round'} stroke-linejoin={square ? 'miter' : 'round'} aria-hidden="true">
  <path d={iconPaths[name]} />
</svg>
