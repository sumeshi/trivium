import type { CachedRow, VirtualRow } from './state';

/** DOM slots are reused; logical row/column identities remain in their values. */
export interface RenderSlot<T> {
  slot: number;
  value: T;
}

/**
 * Retained items keep their DOM keys. Entering items reuse departing slots,
 * avoiding node construction during scrolling. Callers supply unique keys.
 * No values or keys outside the current window remain retained.
 */
export function recycleSlots<T, K>(
  values: readonly T[], keyOf: (value: T) => K, previous: readonly RenderSlot<T>[] = [],
): readonly RenderSlot<T>[] {
  const old = new Map(previous.map((entry) => [keyOf(entry.value), entry]));
  const keys = values.map(keyOf);
  const occupied = new Set<number>();
  for (const key of keys) {
    const retained = old.get(key);
    if (retained) occupied.add(retained.slot);
  }
  let available = 0;
  const next = values.map((value, index) => {
    const retained = old.get(keys[index]);
    if (retained) return retained.value === value ? retained : { slot: retained.slot, value };
    while (occupied.has(available)) available += 1;
    const slot = available++;
    occupied.add(slot);
    return { slot, value };
  });
  return next.length === previous.length && next.every((entry, index) => entry === previous[index])
    ? previous : next;
}

export function buildVirtualRows(
  start: number,
  end: number,
  cache: Map<number, CachedRow>,
  posMap: Map<number, number>,
  previous: VirtualRow[],
): VirtualRow[] {
  if (end <= start) {
    return previous.length ? [] : previous;
  }
  const previousStart = previous[0]?.position ?? start;
  let result: VirtualRow[] | undefined;
  // Backend result positions identify the original rows, including after sorting.
  for (let position = start; position < end; position += 1) {
    const rowIndex = posMap.get(position) ?? null;
    const row = rowIndex !== null ? cache.get(rowIndex) ?? null : null;
    const retained = previous[position - previousStart];
    const item = retained?.position === position && retained.row === row ? retained : { position, row };
    const index = position - start;
    if (!result && item !== previous[index]) result = previous.slice(0, index);
    result?.push(item);
  }
  return result ?? (previous.length === end - start ? previous : previous.slice(0, end - start));
}
