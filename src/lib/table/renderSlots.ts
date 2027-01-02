import type { CachedRow } from './state';

/** Each result position owns a DOM slot even while its page is loading. */
export type VirtualRow = { slot: number; position: number; row: CachedRow | null };

export function buildVirtualRows(
  start: number,
  end: number,
  cache: ReadonlyMap<number, CachedRow>,
  posMap: ReadonlyMap<number, number>,
  previous: VirtualRow[] = [],
): VirtualRow[] {
  if (end <= start) {
    return previous.length ? [] : previous;
  }
  const previousStart = previous[0]?.position ?? start;
  let result: VirtualRow[] | undefined;
  let occupied: Set<number> | undefined;
  let available = 0;
  function nextSlot() {
    // Reserve the overlap before reusing departing slots, even when scrolling up.
    if (!occupied) {
      occupied = new Set<number>();
      for (const item of previous) {
        if (item.position >= start && item.position < end) occupied.add(item.slot);
      }
    }
    while (occupied.has(available)) available += 1;
    return available++;
  }

  // Backend result positions identify the original rows, including after sorting.
  for (let position = start; position < end; position += 1) {
    const rowIndex = posMap.get(position) ?? null;
    const row = rowIndex !== null ? cache.get(rowIndex) ?? null : null;
    const retained = previous[position - previousStart];
    const item = retained && retained.row === row
      ? retained : { slot: retained?.slot ?? nextSlot(), position, row };
    const index = position - start;
    if (!result && item !== previous[index]) result = previous.slice(0, index);
    result?.push(item);
  }
  return result ?? (previous.length === end - start ? previous : previous.slice(0, end - start));
}
