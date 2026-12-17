import type { FlagFilterSelection, FlagFilterValue } from "../types";

/** Stable wire order; `none` selects unflagged rows. */
export const FLAG_FILTER_VALUES: readonly FlagFilterSelection[] = [
  "safe", "suspicious", "critical", "none",
];
const everyFlag = FLAG_FILTER_VALUES.join("|");

export function isUnrestrictedFlagFilter(value: string): boolean {
  return value === "all" || value === everyFlag;
}

export function parseFlagFilter(value: unknown): FlagFilterSelection[] | null {
  if (typeof value !== "string") return null;
  if (isUnrestrictedFlagFilter(value)) return [...FLAG_FILTER_VALUES];
  if (value === "empty") return [];
  const tokens = value.split("|");
  if (tokens.some((token) => !FLAG_FILTER_VALUES.includes(token as FlagFilterSelection))) {
    return null;
  }
  const selected = FLAG_FILTER_VALUES.filter((flag) => tokens.includes(flag));
  return selected.join("|") === value ? selected : null;
}

export function isFlagFilterValue(value: unknown): value is FlagFilterValue {
  return parseFlagFilter(value) !== null;
}

/** An unrestricted filter starts with no explicit choices. */
export function checkedFlags(value: FlagFilterValue): FlagFilterSelection[] {
  return value === "all" ? [] : parseFlagFilter(value) ?? [];
}

export function encodeFlagFilter(values: Iterable<FlagFilterSelection>): FlagFilterValue {
  const selected = new Set(values);
  const ordered = FLAG_FILTER_VALUES.filter((value) => selected.has(value));
  return ordered.length ? ordered.join("|") as FlagFilterValue : "all";
}

export function toggleFlagFilter(value: FlagFilterValue, flag: FlagFilterSelection): FlagFilterValue {
  const selected = new Set(checkedFlags(value));
  if (selected.has(flag)) selected.delete(flag);
  else selected.add(flag);
  return encodeFlagFilter(selected);
}
