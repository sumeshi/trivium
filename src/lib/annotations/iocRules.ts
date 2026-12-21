import type { Backend, BulkAnnotateArgs, SaveIocsArgs } from "../backend";
import { exactMatch } from "../filters/conditionFilters.ts";
import { CELL_KINDS } from "../generated/engine.ts";
import type { CellKind, FlagSymbol, IocEntry } from "../types";
import { errorMessage } from "../errors.ts";
import { normalizeSearchText } from "../filters/searchScope.ts";

export class IocRuleSourceError extends Error {}

export function isIocRuleSourceError(error: unknown): boolean {
  return error instanceof IocRuleSourceError;
}

function isIocFlag(value: string): value is FlagSymbol {
  return value === "safe" || value === "suspicious" || value === "critical";
}

export function requireIocFlag(value: string, location = "IOC rule"): FlagSymbol {
  if (!isIocFlag(value)) {
    throw new Error(`${location}: invalid flag ${JSON.stringify(value)}. Choose Safe, Suspicious, or Critical.`);
  }
  return value;
}

/** Immediate input feedback only; the engine validates the canonical tokens. */
export function iocQueryError(query: string): string | null {
  const normalized = normalizeSearchText(query);
  if (!normalized) return "Enter a query first.";
  const parts = (normalized.match(/"[^"]*"|"[^"]*$|[^"\p{White_Space}|]+|\|+/gu) ?? [])
    .filter(part => !part.startsWith('"') || part.slice(1).replace(/"$/u, "").length > 0);
  let expectingTerm = true;
  for (let index = 0; index < parts.length; index += 1) {
    let part = parts[index];
    if (part.startsWith("|")) {
      if (expectingTerm) return "Enter a search term on each side of |.";
      expectingTerm = true;
      continue;
    }
    if (!part.startsWith('"')) {
      if (part.startsWith("-") && part.length > 1) part = part.slice(1);
      const colon = part.indexOf(":");
      if (colon >= 0) {
        part = part.slice(colon + 1);
        if (!part && parts[index + 1]?.startsWith('"')) {
          part = parts[++index].slice(1).replace(/"$/u, "");
        }
        if (!part) return "Enter search text after the column name.";
      }
    }
    expectingTerm = false;
  }
  return expectingTerm ? "Enter at least one search term and complete each |." : null;
}

export function requireIocQuery(value: string, location = "IOC rule"): string {
  const error = iocQueryError(value);
  if (error) throw new Error(`${location}: ${error}`);
  return normalizeSearchText(value);
}

const MAX_CELL_VALUE_BYTES = 64 * 1024;
const encoder = new TextEncoder();
export const IOC_CELL_TYPES = CELL_KINDS.filter(kind => kind !== "missing" && kind !== "null");

function matchesCellType(value: string, kind: CellKind): boolean {
  if (kind === "string") return true;
  if (kind === "bool") return value === "true" || value === "false";
  if (kind === "int" || kind === "float") {
    return /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/.test(value)
      && /[.eE]/.test(value) === (kind === "float");
  }
  if (value !== value.trim()) return false;
  try {
    const parsed: unknown = JSON.parse(value);
    return kind === "array" ? Array.isArray(parsed)
      : kind === "object" && parsed !== null && typeof parsed === "object" && !Array.isArray(parsed);
  } catch { return false; }
}

/** Saved cell rules use the same exact-value predicate as Filter in. */
export function prepareIocEntry(
  entry: IocEntry, ruleNumber = 1, columns?: ReadonlySet<string>,
): (IocEntry & { flag: FlagSymbol }) | null {
  const location = `IOC rule ${ruleNumber}`;
  const flag = requireIocFlag(entry.flag, location), tag = normalizeSearchText(entry.tag);
  const query = normalizeSearchText(entry.query);
  const pending = entry.pendingApply ? { pendingApply: true } : {};
  if (entry.cell) {
    if (query) throw new Error(`${location}: choose a query or a cell value, not both.`);
    const { column, value, kind } = entry.cell;
    if (kind !== undefined && !IOC_CELL_TYPES.some(type => type === kind)) {
      throw new Error(`${location}: invalid literal cell type.`);
    }
    if (typeof column !== "string" || !column.trim() || typeof value !== "string") {
      throw new Error(`${location}: choose a column and enter its exact value.`);
    }
    if (columns && !columns.has(column)) {
      throw new Error(`${location}: This column is unavailable in the current project.`);
    }
    if (encoder.encode(value).length > MAX_CELL_VALUE_BYTES) {
      throw new Error(`${location}: cell values must be at most 64 KiB.`);
    }
    if (kind && !matchesCellType(value, kind)) {
      throw new Error(`${location}: Value does not match type ${kind}. Change the value or type.`);
    }
    return { flag, tag, query: "", cell: { column, value, ...(kind ? { kind } : {}) }, ...pending };
  }
  if (!query) {
    if (tag) throw new Error(`${location}: Enter a query first.`);
    return null;
  }
  return { flag, tag, query: requireIocQuery(query, location), ...pending };
}

export function createCellIocEntry(column: string, value: string, kind?: CellKind): IocEntry {
  return prepareIocEntry({ flag: "critical", tag: "", query: "", cell: { column, value, kind } })!;
}

export function iocEntryError(entry: IocEntry, columns?: ReadonlySet<string>): string | null {
  try {
    return prepareIocEntry(entry, 1, columns) ? null : "Enter a query first.";
  } catch (error) { return error instanceof Error ? error.message.replace(/^IOC rule 1: /, "") : "Invalid IOC rule."; }
}

/** Editor updates replace the edited entry. Changing projects replaces the validator. */
export function createIocValidator(columns: ReadonlySet<string>) {
  const errors = new WeakMap<IocEntry, string | null>();
  return (entry: IocEntry) => {
    const previous = errors.get(entry);
    if (previous !== undefined) return previous;
    const error = iocEntryError(entry, columns);
    errors.set(entry, error);
    return error;
  };
}

/** IOC rules use the normal bulk preview/apply transaction, never a live overlay. */
export function iocBulkArgs(projectId: string, entry: IocEntry): BulkAnnotateArgs {
  const rule = prepareIocEntry(entry);
  if (!rule) throw new Error("Enter a query first.");
  return {
    projectId, target: "filtered", search: rule.query, searchColumns: [],
    condition: rule.cell ? exactMatch(rule.cell.column, rule.cell.value, rule.cell.kind) : null,
    flagFilter: "all", bookmarkedOnly: false, sortKey: null, sortDirection: "asc",
    flag: rule.flag,
    ...(rule.tag ? { add_tags: [rule.tag] } : {}),
  };
}

export interface ApplyIocRuleArgs extends SaveIocsArgs {
  index: number;
  saveDefinitions: boolean;
}

export type IocApplyProgress = (step: { kind: "definitions-saved" } | { kind: "annotations-saved"; updated: number }) => void;
export type IocApplyResult = { entries: IocEntry[]; updated: number } | { statusError: unknown; updated: number };

/** Runs inside the caller's annotation queue reservation. */
export async function persistAndApplyIocRule(
  api: Pick<Backend, "saveIocs" | "bulkApply">,
  { projectId, entries, expected, index, saveDefinitions }: ApplyIocRuleArgs,
  progress: IocApplyProgress,
): Promise<IocApplyResult> {
  const bulkArgs = iocBulkArgs(projectId, entries[index]);
  // An unchanged rule must still match the saved definitions before applying it.
  await api.saveIocs({ projectId, entries, expected });
  if (saveDefinitions) progress({ kind: "definitions-saved" });
  let result;
  try {
    result = await api.bulkApply(bulkArgs, () => true);
    if (!result) throw new Error("The rule application did not complete.");
  } catch (error) {
    throw new Error(`${saveDefinitions ? "Rules saved. " : ""}Apply failed: ${errorMessage(error)}`);
  }
  const { updated } = result;
  progress({ kind: "annotations-saved", updated });
  if (!entries[index].pendingApply) return { entries, updated };
  const completed = entries.map((rule, position) => {
    if (position !== index) return rule;
    const { pendingApply: _, ...definition } = rule;
    return definition;
  });
  try {
    await api.saveIocs({ projectId, entries: completed, expected: entries });
  } catch (error) {
    // An export can still read the committed annotations if only this setting failed.
    return { statusError: error, updated };
  }
  return { entries: completed, updated };
}
