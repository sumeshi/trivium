import type { GroupTreeNode } from "../types";
import type { EditorCondition } from "../stores/condition";
import type * as Wire from "../generated/engine";
import { MAX_GROUP_LEVELS } from "../generated/engine.ts";
import { literalRules } from "../filters/conditionFilters.ts";
import { exactValueLabel } from "../ipcValues.ts";

export { MAX_GROUP_LEVELS };
export const GROUP_PAGE_SIZE = 100;
export type GroupGranularity = Wire.GroupGranularity;
export type GroupSortKey = Wire.GroupSortKey;
export type GroupSortDirection = Wire.GroupSortDirection;
export type GroupSelection = Wire.GroupSelection;
export type SavedGroupFilter = Wire.SavedGroupFilter;
export type SavedGroupPanel = Wire.SavedGroupPanel;
export type GroupPanelSettings = Omit<SavedGroupPanel, "filter">;

/** Keep only the selected labels and constraints, never result branches or observations. */
export function copyGroupSelection(columns: string[], path: Wire.SavedGroupNode[]): GroupSelection {
  return {
    columns: columns.slice(0, path.length),
    path: path.map(({ label, valueKind, quoted, range }) => ({
      label,
      ...(valueKind && { valueKind }),
      ...(quoted && { quoted }),
      ...(range && { range: { ...range } }),
    })),
  };
}

export function cloneGroupFilter({ ids, selection }: SavedGroupFilter): SavedGroupFilter {
  return { ids: [...ids], selection: copyGroupSelection(selection.columns, selection.path) };
}

export const GROUP_GRANULARITIES = [
  ["exact", "Exact"], ["year", "Year (UTC)"], ["month", "Month (UTC)"],
  ["day", "Day (UTC)"], ["hour", "Hour (UTC)"], ["minute", "Minute (UTC)"],
] as const satisfies readonly (readonly [GroupGranularity, string])[];

export const groupLevelsFull = (levels: readonly string[]) => levels.length >= MAX_GROUP_LEVELS;

export function addGroupColumn(columns: readonly string[], levels: string[], column: string) {
  if (!columns.includes(column)) return;
  if (levels.includes(column) || groupLevelsFull(levels)) return levels;
  return [...levels, column];
}

export function pruneGroupGranularities(
  columns: readonly string[], settings: Readonly<Record<string, GroupGranularity>>,
): Record<string, GroupGranularity> {
  return Object.fromEntries(columns.filter(column => Object.hasOwn(settings, column))
    .map(column => [column, settings[column]]));
}

/** Only explicit per-column granularity choices apply. */
export function selectedGroupGranularities(
  columns: readonly string[], settings: Readonly<Record<string, GroupGranularity>>,
): GroupGranularity[] {
  return columns.map((column) => Object.hasOwn(settings, column) ? settings[column] : "exact");
}

export const isMissingGroup = (node: Wire.SavedGroupNode): boolean => node.valueKind === "null";

export function groupDisplayValue(node: Wire.SavedGroupNode): string {
  const missing = "(missing / null)";
  if (isMissingGroup(node)) return missing;
  return exactValueLabel(node.label, "(empty string)", missing, node);
}

/** Sibling arrays are stable for one result. Sort each branch when first revealed. */
export function createGroupOrder(nodes: readonly GroupTreeNode[], by: GroupSortKey, direction: GroupSortDirection) {
  const compareText = (a: string, b: string) => a < b ? -1 : a > b ? 1 : 0;
  const names = (left: GroupTreeNode, right: GroupTreeNode) =>
    compareText(left.label, right.label)
      || Number(isMissingGroup(left)) - Number(isMissingGroup(right))
      || compareText(left.valueKind ?? "", right.valueKind ?? "");
  const sign = direction === "asc" ? 1 : -1;
  const compare = by === "count"
    ? (left: GroupTreeNode, right: GroupTreeNode) => sign * (left.count - right.count) || names(left, right)
    : (left: GroupTreeNode, right: GroupTreeNode) => sign * names(left, right);
  const sorted = new Map<readonly GroupTreeNode[], GroupTreeNode[]>();
  function ordered(siblings: readonly GroupTreeNode[]) {
    if (siblings.length < 2) return siblings;
    let result = sorted.get(siblings);
    if (!result) {
      result = [...siblings].sort(compare);
      sorted.set(siblings, result);
    }
    return result;
  }

  return (expanded: ReadonlySet<GroupTreeNode>) => {
    let total = 0;
    const runs: GroupRun[] = [];
    // An expanded branch interrupts a contiguous run of sorted siblings.
    function visit(siblings: readonly GroupTreeNode[], parents: GroupTreeNode[]) {
      const nodes = ordered(siblings);
      let from = 0;
      function append(end: number) {
        if (end > from) runs.push({ nodes, parents, from, start: total });
        total += end - from;
        from = end;
      }
      if (expanded.size) {
        for (let i = 0; i < nodes.length; i++) {
          const node = nodes[i];
          if (!expanded.has(node) || !node.children.length) continue;
          append(i + 1);
          visit(node.children, [...parents, node]);
        }
      }
      append(nodes.length);
    }
    visit(nodes, []);
    return { total, runs };
  };
}

type GroupRun = {
  nodes: readonly GroupTreeNode[];
  parents: GroupTreeNode[];
  from: number;
  start: number;
};

export function groupRowsPage({ total, runs }: { total: number; runs: GroupRun[] }, requestedPage: number) {
  const pages = Math.max(1, Math.ceil(total / GROUP_PAGE_SIZE));
  const page = Math.max(0, Math.min(requestedPage, pages - 1));
  const start = page * GROUP_PAGE_SIZE;
  const end = start + GROUP_PAGE_SIZE;
  const rows = [];
  for (let i = 0; i < runs.length && runs[i].start < end; i++) {
    const run = runs[i];
    const stop = Math.min(end, runs[i + 1]?.start ?? total);
    for (let pos = Math.max(start, run.start); pos < stop; pos++) {
      const node = run.nodes[run.from + pos - run.start];
      rows.push({ node, depth: run.parents.length, path: [...run.parents, node] });
    }
  }
  return { rows, total, page, pages };
}

/** Exact constraints for every selected level, retaining source text and bounds. */
export function groupPathConditions(
  columns: string[],
  path: Wire.SavedGroupNode[],
  createId: () => string = () => crypto.randomUUID(),
): EditorCondition[] {
  const children: EditorCondition[] = [];
  path.forEach((node, index) => {
    const column = columns[index];
    if (!column) return;
    const condition = (op: EditorCondition["op"], value: string): EditorCondition => ({
      type: "condition", id: createId(), column, op, value, exact: true, negated: false,
    });
    if (node.range) {
      children.push(condition("ge", node.range.start), condition("lt", node.range.end));
    } else if (isMissingGroup(node)) {
      const sourceValues = ["missing", "null"];
      children.push({ ...condition("kind", sourceValues.join(",")), sourceValues });
    } else {
      // The original text is exact even for integers beyond JS Number precision.
      children.push(...literalRules(column, node.label, "eq", node.valueKind, createId));
    }
  });
  return children;
}
