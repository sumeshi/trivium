import type { GroupTreeNode } from "../types";
import type { EditorCondition } from "../stores/condition";
import type * as Wire from "../generated/engine";
import { literalRules } from "../filters/conditionFilters.ts";
import { exactValueLabel } from "../ipcValues.ts";

export { MAX_GROUP_LEVELS } from "../generated/engine.ts";
export const GROUP_PAGE_SIZE = 100;
export type GroupGranularity = Wire.GroupGranularity;
export type GroupSortKey = Wire.GroupSortKey;
export type GroupSortDirection = Wire.GroupSortDirection;
export type GroupSelection = Wire.GroupSelection;
export type SavedGroupFilter = Wire.SavedGroupFilter;
export type SavedGroupPanel = Wire.SavedGroupPanel;
export type GroupPanelSettings = Omit<SavedGroupPanel, "filter">;
export interface GroupFilterSnapshot extends SavedGroupFilter {
  signature: string;
  path: string;
}
export interface GroupPanelState extends GroupPanelSettings {
  filter: GroupFilterSnapshot | null;
}
export const GROUP_GRANULARITIES = [
  ["exact", "Exact"], ["year", "Year (UTC)"], ["month", "Month (UTC)"],
  ["day", "Day (UTC)"], ["hour", "Hour (UTC)"], ["minute", "Minute (UTC)"],
] as const satisfies readonly (readonly [GroupGranularity, string])[];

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

type VisibleGroup = { node: GroupTreeNode; parents: GroupTreeNode[] };

// JSON cannot encode NaN/infinity: those keep their nonempty source labels.
export const isMissingGroup = (node: GroupTreeNode): boolean => node.value === null && node.label === "";

export function groupDisplayValue(node: GroupTreeNode): string {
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

  return (expanded: ReadonlySet<GroupTreeNode>): VisibleGroup[] => {
    const visible: VisibleGroup[] = [];
    function visit(siblings: readonly GroupTreeNode[], parents: GroupTreeNode[]) {
      for (const node of ordered(siblings)) {
        visible.push({ node, parents });
        if (expanded.has(node)) visit(node.children, [...parents, node]);
      }
    }
    visit(nodes, []);
    return visible;
  };
}

export function groupRowsPage(visible: readonly VisibleGroup[], requestedPage: number) {
  const total = visible.length;
  const pages = Math.max(1, Math.ceil(total / GROUP_PAGE_SIZE));
  const page = Math.max(0, Math.min(requestedPage, pages - 1));
  const start = page * GROUP_PAGE_SIZE;
  const rows = visible.slice(start, start + GROUP_PAGE_SIZE).map(({ node, parents }) => ({
    node, depth: parents.length, path: [...parents, node],
  }));
  return { rows, total, page, pages };
}

/** Exact constraints for every selected level, retaining source text and bounds. */
export function groupPathConditions(
  columns: string[],
  path: GroupTreeNode[],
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
