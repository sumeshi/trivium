import type { GroupTreeNode } from "./types";
import type { EditorCondition } from "./stores/condition";
import type * as Wire from "./generated/engine";

export const MAX_GROUP_LEVELS = 8;
export const GROUP_PAGE_SIZE = 100;
export type GroupGranularity = Wire.GroupGranularity;
export type GroupSortKey = "name" | "count";
export type GroupSortDirection = "asc" | "desc";
export interface GroupSelection {
  columns: string[];
  path: GroupTreeNode[];
}
export interface GroupFilterSnapshot {
  ids: string[];
  signature: string;
  path: string;
  selection: GroupSelection;
}
export type SavedGroupFilter = Pick<GroupFilterSnapshot, "ids" | "selection">;
/** Small tab controls and owned predicates only; never aggregate result trees. */
export interface GroupPanelSettings {
  open: boolean;
  columns: string[];
  granularities: Record<string, GroupGranularity>;
  timeColumn?: string;
  sortBy: GroupSortKey;
  sortDirection: GroupSortDirection;
}
export interface GroupPanelState extends GroupPanelSettings {
  filter: GroupFilterSnapshot | null;
}
export interface SavedGroupPanel extends GroupPanelSettings {
  filter: SavedGroupFilter | null;
}
export const GROUP_GRANULARITIES = [
  ["exact", "Exact"], ["year", "Year (UTC)"], ["month", "Month (UTC)"],
  ["day", "Day (UTC)"], ["hour", "Hour (UTC)"], ["minute", "Minute (UTC)"],
] as const satisfies readonly (readonly [GroupGranularity, string])[];

/** Only explicit per-column granularity choices apply. */
export function selectedGroupGranularities(
  columns: readonly string[], settings: Readonly<Record<string, GroupGranularity>>,
): GroupGranularity[] {
  return columns.map((column) => Object.hasOwn(settings, column) ? settings[column] : "exact");
}

export type GroupRow = {
  node: GroupTreeNode;
  depth: number;
  path: GroupTreeNode[];
  key: string;
};

// JSON cannot encode NaN/infinity: those keep their nonempty source labels.
export const isMissingGroup = (node: GroupTreeNode): boolean => node.value === null && node.label === "";

/** JSON tuple keys retain separators, types, null and empty string distinctly. */
export function groupPathKey(path: GroupTreeNode[]): string {
  return JSON.stringify(path.map((node) => [isMissingGroup(node), node.label]));
}

export function groupDisplayValue(node: GroupTreeNode): string {
  const missing = "(missing / null)", empty = "(empty string)";
  if (isMissingGroup(node)) return missing;
  if (node.label === "") return empty;
  const trimmed = node.label.trim();
  if (trimmed === missing || trimmed === empty || trimmed.startsWith('"')
    || trimmed !== node.label || / {2,}|[\x00-\x1f]/.test(node.label)) {
    return JSON.stringify(node.label);
  }
  return node.label;
}

/** Sort siblings before paging, retaining original values and path identities. */
export function sortGroupTree(
  nodes: readonly GroupTreeNode[], by: GroupSortKey, direction: GroupSortDirection,
): GroupTreeNode[] {
  const names = (left: GroupTreeNode, right: GroupTreeNode) =>
    (left.label < right.label ? -1 : left.label > right.label ? 1 : 0)
      || Number(isMissingGroup(left)) - Number(isMissingGroup(right));
  const sign = direction === "asc" ? 1 : -1;
  const compare = by === "count"
    ? (left: GroupTreeNode, right: GroupTreeNode) => sign * (left.count - right.count) || names(left, right)
    : (left: GroupTreeNode, right: GroupTreeNode) => sign * names(left, right);
  const visit = (siblings: readonly GroupTreeNode[]): GroupTreeNode[] => siblings
    .map(node => ({ ...node, children: visit(node.children) }))
    .sort(compare);
  return visit(nodes);
}

/** Walk only expanded branches, keeping at most one page of rendered rows. */
export function groupRowsPage(
  nodes: GroupTreeNode[],
  expanded: ReadonlySet<string>,
  requestedPage: number,
  pageSize = GROUP_PAGE_SIZE,
): { rows: GroupRow[]; total: number; page: number; pages: number } {
  const size = Math.max(1, Math.floor(pageSize));
  const requested = Math.max(0, Math.floor(requestedPage));
  const rows: GroupRow[] = [];
  let count = 0;
  let finalRows: GroupRow[] = [];
  const visit = (children: GroupTreeNode[], parents: GroupTreeNode[]) => {
    for (const node of children) {
      const path = [...parents, node];
      const key = groupPathKey(path);
      const row = { node, depth: parents.length, path, key };
      if (count >= requested * size && rows.length < size) rows.push(row);
      if (count % size === 0) finalRows = [];
      finalRows.push(row);
      count += 1;
      if (expanded.has(key)) visit(node.children, path);
    }
  };
  visit(nodes, []);
  const pages = Math.max(1, Math.ceil(count / size));
  const page = Math.min(requested, pages - 1);
  return { rows: page === requested ? rows : finalRows, total: count, page, pages };
}

/** Exact constraints for every selected level, retaining source text and bounds. */
export function groupPathConditions(
  columns: string[],
  path: GroupTreeNode[],
  createId: () => string = () => crypto.randomUUID(),
  legacyMissing = false,
): EditorCondition[] {
  const children: EditorCondition[] = [];
  path.forEach((node, index) => {
    const column = columns[index];
    if (!column) return;
    const condition = (op: EditorCondition["op"], value: string): EditorCondition => ({
      type: "condition", id: createId(), column, op, value, exact: true, negated: false,
    });
    if (node.range) {
      // Existing ordered comparisons reject blank source strings. Short-circuit
      // them before the exact nanosecond comparisons; null also stays excluded.
      children.push(condition("regex", "\\S"), condition("ge", node.range.start), condition("lt", node.range.end));
    } else if (isMissingGroup(node)) {
      if (legacyMissing) children.push(condition("ne", ""), condition("regex", "\\A\\z"));
      // Every present string, including an empty one, has a start.
      else children.push({ ...condition("regex", "\\A"), negated: true });
    } else {
      // The original text is exact even for integers beyond JS Number precision.
      children.push(condition("eq", node.label));
    }
  });
  return children;
}
