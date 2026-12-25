import type { EditorGroup, EditorNode } from "../stores/condition";
import type { FlagFilterValue } from "../types";
import type { ColumnDisplayFormat } from "../analysis/dateDisplay";
import type { GroupFilterSnapshot, SavedGroupPanel } from "../analysis/grouping";
import { formatDefinitionKey } from "../patterns/formats.ts";

export interface HistoryEntry {
  condition: EditorGroup;
  offset: number;
  groupFilter?: GroupFilterSnapshot;
}

export interface History {
  entries: HistoryEntry[];
  index: number;
}

export interface SavedView {
  condition: EditorGroup;
  search: string;
  searchColumns: string[];
  flagFilter: FlagFilterValue;
  bookmarkedOnly: boolean;
  hiddenColumns: string[];
  /** Missing: first visible; empty: none; otherwise freeze through this display id. */
  frozenThrough?: string;
  sortKey: string | null;
  sortDirection: "asc" | "desc";
  /** Persisted widths keyed by data column id. Rebuilt when absent. */
  columnWidths: Record<string, number>;
  noteColumnWidth?: number;
  columnOrder?: string[];
  columnFormats?: Record<string, ColumnDisplayFormat>;
  groupPanel?: SavedGroupPanel;
  /** Result-relative row at the top of the viewport. */
  logicalRow: number;
}

const HISTORY_LIMIT = 50;

export function cloneTree(tree: EditorGroup): EditorGroup {
  return JSON.parse(JSON.stringify(tree)) as EditorGroup;
}

// Only coalesce typing within the same controls. A replacement or move changes their IDs or order.
function editShape(node: EditorNode): unknown {
  switch (node.type) {
    case "condition": return [node.id, node.column, node.op, node.negated];
    case "format": return [node.id, node.columns, formatDefinitionKey(node.format), node.equals !== undefined, node.negated];
    case "tag": return [node.id, node.tag, node.negated];
    case "group": return [node.id, node.kind, !!node.literalEmpty, node.children.map(editShape),
      node.snippets?.map(snippet => formatDefinitionKey(snippet.format)) ?? []];
  }
}

export function emptyHistory(condition: EditorGroup, offset: number): History {
  return { entries: [{ condition: cloneTree(condition), offset }], index: 0 };
}

/** A value edit keeps the current entry. A structural change pushes, and drops forward entries. */
export function pushApplied(
  history: History,
  condition: EditorGroup,
  previousOffset: number,
  nextOffset: number,
  groupFilter: GroupFilterSnapshot | null = null,
): History {
  const tree = cloneTree(condition);
  const provenance = groupFilter ? { groupFilter: structuredClone(groupFilter) } : {};
  const current = history.entries[history.index];
  if (current && JSON.stringify(editShape(current.condition)) === JSON.stringify(editShape(tree))) {
    const entries = history.entries.slice(0, history.index + 1);
    entries[history.index] = { condition: tree, offset: current.offset, ...provenance };
    return { entries, index: history.index };
  }
  const entries = history.entries.slice(0, history.index + 1);
  if (entries[history.index]) {
    entries[history.index] = { ...entries[history.index], offset: previousOffset };
  }
  entries.push({ condition: tree, offset: nextOffset, ...provenance });
  const overflow = entries.length - HISTORY_LIMIT;
  if (overflow > 0) {
    return { entries: entries.slice(overflow), index: entries.length - 1 - overflow };
  }
  return { entries, index: entries.length - 1 };
}

export function withOffset(history: History, offset: number): History {
  const current = history.entries[history.index];
  if (!current || current.offset === offset) {
    return history;
  }
  const entries = history.entries.slice();
  entries[history.index] = { ...current, offset };
  return { entries, index: history.index };
}

export function goBack(history: History): History | null {
  if (history.index <= 0) {
    return null;
  }
  return { entries: history.entries, index: history.index - 1 };
}

export function goForward(history: History): History | null {
  if (history.index >= history.entries.length - 1) {
    return null;
  }
  return { entries: history.entries, index: history.index + 1 };
}
