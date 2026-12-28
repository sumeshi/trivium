import type { EditorGroup, EditorNode } from "../stores/condition";
import type { ViewState } from "../types";
import type { ColumnDisplayFormat } from "../columns/columnDisplay";
import { cloneGroupFilter, type SavedGroupFilter } from "../analysis/grouping.ts";
import { cloneFormat, sameFormatDefinition } from "../patterns/formats.ts";

export interface HistoryEntry {
  readonly condition: EditorGroup;
  readonly offset: number;
  readonly groupFilter?: SavedGroupFilter;
}

export interface History {
  readonly entries: readonly HistoryEntry[];
  readonly index: number;
}

export interface SavedView extends Omit<ViewState, "condition" | "columnFormats"> {
  condition: EditorGroup;
  columnFormats?: Record<string, ColumnDisplayFormat>;
}

const HISTORY_LIMIT = 50;

// Only history entries share unchanged lists. The editor always gets its own copy.
function snapshotList(values: string[], previous?: string[]): string[] {
  if (previous?.length !== values.length) return [...values];
  for (let i = 0; i < values.length; i++) {
    if (values[i] !== previous[i]) return [...values];
  }
  return previous;
}

export function cloneTree(tree: EditorGroup, previous?: EditorGroup): EditorGroup {
  const children = tree.children.map((node, index) => {
    const prior = previous?.children[index];
    if (node.type === "group") return cloneTree(node, prior?.type === "group" ? prior : undefined);
    if (node.type === "format") {
      const columns = snapshotList(node.columns, prior?.type === "format" ? prior.columns : undefined);
      return { ...node, columns, format: cloneFormat(node.format) };
    }
    if (node.type === "condition" && node.sourceValues) {
      const sourceValues = snapshotList(node.sourceValues, prior?.type === "condition" ? prior.sourceValues : undefined);
      return { ...node, sourceValues };
    }
    return { ...node };
  });
  const copy = { ...tree, children };
  if (tree.period) copy.period = { ...tree.period };
  if (tree.snippets) copy.snippets = tree.snippets.map(({ id, format }) => ({ id, format: cloneFormat(format) }));
  return copy;
}

// Only coalesce typing within the same controls. A replacement or move changes their IDs or order.
function sameControls(node: EditorNode, prior: EditorNode): boolean {
  if (node.id !== prior.id) return false;
  switch (node.type) {
    case "condition": return prior.type === "condition" && node.column === prior.column
      && node.op === prior.op && node.negated === prior.negated;
    case "format": return prior.type === "format" && node.columns === prior.columns && node.negated === prior.negated
      && (node.equals === undefined) === (prior.equals === undefined)
      && sameFormatDefinition(node.format, prior.format);
    case "tag": return prior.type === "tag" && node.tag === prior.tag && node.negated === prior.negated;
    case "group": {
      if (prior.type !== "group") return false;
      const snippets = node.snippets ?? [];
      const previous = prior.snippets ?? [];
      return node.kind === prior.kind && !!node.literalEmpty === !!prior.literalEmpty
        && node.children.length === prior.children.length
        && node.children.every((child, i) => sameControls(child, prior.children[i]))
        && snippets.length === previous.length
        && snippets.every(({ format }, i) => sameFormatDefinition(format, previous[i].format));
    }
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
  groupFilter: SavedGroupFilter | null = null,
): History {
  const current = history.entries[history.index];
  const tree = cloneTree(condition, current?.condition);
  const provenance = groupFilter ? { groupFilter: cloneGroupFilter(groupFilter) } : {};
  const entries = history.entries.slice(0, history.index + 1);
  if (current && sameControls(tree, current.condition)) {
    entries[history.index] = { condition: tree, offset: current.offset, ...provenance };
    return { entries, index: history.index };
  }
  if (current) entries[history.index] = { ...current, offset: previousOffset };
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
