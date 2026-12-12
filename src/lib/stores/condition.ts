import { derived, get, writable } from "svelte/store";
import type { Readable } from "svelte/store";
import type { CompareOp, ConditionNode, GroupTreeNode } from "../types";
import { groupPathConditions, MAX_GROUP_LEVELS } from "../grouping.ts";
import type { GroupFilterSnapshot, GroupSelection, SavedGroupFilter } from "../grouping.ts";
import type { FormatDefinition } from "../formats";
import { isFormatDefinition, formatDefinitionKey } from "../formats.ts";
import { cloneTree } from "../viewState.ts";
import {
  appendFilterCondition, appendConditionsAnd,
  type FilterConditionOp,
} from "../conditionFilters.ts";

export const COMPARE_OPS: Array<{ value: CompareOp; label: string }> = [
  { value: "eq", label: "=" },
  { value: "ne", label: "≠" },
  { value: "gt", label: ">" },
  { value: "lt", label: "<" },
  { value: "ge", label: "≥" },
  { value: "le", label: "≤" },
  { value: "contains", label: "contains" },
  { value: "startsWith", label: "starts" },
  { value: "endsWith", label: "ends" },
  { value: "regex", label: "regex" },
  { value: "in", label: "in" },
];

export interface EditorCondition {
  type: "condition";
  id: string;
  column: string;
  op: CompareOp;
  value: string;
  /** One `in` value, kept whole when it contains a comma. Cleared once the field is edited. */
  exact?: boolean;
  /** Structured preset values remain literal until the value field is edited. */
  sourceValues?: string[];
  /** An empty column refers to Search in. */
  searchScope?: true;
  negated: boolean;
}

export interface EditorGroup {
  type: "group";
  id: string;
  kind: "and" | "or";
  collapsed: boolean;
  children: EditorNode[];
  /** Empty groups explicitly saved as boolean conditions remain active. */
  literalEmpty?: true;
  /** Original bounds let each analysis control recognize its own unedited period after reopening. */
  period?: { source: string; column: string; start: string; end: string; retired?: true };
  /** Search chips belong to the root expression and combine with Rules by AND. */
  snippets?: FormatSnippet[];
}

export interface FormatSnippet {
  id: string;
  format: FormatDefinition;
}

export interface EditorFormatCondition {
  type: "format";
  id: string;
  columns: string[];
  format: FormatDefinition;
  equals?: string;
  negated: boolean;
}

export interface EditorTagCondition {
  type: "tag";
  id: string;
  tag: string;
  negated: boolean;
}

export type EditorNode = EditorCondition | EditorFormatCondition | EditorTagCondition | EditorGroup;

/** Newly added text-match rules stay inactive until their value is entered. */
export function isIncompleteTextCondition(row: Pick<EditorCondition, "op" | "value" | "sourceValues">): boolean {
  return row.sourceValues === undefined && row.value.length === 0
    && (row.op === "contains" || row.op === "startsWith" || row.op === "endsWith");
}

export function conditionValues(row: EditorCondition): string[] {
  if (row.sourceValues !== undefined) return [...row.sourceValues];
  if (row.op === "in" && row.exact === true) {
    return [row.value];
  }
  if (row.op === "in") {
    return row.value
      .split(",")
      .map((part) => part.trim())
      .filter((part) => part.length > 0);
  }
  return [row.value];
}

function periodBounds(node: EditorGroup, column: string): { start: string; end: string } | null {
  if (node.kind !== "and" || node.children.length !== 3) return null;
  let guarded = false, start: string | undefined, end: string | undefined;
  for (const child of node.children) {
    if (child.type !== "condition" || child.column !== column || child.negated) return null;
    const values = conditionValues(child);
    if (values.length !== 1) return null;
    if (child.op === "regex" && values[0] === "\\S") guarded = true;
    if (child.op === "ge") start = values[0];
    if (child.op === "le") end = values[0];
  }
  return guarded && start !== undefined && end !== undefined ? { start, end } : null;
}

function ownedPeriod(node: EditorNode, source: string): boolean {
  if (node.type !== "group" || node.period?.source !== source) return false;
  const { column, start, end } = node.period;
  const bounds = periodBounds(node, column);
  return bounds !== null && bounds.start === start && bounds.end === end;
}

const ROOT_ID = "root";

export function rootGroup(): EditorGroup {
  return { type: "group", id: ROOT_ID, kind: "and", collapsed: false, children: [] };
}

/** One editor tree per active investigation. */
export function createConditionState(scope: {
  columns?: Readable<readonly string[]>;
  searchColumns?: Readable<readonly string[]>;
} = {}) {
  const tree = writable<EditorGroup>(rootGroup());
  // A selection can replace its own live range. Restoring history starts a new selection.
  const activePeriods = new Map<string, string>();
  const groupSelectionState = writable<GroupSelection | null>(null);
  const groupRuleIdsState = writable<readonly string[]>([]);
  let groupFilter: GroupFilterSnapshot | null = null;
  const setGroupFilter = (next: GroupFilterSnapshot | null) => {
    groupFilter = next;
    groupRuleIdsState.set(next?.ids ?? []);
    groupSelectionState.set(next?.selection ?? null);
  };
  const groupSignature = (root: EditorGroup, ids: string[]) => {
    if (root.kind !== "and") return null;
    const nodes = ids.map(id => root.children.find(node => node.id === id));
    return nodes.every(Boolean) ? JSON.stringify(nodes) : null;
  };
  const groupPathPresent = (root: EditorGroup, expected: EditorCondition[]) => {
    if (root.kind !== "and") return false;
    const available = new Set(root.children.map(node => JSON.stringify(toNode(node))));
    return expected.every(node => {
      const condition = toNode(node);
      return condition !== null && available.has(JSON.stringify(condition));
    });
  };
  const conditionTree = {
    subscribe: tree.subscribe,
    set(root: EditorGroup): void {
      activePeriods.clear();
      setGroupFilter(null);
      tree.set(root);
    },
    update(update: (root: EditorGroup) => EditorGroup): void {
      tree.update((root) => {
        const next = update(root);
        for (const [source, id] of activePeriods) {
          if (next.kind !== "and" || !next.children.some(node => node.id === id && ownedPeriod(node, source))) {
            activePeriods.delete(source);
          }
        }
        if (groupFilter && (groupSignature(next, groupFilter.ids) !== groupFilter.signature
          || !groupPathPresent(next, groupPathConditions(groupFilter.selection.columns, groupFilter.selection.path, () => "")))) {
          setGroupFilter(null);
        }
        return next;
      });
    },
  };

  function snapshotViewConditions(): EditorGroup {
    const root = cloneTree(get(tree));
    for (const node of root.children) {
      if (node.type !== "group" || typeof node.period !== "object" || !node.period) continue;
      if (activePeriods.get(node.period.source) !== node.id) node.period.retired = true;
    }
    return root;
  }

  function restoreViewConditions(root: EditorGroup): void {
    conditionTree.set(root);
    if (root.kind !== "and") return;
    for (const source of ["timeline", "time-analysis"]) {
      const ranges = root.children.filter(node => node.type === "group" && !node.period?.retired && ownedPeriod(node, source));
      // History can contain multiple periods from this control. Keep those predicates intact.
      if (ranges.length === 1) activePeriods.set(source, ranges[0].id);
    }
  }

  function activePeriod(source: string): { id: string; column: string } | null {
    const id = activePeriods.get(source);
    if (!id) return null;
    const node = get(tree).children.find(child => child.id === id);
    return node?.type === "group" && node.period ? { id, column: node.period.column } : null;
  }

  function leaf(column: string): EditorCondition {
    return {
      type: "condition",
      id: crypto.randomUUID(),
      column,
      op: "contains",
      value: "",
      negated: false,
    };
  }

  function groupNode(): EditorGroup {
    return {
      type: "group",
      id: crypto.randomUUID(),
      kind: "and",
      collapsed: false,
      children: [],
    };
  }

  function mapNode(node: EditorNode, visit: (node: EditorNode) => EditorNode): EditorNode {
    const next = visit(node);
    if (next.type !== "group") {
      return next;
    }
    return {
      ...next,
      children: next.children.map((child) => mapNode(child, visit)),
    };
  }

  function edit(update: (root: EditorGroup) => EditorGroup): void {
    conditionTree.update(update);
  }

  /** Drilldowns narrow the current expression while keeping literal values whole. */
  function filterByValue(column: string, value: string): void {
    filterByValues([{ column, value }]);
  }

  function filterByValues(filters: Array<{ column: string; value: string }>): void {
    const children: EditorCondition[] = filters.map(({ column, value }) => ({
      type: "condition", id: crypto.randomUUID(), column, op: "in", value,
      exact: true, negated: false,
    }));
    conditionTree.update((root) => appendConditionsAnd(root, children));
  }

  /** Tags are literal annotation values, independent of the text search scope. */
  function addTagFilter(tag: string): boolean {
    let added = false;
    conditionTree.update(root => {
      if (root.kind === "and" && root.children.some(child =>
        child.type === "tag" && !child.negated && child.tag === tag)) return root;
      added = true;
      return appendConditionsAnd(root, [{ type: "tag", id: crypto.randomUUID(), tag, negated: false }]);
    });
    return added;
  }

  /** One replaceable group drilldown; repeated clicks do not add more Rules. */
  function filterByGroupPath(columns: string[], path: GroupTreeNode[], mode: "replace" | "narrow" = "replace"): void {
    const children = groupPathConditions(columns, path);
    if (!children.length) return;
    const key = groupPathSignature(children);
    if (groupFilter?.path === key) return;
    if (mode === "narrow" && groupFilter) {
      if (groupPathPresent(get(tree), children)) return;
      // A restored path can belong to a different hierarchy or calendar granularity.
      const prefix = path.slice(0, groupFilter.selection.path.length);
      if (groupPathSignature(groupPathConditions(columns, prefix, () => "")) !== groupFilter.path) {
        makeGroupRulesEditable();
      }
    }
    conditionTree.update(root => {
      const ownedIds = new Set(groupFilter?.ids ?? []);
      const ordinary = root.children.filter(node => !ownedIds.has(node.id));
      const existing = new Set(root.kind === "and" ? ordinary.map(node => JSON.stringify(toNode(node))) : []);
      const added = children.filter(node => !existing.has(JSON.stringify(toNode(node))));
      if (!added.length) {
        setGroupFilter(null);
        return ordinary.length === root.children.length ? root : { ...root, children: ordinary };
      }
      let next: EditorGroup;
      if (groupFilter) {
        const first = root.children.findIndex(node => ownedIds.has(node.id));
        next = { ...root, children: root.children.flatMap((node, index) =>
          index === first ? added : ownedIds.has(node.id) ? [] : [node]) };
      } else next = appendConditionsAnd(root, added);
      setGroupFilter({ ids: added.map(node => node.id), signature: JSON.stringify(added), path: key,
        selection: { columns: columns.slice(0, path.length), path: path.map(node => ({
          label: node.label, value: node.value === null ? null : node.label, count: node.count, children: [],
          ...(node.range ? { range: { ...node.range } } : {}),
        })) } });
      return next;
    });
  }

  /** Ungroup removes only this control's unchanged drilldown, never user Rules. */
  function clearGroupFilter(): void {
    if (!groupFilter) return;
    const ids = new Set(groupFilter.ids);
    setGroupFilter(null);
    conditionTree.update(root => ({ ...root, children: root.children.filter(node => !ids.has(node.id)) }));
  }

  function snapshotGroupFilter(): GroupFilterSnapshot | null {
    return groupFilter ? structuredClone(groupFilter) : null;
  }

  /** Keep the selected predicates as ordinary editable investigation Rules. */
  function makeGroupRulesEditable(): void {
    setGroupFilter(null);
  }

  const groupPathSignature = (nodes: EditorCondition[]) =>
    JSON.stringify(nodes, (name, value: unknown) => name === "id" ? undefined : value);

  function verifiedGroupFilter(root: EditorGroup, snapshot: SavedGroupFilter | GroupFilterSnapshot,
    expected: EditorCondition[]): GroupFilterSnapshot | null {
    if (!groupPathPresent(root, expected)) return null;
    const path = groupPathSignature(expected);
    const signature = groupSignature(root, snapshot.ids);
    if (signature === null || ("signature" in snapshot && (snapshot.signature !== signature || snapshot.path !== path))) return null;
    const allowed = new Set(expected.map(node => JSON.stringify(toNode(node))));
    const owned = new Set(snapshot.ids);
    const nodes = root.children.filter(node => owned.has(node.id));
    if (owned.size !== snapshot.ids.length || nodes.length !== owned.size
      || !nodes.every(node => node.type === "condition" && node.exact === true && allowed.delete(JSON.stringify(toNode(node))))) return null;
    return { ids: [...snapshot.ids], selection: structuredClone(snapshot.selection), path, signature };
  }

  function restorableGroupFilter(snapshot: SavedGroupFilter | GroupFilterSnapshot | null | undefined):
    snapshot is SavedGroupFilter | GroupFilterSnapshot {
    return Boolean(snapshot && snapshot.ids.length && snapshot.selection.path.length &&
      snapshot.selection.path.length <= MAX_GROUP_LEVELS &&
      snapshot.selection.path.length === snapshot.selection.columns.length);
  }

  /** Detect rules from the retired missing-value drilldown without restoring ownership. */
  function obsoleteGroupRules(root: EditorGroup, snapshot: SavedGroupFilter | GroupFilterSnapshot | null | undefined): EditorCondition[] {
    if (!restorableGroupFilter(snapshot)) return [];
    const { columns, path } = snapshot.selection;
    const current = groupPathConditions(columns, path, () => "");
    const missingColumns = new Set(current.filter(node => node.negated).map(node => node.column));
    if (!missingColumns.size) return [];
    const obsolete = current.flatMap((node): EditorCondition[] => node.negated ? [
      { ...node, op: "ne", value: "", negated: false },
      { ...node, value: "\\A\\z", negated: false },
    ] : [node]);
    if (!verifiedGroupFilter(root, snapshot, obsolete)) return [];
    const ids = new Set(snapshot.ids);
    return root.children.filter((node): node is EditorCondition => node.type === "condition" && ids.has(node.id) &&
      missingColumns.has(node.column) && (node.op === "ne" || node.op === "regex"));
  }

  function hasObsoleteGroupRules(root: EditorGroup, rules: readonly EditorCondition[]): boolean {
    if (rules.length === 0) return false;
    const obsolete = new Map(rules.map(rule => [rule.id, JSON.stringify(toNode(rule))]));
    const remains = (node: EditorNode): boolean => node.type === "group"
      ? node.children.some(remains) : obsolete.get(node.id) === JSON.stringify(toNode(node));
    return remains(root);
  }

  /** Reclaim only the saved IDs that still match this drilldown's exact predicates. */
  function restoreGroupFilter(snapshot: SavedGroupFilter | GroupFilterSnapshot | null | undefined): void {
    setGroupFilter(null);
    if (!restorableGroupFilter(snapshot)) return;
    const root = get(tree);
    const { columns, path } = snapshot.selection;
    const expected = groupPathConditions(columns, path, () => "");
    setGroupFilter(verifiedGroupFilter(root, snapshot, expected));
  }

  function addFilterCondition(
    column: string,
    op: FilterConditionOp,
    value: string
  ): void {
    conditionTree.update((root) => appendFilterCondition(root, column, op, value));
  }

  /** Add a range; subsequent adjustments replace only this control's own range. */
  function filterByRange(column: string, start: string, end: string, source = "timeline"): void {
    const bound = (op: "regex" | "ge" | "le", value: string): EditorCondition => ({
      type: "condition", id: crypto.randomUUID(), column, op, value,
      exact: true, negated: false,
    });
    const range: EditorGroup = {
      type: "group", id: crypto.randomUUID(), kind: "and", collapsed: false,
      period: { source, column, start, end },
      children: [bound("regex", "\\S"), bound("ge", start), bound("le", end)],
    };
    conditionTree.update((root) => {
      const owned = activePeriods.get(source);
      activePeriods.set(source, range.id);
      return owned
        ? { ...root, children: root.children.map(node => node.id === owned ? range : node) }
        : appendConditionsAnd(root, [range]);
    });
  }

  /** Portable presets store predicates only. Leave them and manually authored ranges intact. */
  function clearTimelineRange(): void {
    conditionTree.update(root => {
      if (root.kind !== "and") return root;
      if (ownedPeriod(root, "timeline")) return { ...root, period: undefined, children: [] };
      const children = root.children.filter(node => !ownedPeriod(node, "timeline") || node.type === "group" && node.snippets?.length);
      return children.length === root.children.length ? root : { ...root, children };
    });
  }

  function addCondition(groupId: string, column: string): void {
    const child = leaf(column);
    edit((root) => mapNode(root, (node) => {
      if (node.type === "group" && node.id === groupId) {
        return { ...node, children: [...node.children, child] };
      }
      return node;
    }) as EditorGroup);
  }

  function addGroup(groupId: string): void {
    const child = groupNode();
    edit((root) => mapNode(root, (node) => {
      if (node.type === "group" && node.id === groupId) {
        return { ...node, children: [...node.children, child] };
      }
      return node;
    }) as EditorGroup);
  }

  function addFormatCondition(groupId: string, columns: readonly string[], format: FormatDefinition, equals?: string): void {
    const child: EditorFormatCondition = { type: "format", id: crypto.randomUUID(),
      columns: [...columns], format: structuredClone(format), negated: false,
      ...(equals === undefined ? {} : { equals }) };
    edit(root => mapNode(root, node => node.type === "group" && node.id === groupId
      ? { ...node, children: [...node.children, child] } : node) as EditorGroup);
  }

  const patternColumns = derived([scope.columns ?? writable<readonly string[]>([]),
    scope.searchColumns ?? writable<readonly string[]>([])], ([columns, selected]) => {
    if (!selected.length) return columns;
    const known = new Set(columns);
    return selected.filter(column => known.has(column));
  });

  /** A pattern selected beside Value replaces that rule at the same position. */
  function setConditionFormat(id: string, format: FormatDefinition): void {
    const snapshot = structuredClone(format);
    edit(root => mapNode(root, node => node.type === "condition" && node.id === id
      ? { type: "format", id: node.id,
          columns: node.column ? [node.column] : node.searchScope ? [...get(patternColumns)] : [],
          format: snapshot, negated: node.negated }
      : node) as EditorGroup);
  }

  function patchFormatCondition(id: string, patch: Partial<Pick<EditorFormatCondition, "columns" | "format" | "equals" | "negated">>): void {
    const snapshot = structuredClone(patch);
    edit(root => mapNode(root, node => node.type === "format" && node.id === id
      ? { ...node, ...snapshot } : node) as EditorGroup);
  }

  function patchTagCondition(id: string, patch: Partial<Pick<EditorTagCondition, "negated">>): void {
    edit(root => mapNode(root, node => node.type === "tag" && node.id === id
      ? { ...node, ...patch } : node) as EditorGroup);
  }

  function addPatternSnippet(format: FormatDefinition): void {
    const snapshot = structuredClone(format);
    conditionTree.update(root => root.snippets?.some(snippet => formatDefinitionKey(snippet.format) === formatDefinitionKey(snapshot))
      ? root : { ...root, snippets: [...(root.snippets ?? []), { id: crypto.randomUUID(), format: snapshot }] });
  }

  function removePatternSnippet(id: string): void {
    conditionTree.update(root => ({ ...root, snippets: root.snippets?.filter(snippet => snippet.id !== id) }));
  }

  function removeNode(id: string): void {
    if (id === ROOT_ID) {
      return;
    }
    edit((root) => mapNode(root, (node) => {
      if (node.type !== "group") {
        return node;
      }
      return { ...node, children: node.children.filter((child) => child.id !== id) };
    }) as EditorGroup);
  }

  function moveNode(id: string, delta: -1 | 1): void {
    if (id === ROOT_ID) {
      return;
    }
    edit((root) => mapNode(root, (node) => {
      if (node.type !== "group") {
        return node;
      }
      const index = node.children.findIndex((child) => child.id === id);
      const next = index + delta;
      if (index < 0 || next < 0 || next >= node.children.length) {
        return node;
      }
      const children = [...node.children];
      const [item] = children.splice(index, 1);
      children.splice(next, 0, item);
      return { ...node, children };
    }) as EditorGroup);
  }

  function setGroupKind(id: string, kind: "and" | "or"): void {
    edit((root) => mapNode(root, (node) => {
      if (node.type === "group" && node.id === id) {
        return { ...node, kind };
      }
      return node;
    }) as EditorGroup);
  }

  function toggleCollapsed(id: string): void {
    edit((root) => mapNode(root, (node) => {
      if (node.type === "group" && node.id === id) {
        return { ...node, collapsed: !node.collapsed };
      }
      return node;
    }) as EditorGroup);
  }

  function patchCondition(id: string, patch: Partial<EditorCondition>): void {
    edit((root) => mapNode(root, (node) => {
      if (node.type === "condition" && node.id === id) {
        return {
          ...node, ...patch,
          // Operator, column and NOT edits keep the same literal values.
          ...(Object.hasOwn(patch, "value") ? { sourceValues: undefined } : {}),
          id: node.id, type: "condition",
        };
      }
      return node;
    }) as EditorGroup);
  }


  function toNode(node: EditorNode): ConditionNode | null {
    if (node.type === "condition") {
      const usesSearchScope = node.column === "" && node.searchScope === true;
      if ((!usesSearchScope && node.column.trim().length === 0) || isIncompleteTextCondition(node)) {
        return null;
      }
      return {
        column: node.column,
        op: node.op,
        values: conditionValues(node),
        negated: node.negated,
      };
    }
    if (node.type === "format") {
      return { columns: [...node.columns], format: structuredClone(node.format),
        negated: node.negated, ...(node.equals === undefined ? {} : { equals: node.equals }) };
    }
    if (node.type === "tag") return { tag: node.tag, negated: node.negated };
    const children = node.children
      .map((child) => toNode(child))
      .filter((child): child is ConditionNode => child != null);
    if (children.length === 0) {
      return node.literalEmpty ? { kind: node.kind, children } : null;
    }
    if (children.length === 1) {
      return children[0];
    }
    return { kind: node.kind, children };
  }


  const patternSnippets = derived(conditionTree, root => root.snippets ?? []);
  const conditionPayload = derived([conditionTree, patternColumns], ([root, targets]) => {
    const manual = toNode(root);
    const children: ConditionNode[] = manual ? [manual] : [];
    for (const snippet of root.snippets ?? []) children.push({
      columns: [...targets], format: structuredClone(snippet.format), negated: false,
    });
    return children.length === 0 ? null : children.length === 1 ? children[0] : { kind: "and" as const, children };
  });

  return { conditionTree, snapshotViewConditions, restoreViewConditions, groupSelection: { subscribe: groupSelectionState.subscribe },
    groupRuleIds: { subscribe: groupRuleIdsState.subscribe }, makeGroupRulesEditable,
    snapshotGroupFilter, restoreGroupFilter, obsoleteGroupRules, hasObsoleteGroupRules,
    filterByValue, filterByValues, filterByGroupPath, clearGroupFilter, addFilterCondition,
    filterByRange, activePeriod, clearTimelineRange, addCondition, addGroup,
    addFormatCondition, setConditionFormat, patchFormatCondition, addTagFilter, patchTagCondition,
    patternSnippets, addPatternSnippet, removePatternSnippet,
    removeNode, moveNode, setGroupKind, toggleCollapsed, patchCondition, conditionPayload };
}

const COMPARE_OP_SET = new Set<string>(COMPARE_OPS.map(option => option.value));

export function isCompareOp(value: unknown): value is CompareOp {
  return typeof value === "string" && COMPARE_OP_SET.has(value);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function conditionFromNode(value: unknown): EditorCondition | null {
  if (!isRecord(value)) {
    return null;
  }
  const op = value.op;
  if (!isCompareOp(op)) {
    return null;
  }
  const values = Array.isArray(value.values)
    ? value.values.filter((item): item is string => typeof item === "string")
    : [];
  const exact = op === "in" && values.length === 1;
  return {
    type: "condition",
    id: crypto.randomUUID(),
    column: typeof value.column === "string" ? value.column : "",
    op,
    value: values.length > 1 ? values.join(",") : values[0] ?? "",
    exact,
    sourceValues: values,
    ...(value.column === "" ? { searchScope: true as const } : {}),
    negated: value.negated === true,
  };
}

function fromNode(value: unknown): EditorNode | null {
  if (!isRecord(value)) {
    return null;
  }
  if (value.kind === "and" || value.kind === "or") {
    const children = Array.isArray(value.children)
      ? value.children
          .map((child) => fromNode(child))
          .filter((child): child is EditorNode => child != null)
      : [];
    return {
      type: "group",
      id: crypto.randomUUID(),
      kind: value.kind,
      collapsed: false,
      children,
      ...(Array.isArray(value.children) && value.children.length === 0 ? { literalEmpty: true as const } : {}),
    };
  }
  if (isFormatDefinition(value.format) && Array.isArray(value.columns)
    && value.columns.every(column => typeof column === "string")
    && (value.equals === undefined || typeof value.equals === "string")) {
    return { type: "format", id: crypto.randomUUID(), columns: [...value.columns],
      format: structuredClone(value.format), negated: value.negated === true,
      ...(value.equals === undefined ? {} : { equals: value.equals }) };
  }
  if (typeof value.tag === "string") {
    return { type: "tag", id: crypto.randomUUID(), tag: value.tag, negated: value.negated === true };
  }
  return conditionFromNode(value);
}

/** Returns an editor tree for a preset condition, or null when it is absent. */
export function presetCondition(node: unknown): EditorGroup | null {
  if (node == null) {
    return null;
  }
  const converted = fromNode(node);
  if (!converted) {
    return null;
  }
  if (converted.type === "group") {
    return { ...converted, id: ROOT_ID };
  }
  return {
    type: "group",
    id: ROOT_ID,
    kind: "and",
    collapsed: false,
    children: [converted],
  };
}
