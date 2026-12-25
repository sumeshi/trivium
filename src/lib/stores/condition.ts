import { derived, get, writable } from "svelte/store";
import type { Readable } from "svelte/store";
import { isCellKind } from "../ipcValues.ts";
import type { CellKind, CompareOp, ConditionNode, GroupTreeNode } from "../types";
import { groupPathConditions, MAX_GROUP_LEVELS } from "../analysis/grouping.ts";
import type { GroupFilterSnapshot, GroupSelection, SavedGroupFilter } from "../analysis/grouping.ts";
import type { FormatDefinition } from "../patterns/formats";
import { isFormatDefinition, formatDefinitionKey, formatSnapshot } from "../patterns/formats.ts";
import {
  appendConditionsAnd, literalRules,
  type FilterConditionOp,
} from "../filters/conditionFilters.ts";

const OP_LABELS = {
  eq: "=", kind: "type is", ne: "≠", gt: ">", lt: "<", ge: "≥", le: "≤",
  contains: "contains", startsWith: "starts", endsWith: "ends", regex: "regex", in: "in",
} satisfies Record<CompareOp, string>;

export const COMPARE_OPS = (Object.keys(OP_LABELS) as CompareOp[]).map(value => ({
  value, label: OP_LABELS[value],
}));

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
  period?: { owner: string; column: string; start: string; end: string };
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

function isActive(row: EditorCondition): boolean {
  const hasColumn = row.column.trim().length > 0 || (row.column === "" && row.searchScope === true);
  return hasColumn && !isIncompleteTextCondition(row);
}

export function hasLiteralValues(row: EditorCondition): boolean {
  return row.sourceValues !== undefined || row.exact === true;
}

export function conditionValues(row: EditorCondition): string[] {
  if (row.op === "in" && !hasLiteralValues(row)) {
    return row.value
      .split(",")
      .map((part) => part.trim())
      .filter((part) => part.length > 0);
  }
  return row.sourceValues?.slice() ?? [row.value];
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

const PERIOD_OWNERS = ["timeline", "time-analysis"];

function normalizePeriods(root: EditorGroup, keepOwners: boolean): EditorGroup {
  const owners = new Map<string, EditorGroup | null>();
  const intact = (node: EditorGroup) => {
    if (!node.period || node.snippets?.length || node.kind !== "and" || node.children.length !== 2) return false;
    const { owner, column, start, end } = node.period;
    if (!PERIOD_OWNERS.includes(owner)) return false;
    const hasBound = (op: "ge" | "le", value: string) => node.children.some(child =>
      child.type === "condition" && child.column === column && child.op === op && !child.negated
      && child.value === value && conditionValues(child).length === 1);
    return hasBound("ge", start) && hasBound("le", end);
  };
  const collect = (group: EditorGroup, required: boolean) => {
    // A range in just one branch of an OR no longer constrains the whole result.
    const allRequired = required && (group.kind === "and" || group.children.length === 1);
    for (const child of group.children) {
      if (child.type !== "group") continue;
      if (child.period) {
        const { owner } = child.period;
        owners.set(owner, allRequired && !owners.has(owner) && intact(child) ? child : null);
      }
      collect(child, allRequired);
    }
  };
  collect(root, keepOwners);
  if (!root.period && ![...owners.values()].includes(null)) return root;
  return mapNode(root, node => {
    if (node.type !== "group" || !node.period || node === owners.get(node.period.owner)) return node;
    const { period: _period, ...rule } = node;
    return rule;
  }) as EditorGroup;
}

const ROOT_ID = "root";

export function rootGroup(): EditorGroup {
  return { type: "group", id: ROOT_ID, kind: "and", collapsed: false, children: [] };
}

function toNode(node: EditorNode): ConditionNode | null {
  if (node.type === "condition") {
    if (!isActive(node)) return null;
    return {
      column: node.column,
      op: node.op,
      values: conditionValues(node),
      negated: node.negated,
    };
  }
  if (node.type === "format") {
    return { columns: [...node.columns], format: formatSnapshot(node.format),
      negated: node.negated, ...(node.equals === undefined ? {} : { equals: node.equals }) };
  }
  if (node.type === "tag") return { tag: node.tag, negated: node.negated };
  const children = node.children
    .map((child) => toNode(child))
    .filter((child): child is ConditionNode => child != null);
  if (children.length === 0) {
    return node.literalEmpty ? { kind: node.kind, children } : null;
  }
  return { kind: node.kind, children };
}

// Only execution can discard the operator that will combine the next rule.
function queryNode(node: ConditionNode): ConditionNode {
  if (!("children" in node)) return node;
  if (node.children.length === 1) return queryNode(node.children[0]);
  return { kind: node.kind, children: node.children.map(queryNode) };
}

/** Patterns follow Search in. Only an executable query binds them to columns. */
export function conditionSource(root: EditorGroup) {
  return {
    condition: toNode(root),
    patterns: (root.snippets ?? []).map(snippet => formatSnapshot(snippet.format)),
  };
}

export function buildCondition(
  { condition: rules, patterns }: ReturnType<typeof conditionSource>, targets: readonly string[],
): ConditionNode | null {
  const condition = rules && queryNode(rules);
  if (!patterns.length) return condition;
  const children: ConditionNode[] = condition ? [condition] : [];
  for (const format of patterns) children.push({ columns: [...targets], format, negated: false });
  return children.length === 1 ? children[0] : { kind: "and", children };
}

function patternSnippet(format: FormatDefinition): FormatSnippet {
  return { id: crypto.randomUUID(), format: structuredClone(format) };
}

/** One editor tree per active investigation. */
export function createConditionState(scope: {
  columns?: Readable<readonly string[]>;
  searchColumns?: Readable<readonly string[]>;
} = {}) {
  const tree = writable<EditorGroup>(rootGroup());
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
  const keyOf = (node: EditorNode) => {
    const rule = toNode(node);
    return JSON.stringify(rule && queryNode(rule));
  };
  const missingConditions = (root: EditorGroup, children: EditorNode[]) => {
    const seen = new Set(root.kind === "and" ? root.children.map(keyOf) : []);
    return children.filter(node => {
      const key = keyOf(node);
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });
  };
  function withoutGroupRules(root: EditorGroup): EditorGroup {
    if (!groupFilter) return root;
    const ids = new Set(groupFilter.ids);
    return { ...root, children: root.children.filter(node => !ids.has(node.id)) };
  }

  function narrow(children: EditorNode[]): boolean {
    const added = missingConditions(withoutGroupRules(get(tree)), children);
    if (!added.length) return false;
    conditionTree.update(root => {
      const next = appendConditionsAnd(root, added);
      if (!groupFilter) return next;
      const { ids, selection, path } = groupFilter;
      const managed = root.children.filter(node => ids.includes(node.id));
      return applyGroupRules(next, managed, selection, path);
    });
    return true;
  }

  function applyGroupRules(root: EditorGroup, rules: EditorNode[], selection: GroupSelection, path: string): EditorGroup {
    const ordinary = withoutGroupRules(root);
    const added = missingConditions(ordinary, rules);
    const previous = groupFilter;
    if (previous?.path === path && added.length === previous.ids.length) return root;
    setGroupFilter(added.length ? {
      selection, path, ids: added.map(node => node.id), signature: JSON.stringify(added),
    } : null);
    if (!added.length) return ordinary;
    if (!previous) return appendConditionsAnd(root, added);
    const owned = new Set(previous.ids);
    const first = root.children.findIndex(node => owned.has(node.id));
    return { ...root, children: root.children.flatMap((node, index) =>
      index === first ? added : owned.has(node.id) ? [] : [node]) };
  }

  const groupPathPresent = (root: EditorGroup, expected: EditorCondition[]) =>
    root.kind === "and" && missingConditions(root, expected).length === 0;

  function setTree(root: EditorGroup, keepOwners: boolean): void {
    setGroupFilter(null);
    tree.set(normalizePeriods(root, keepOwners));
  }

  const conditionTree = {
    subscribe: tree.subscribe,
    // Presets supply rules. Only workspace snapshots can restore panel selections.
    set: (root: EditorGroup) => setTree(root, false),
    update(update: (root: EditorGroup) => EditorGroup): void {
      tree.update((root) => {
        const next = normalizePeriods(update(root), true);
        if (groupFilter && (groupSignature(next, groupFilter.ids) !== groupFilter.signature
          || !groupPathPresent(next, groupPathConditions(groupFilter.selection.columns, groupFilter.selection.path, () => "")))) {
          setGroupFilter(null);
        }
        return next;
      });
    },
  };

  function activePeriod(source: string, root = get(tree)): { id: string; column: string } | null {
    for (const child of root.children) {
      if (child.type !== "group") continue;
      if (child.period?.owner === source) return { id: child.id, column: child.period.column };
      const nested = activePeriod(source, child);
      if (nested) return nested;
    }
    return null;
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

  function edit(update: (root: EditorGroup) => EditorGroup): void {
    conditionTree.update(update);
  }

  /** Drilldowns narrow the current expression while keeping literal values whole. */
  function filterByValue(column: string, value: string, kind?: CellKind): void {
    addFilterCondition(column, "eq", value, kind);
  }

  /** Tags are literal annotation values, independent of the text search scope. */
  function addTagFilter(tag: string): boolean {
    return narrow([{ type: "tag", id: crypto.randomUUID(), tag, negated: false }]);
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
    const selection: GroupSelection = {
      columns: columns.slice(0, path.length),
      path: path.map(node => ({
        label: node.label, value: node.value === null ? null : node.label, count: node.count, children: [],
        ...(node.valueKind ? { valueKind: node.valueKind } : {}),
        ...(node.quoted ? { quoted: true } : {}),
        ...(node.range ? { range: { ...node.range } } : {}),
      })),
    };
    conditionTree.update(root => applyGroupRules(root, children, selection, key));
  }

  /** Ungroup removes only this control's unchanged drilldown, never user Rules. */
  function clearGroupFilter(): void {
    if (!groupFilter) return;
    conditionTree.update(root => {
      const ordinary = withoutGroupRules(root);
      setGroupFilter(null);
      return ordinary;
    });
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
    value: string,
    kind?: CellKind
  ): void {
    const rules = literalRules(column, value, op, kind);
    // Exclude the pair only when both the text and the type match.
    narrow(op === "ne" && rules.length > 1
      ? [{ ...groupNode(), kind: "or", children: rules }]
      : rules);
  }

  /** Add a range; subsequent adjustments replace only this control's own range. */
  function filterByRange(column: string, start: string, end: string, source = "timeline"): void {
    const bound = (op: "ge" | "le", value: string): EditorCondition => ({
      type: "condition", id: crypto.randomUUID(), column, op, value,
      exact: true, negated: false,
    });
    const owned = activePeriod(source);
    const range: EditorGroup = {
      type: "group", id: owned?.id ?? crypto.randomUUID(), kind: "and", collapsed: false,
      period: { owner: source, column, start, end },
      children: [bound("ge", start), bound("le", end)],
    };
    conditionTree.update(root => owned
      ? mapNode(root, (node) => node.id === owned.id ? range : node) as EditorGroup
      : appendConditionsAnd(root, [range]));
  }

  function clearTimelineRange(): void {
    const period = activePeriod("timeline");
    if (period) removeNode(period.id);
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

  function filterByFormat(columns: readonly string[], format: FormatDefinition, equals?: string): boolean {
    if (!columns.length) return false;
    const child: EditorFormatCondition = { type: "format", id: crypto.randomUUID(),
      columns: [...columns], format: structuredClone(format), negated: false,
      ...(equals === undefined ? {} : { equals }) };
    return narrow([child]);
  }

  const patternColumns = derived([scope.columns ?? writable<readonly string[]>([]),
    scope.searchColumns ?? writable<readonly string[]>([])], ([columns, selected]) => {
    if (!selected.length) return columns;
    const known = new Set(columns);
    return selected.filter(column => known.has(column));
  });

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
    const key = formatDefinitionKey(format);
    conditionTree.update(root => root.snippets?.some(snippet => formatDefinitionKey(snippet.format) === key)
      ? root : { ...root, snippets: [...(root.snippets ?? []), patternSnippet(format)] });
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
        if (patch.op === "kind" && node.op !== "kind") {
          const value = patch.value ?? node.value;
          patch = { ...patch, value: isCellKind(value) ? value : "string", searchScope: undefined };
        }
        return {
          ...node, ...patch,
          ...(Object.hasOwn(patch, "value") ? { sourceValues: patch.sourceValues } : {}),
          id: node.id, type: "condition",
        };
      }
      return node;
    }) as EditorGroup);
  }

  const patternSnippets = derived(conditionTree, root => root.snippets ?? []);
  const editableCondition = derived(conditionTree, conditionSource);
  // Equal queries can differ in how the next edit interprets or removes a rule.
  const ruleHistoryKey = derived([editableCondition, groupRuleIdsState, tree], ([rules, groupIds, root]) => {
    const controls: unknown[] = [root.kind, groupIds];
    function visit(group: EditorGroup) {
      if (group.period) controls.push([group.period.owner, group.id]);
      for (const node of group.children) {
        if (node.type === "group") visit(node);
        else if (node.type === "condition" && isActive(node)) {
          controls.push([hasLiteralValues(node), !!node.searchScope]);
        }
      }
    }
    visit(root);
    return JSON.stringify([rules, controls]);
  });
  const conditionPayload = derived([editableCondition, patternColumns], ([source, targets]) => buildCondition(source, targets));

  return { conditionTree, restoreViewConditions: (root: EditorGroup) => setTree(root, true),
    groupSelection: { subscribe: groupSelectionState.subscribe },
    groupRuleIds: { subscribe: groupRuleIdsState.subscribe }, makeGroupRulesEditable,
    snapshotGroupFilter, restoreGroupFilter,
    filterByValue, filterByGroupPath, clearGroupFilter, addFilterCondition,
    filterByRange, activePeriod, clearTimelineRange, addCondition, addGroup,
    filterByFormat, patchFormatCondition, addTagFilter, patchTagCondition,
    patternSnippets, addPatternSnippet, removePatternSnippet,
    removeNode, moveNode, setGroupKind, toggleCollapsed, patchCondition, editableCondition, conditionPayload, ruleHistoryKey };
}


export function isCompareOp(value: unknown): value is CompareOp {
  return typeof value === "string" && Object.hasOwn(OP_LABELS, value);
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
  return {
    type: "condition",
    id: crypto.randomUUID(),
    column: typeof value.column === "string" ? value.column : "",
    op,
    value: values.length > 1 ? values.join(",") : values[0] ?? "",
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

export function presetTree(condition: ConditionNode | null | undefined, patterns: FormatDefinition[] = []): EditorGroup {
  const root = presetCondition(condition) ?? rootGroup();
  if (patterns.length) root.snippets = patterns.map(patternSnippet);
  return root;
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
