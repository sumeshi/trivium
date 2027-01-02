import { derived, get, readable, writable } from "svelte/store";
import type { Readable } from "svelte/store";
import { isCellKind } from "../ipcValues.ts";
import type { CellKind, CompareOp, ConditionNode } from "../types";
import { cloneGroupFilter, copyGroupSelection, groupPathConditions, MAX_GROUP_LEVELS } from "../analysis/grouping.ts";
import type { GroupSelection, SavedGroupFilter } from "../analysis/grouping.ts";
import type { FormatDefinition } from "../patterns/formats";
import { cloneFormat, formatSnapshot, isFormatDefinition, sameFormatDefinition } from "../patterns/formats.ts";
import {
  appendConditionsAnd, emptyCondition, literalRules,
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

function isActive(node: EditorNode): boolean {
  if (node.type === "group") return node.literalEmpty || node.children.some(isActive);
  if (node.type !== "condition") return true;
  const hasColumn = node.column.trim().length > 0 || (node.column === "" && node.searchScope === true);
  return hasColumn && !isIncompleteTextCondition(node);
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

function mapTree(root: EditorGroup, visit: (node: EditorNode) => EditorNode): EditorGroup {
  function map(node: EditorNode): EditorNode {
    const next = visit(node);
    if (next.type !== "group") return next;
    let children = next.children;
    for (let index = 0; index < children.length; index++) {
      const child = map(children[index]);
      if (child === children[index]) continue;
      if (children === next.children) children = [...children];
      children[index] = child;
    }
    return children === next.children ? next : { ...next, children };
  }
  return map(root) as EditorGroup;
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
    const allRequired = required && (group.kind === "and" || group.children.filter(isActive).length === 1);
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
  return mapTree(root, node => {
    if (node.type !== "group" || !node.period || node === owners.get(node.period.owner)) return node;
    const { period: _period, ...rule } = node;
    return rule;
  });
}

const ROOT_ID = "root";

function groupNode(id: string = crypto.randomUUID()): EditorGroup {
  return { type: "group", id, kind: "and", collapsed: false, children: [] };
}

export function rootGroup(): EditorGroup {
  return groupNode(ROOT_ID);
}

function toNode(node: EditorNode): ConditionNode | null {
  if (!isActive(node)) return null;
  if (node.type === "condition") {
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
  return { id: crypto.randomUUID(), format: cloneFormat(format) };
}

/** One editor tree per active investigation. */
export function createConditionState(scope: {
  columns?: Readable<readonly string[]>;
  searchColumns?: Readable<readonly string[]>;
} = {}) {
  const editor = writable({ root: rootGroup(), foldedOnly: false });
  // Nested edits must read the current root even while Svelte queues notifications.
  const tree: Readable<EditorGroup> = {
    subscribe: (run, invalidate) => editor.subscribe(({ root }) => run(root), invalidate),
  };
  // Folding a group changes the saved view without editing the rules.
  const ruleTree = readable(get(editor).root, set => {
    let initial = true;
    return editor.subscribe(({ root, foldedOnly }) => {
      if (initial || !foldedOnly) set(root);
      initial = false;
    });
  });

  const groupFilter = writable<SavedGroupFilter | null>(null);
  const groupSelection = derived(groupFilter, filter => filter?.selection ?? null);
  const groupRuleIds = derived(groupFilter, (filter): readonly string[] => filter?.ids ?? []);

  function groupRules(root: EditorGroup, ids: string[]) {
    if (root.kind !== "and") return null;
    const nodes = new Map<string, EditorCondition>();
    for (const node of root.children) {
      if (!ids.includes(node.id)) continue;
      if (nodes.has(node.id) || node.type !== "condition" || node.exact !== true) return null;
      nodes.set(node.id, node);
    }
    return nodes.size === ids.length ? ids.map(id => nodes.get(id)!) : null;
  }

  function protectGroupRules(nodes: EditorCondition[]) {
    for (const node of nodes) {
      if (node.sourceValues) Object.freeze(node.sourceValues);
      Object.freeze(node);
    }
  }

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
  function withoutGroupRules(root: EditorGroup, filter: SavedGroupFilter | null): EditorGroup {
    if (!filter) return root;
    const ids = new Set(filter.ids);
    return { ...root, children: root.children.filter(node => !ids.has(node.id)) };
  }

  function narrow(children: EditorNode[]): boolean {
    const current = get(groupFilter);
    const added = missingConditions(withoutGroupRules(get(tree), current), children);
    if (!added.length) return false;
    conditionTree.update(root => {
      const next = appendConditionsAnd(root, added);
      if (!current) return next;
      const { ids, selection } = current;
      const managed = root.children.filter(node => ids.includes(node.id));
      return applyGroupRules(next, managed, selection);
    });
    return true;
  }

  function applyGroupRules(root: EditorGroup, rules: EditorNode[], selection: GroupSelection): EditorGroup {
    const previous = get(groupFilter);
    const ordinary = withoutGroupRules(root, previous);
    const added = missingConditions(ordinary, rules);
    if (previous?.selection === selection && added.length === previous.ids.length) return root;
    groupFilter.set(added.length ? { selection, ids: added.map(node => node.id) } : null);
    if (!added.length) return ordinary;
    if (!previous) return appendConditionsAnd(root, added);
    const owned = new Set(previous.ids);
    const first = root.children.findIndex(node => owned.has(node.id));
    return { ...root, children: root.children.flatMap((node, index) =>
      index === first ? added : owned.has(node.id) ? [] : [node]) };
  }

  const groupPathPresent = (root: EditorGroup, expected: EditorCondition[]) =>
    root.kind === "and" && missingConditions(root, expected).length === 0;

  function sameGroupRule(left: EditorCondition, right: EditorCondition) {
    return left.column === right.column && left.op === right.op && left.value === right.value
      && left.negated === right.negated && left.searchScope === right.searchScope
      && left.sourceValues?.length === right.sourceValues?.length
      && (left.sourceValues?.every((value, i) => value === right.sourceValues?.[i]) ?? true);
  }

  function sameGroupRules(left: EditorCondition[], right: EditorCondition[]) {
    return left.length === right.length && left.every((node, i) => sameGroupRule(node, right[i]));
  }

  function verifiedGroupFilter(root: EditorGroup, filter: SavedGroupFilter, previous?: EditorCondition[] | null) {
    const nodes = groupRules(root, filter.ids);
    if (!nodes) return false;
    const expected = groupPathConditions(filter.selection.columns, filter.selection.path, () => "");
    if (previous) {
      // Only a fully owned path is independent of edits to ordinary rules.
      if (nodes.length === expected.length && nodes.every((node, i) =>
        node === previous[i] && Object.isFrozen(node) && Object.isFrozen(node.sourceValues))) return true;
      if (!sameGroupRules(nodes, previous)) return false;
    }
    // Manual rules may supply some predicates. Each owned ID needs its own match.
    for (const node of nodes) {
      const index = expected.findIndex(rule => sameGroupRule(node, rule));
      if (index < 0) return false;
      expected.splice(index, 1);
    }
    if (expected.length && !groupPathPresent(root, expected)) return false;
    protectGroupRules(nodes);
    return true;
  }

  function setTree(root: EditorGroup, keepOwners: boolean): void {
    groupFilter.set(null);
    editor.set({ root: normalizePeriods(root, keepOwners), foldedOnly: false });
  }

  const conditionTree = {
    subscribe: tree.subscribe,
    // Presets supply rules. Only workspace snapshots can restore panel selections.
    set: (root: EditorGroup) => setTree(root, false),
    update(update: (root: EditorGroup) => EditorGroup): void {
      const root = get(tree);
      const before = get(groupFilter);
      const previous = before && groupRules(root, before.ids);
      const next = update(root);
      if (next === root) return;
      const normalized = normalizePeriods(next, true);
      const current = get(groupFilter);
      if (current && !verifiedGroupFilter(normalized, current, before === current ? previous : null)) groupFilter.set(null);
      editor.set({ root: normalized, foldedOnly: false });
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

  function edit(visit: (node: EditorNode) => EditorNode): void {
    conditionTree.update(root => mapTree(root, visit));
  }

  function editGroup(id: string, change: (group: EditorGroup) => EditorGroup): void {
    edit(node => node.type === "group" && node.id === id ? change(node) : node);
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
  function filterByGroupPath(columns: string[], path: GroupSelection["path"], mode: "replace" | "narrow" = "replace"): void {
    const children = groupPathConditions(columns, path);
    if (!children.length) return;
    const current = get(groupFilter)?.selection;
    if (current) {
      const active = groupPathConditions(current.columns, current.path, () => "");
      if (sameGroupRules(active, children)) return;
      if (mode === "narrow") {
        if (groupPathPresent(get(tree), children)) return;
        // A restored path can belong to a different hierarchy or calendar granularity.
        const prefix = path.slice(0, current.path.length);
        if (!sameGroupRules(active, groupPathConditions(columns, prefix, () => ""))) makeGroupRulesEditable();
      }
    }
    const selection = copyGroupSelection(columns, path);
    conditionTree.update(root => applyGroupRules(root, children, selection));
  }

  /** Ungroup removes only this control's unchanged drilldown, never user Rules. */
  function clearGroupFilter(): void {
    const current = get(groupFilter);
    if (!current) return;
    groupFilter.set(null);
    conditionTree.update(root => withoutGroupRules(root, current));
  }

  function snapshotGroupFilter(): SavedGroupFilter | null {
    const current = get(groupFilter);
    return current && cloneGroupFilter(current);
  }

  /** Keep the selected predicates as ordinary editable investigation Rules. */
  function makeGroupRulesEditable(): void {
    groupFilter.set(null);
  }

  function restoreGroupFilter(snapshot: SavedGroupFilter | null | undefined): void {
    const selection = snapshot?.selection;
    if (!snapshot?.ids.length || !selection?.path.length || selection.path.length > MAX_GROUP_LEVELS
      || selection.path.length !== selection.columns.length || new Set(selection.columns).size !== selection.path.length
      || !verifiedGroupFilter(get(tree), snapshot)) {
      return groupFilter.set(null);
    }
    groupFilter.set(cloneGroupFilter(snapshot));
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
      ...groupNode(owned?.id),
      period: { owner: source, column, start, end },
      children: [bound("ge", start), bound("le", end)],
    };
    if (owned) editGroup(owned.id, () => range);
    else conditionTree.update(root => appendConditionsAnd(root, [range]));
  }

  function clearTimelineRange(): void {
    const period = activePeriod("timeline");
    if (period) removeNode(period.id);
  }

  function appendChild(groupId: string, child: EditorNode): void {
    editGroup(groupId, group => ({ ...group, collapsed: false, children: [...group.children, child] }));
  }

  function addCondition(groupId: string, column: string): void {
    appendChild(groupId, emptyCondition(column));
  }

  function addGroup(groupId: string): void {
    appendChild(groupId, groupNode());
  }

  function filterByFormat(columns: readonly string[], format: FormatDefinition, equals?: string): boolean {
    if (!columns.length) return false;
    const child: EditorFormatCondition = { type: "format", id: crypto.randomUUID(),
      columns: [...columns], format: cloneFormat(format), negated: false,
      ...(equals === undefined ? {} : { equals }) };
    return narrow([child]);
  }

  function patchFormatCondition(id: string, patch: Partial<Pick<EditorFormatCondition, "columns" | "format" | "equals" | "negated">>): void {
    edit(node => {
      if (node.type !== "format" || node.id !== id) return node;
      const next = { ...node, ...patch };
      if (patch.columns) next.columns = [...patch.columns];
      if (patch.format) next.format = cloneFormat(patch.format);
      return next;
    });
  }

  function patchTagCondition(id: string, patch: Partial<Pick<EditorTagCondition, "negated">>): void {
    edit(node => node.type === "tag" && node.id === id ? { ...node, ...patch } : node);
  }

  function addPatternSnippet(format: FormatDefinition): void {
    conditionTree.update(root => root.snippets?.some(snippet => sameFormatDefinition(snippet.format, format))
      ? root : { ...root, snippets: [...(root.snippets ?? []), patternSnippet(format)] });
  }

  function removePatternSnippet(id: string): void {
    conditionTree.update(root => ({ ...root, snippets: root.snippets?.filter(snippet => snippet.id !== id) }));
  }

  function editSiblings(id: string, change: (children: EditorNode[], index: number) => EditorNode[]): void {
    edit(node => {
      if (node.type !== "group") return node;
      const index = node.children.findIndex(child => child.id === id);
      if (index < 0) return node;
      const children = change(node.children, index);
      return children === node.children ? node : { ...node, children };
    });
  }

  function removeNode(id: string): void {
    editSiblings(id, children => children.filter(child => child.id !== id));
  }

  function moveNode(id: string, delta: -1 | 1): void {
    editSiblings(id, (children, index) => {
      const next = index + delta;
      if (next < 0 || next >= children.length) return children;
      const reordered = [...children];
      reordered[index] = children[next];
      reordered[next] = children[index];
      return reordered;
    });
  }

  function setGroupKind(id: string, kind: "and" | "or"): void {
    editGroup(id, group => group.kind === kind ? group : { ...group, kind });
  }

  function toggleCollapsed(id: string): void {
    editor.update(state => {
      const root = mapTree(state.root, node => node.type === "group" && node.id === id
        ? { ...node, collapsed: !node.collapsed } : node);
      return { root, foldedOnly: true };
    });
  }

  function patchCondition(id: string, patch: Partial<EditorCondition>): void {
    edit(node => {
      if (node.type !== "condition" || node.id !== id) return node;
      if (patch.op === "kind" && node.op !== "kind") {
        const value = patch.value ?? node.value;
        patch = { ...patch, value: isCellKind(value) ? value : "string", searchScope: undefined };
      }
      return {
        ...node, ...patch,
        ...(Object.hasOwn(patch, "value") ? { sourceValues: patch.sourceValues } : {}),
        id: node.id, type: "condition",
      };
    });
  }

  const patternSnippets = derived(ruleTree, root => root.snippets ?? []);
  const editableCondition = derived(ruleTree, conditionSource);
  // Equal queries can differ in how the next edit interprets or removes a rule.
  const ruleHistoryKey = derived([editableCondition, groupRuleIds, ruleTree], ([rules, groupIds, root]) => {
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
  // Resolve a column selection once, and only if a pattern uses it.
  const patternColumns: Readable<() => readonly string[]> = derived(
    [scope.columns ?? writable<readonly string[]>([]), scope.searchColumns ?? writable<readonly string[]>([])],
    ([columns, selected]) => {
      let targets = selected.length ? undefined : columns;
      return () => {
        if (!targets) {
          const known = new Set(columns);
          targets = selected.filter(column => known.has(column));
        }
        return targets;
      };
    },
  );
  let previousSource: ReturnType<typeof conditionSource> | undefined;
  const conditionPayload = derived([editableCondition, patternColumns], ([source, targets], set) => {
    if (source === previousSource && !source.patterns.length) return;
    previousSource = source;
    set(buildCondition(source, source.patterns.length ? targets() : []));
  }, null as ConditionNode | null);

  return { conditionTree, restoreViewConditions: (root: EditorGroup) => setTree(root, true),
    groupSelection, groupRuleIds, makeGroupRulesEditable,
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
      ...groupNode(), kind: value.kind, children,
      ...(Array.isArray(value.children) && value.children.length === 0 ? { literalEmpty: true as const } : {}),
    };
  }
  if (isFormatDefinition(value.format) && Array.isArray(value.columns)
    && value.columns.every(column => typeof column === "string")
    && (value.equals === undefined || typeof value.equals === "string")) {
    return { type: "format", id: crypto.randomUUID(), columns: [...value.columns],
      format: cloneFormat(value.format), negated: value.negated === true,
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
  return { ...rootGroup(), children: [converted] };
}
