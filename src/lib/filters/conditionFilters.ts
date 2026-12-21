import type { CellKind, Condition, Node } from "../generated/engine";
import type {
  EditorCondition,
  EditorGroup,
  EditorNode,
} from "../stores/condition";

/** Operators exposed by the cell context menu. */
export type FilterConditionOp = "eq" | "ne" | "contains";

const defaultId = (): string => crypto.randomUUID();

/** Adds constraints to the whole current expression without flattening OR groups. */
export function appendConditionsAnd(
  root: EditorGroup,
  children: EditorNode[],
  createId: () => string = defaultId,
): EditorGroup {
  if (children.length === 0) return root;
  if (root.kind === "and" || (root.children.length === 0 && !root.literalEmpty)) {
    return { ...root, kind: "and", children: [...root.children, ...children] };
  }
  const { snippets: _snippets, ...manualRoot } = root;
  return {
    type: "group", id: root.id, kind: "and", collapsed: false,
    ...(root.snippets ? { snippets: root.snippets } : {}),
    children: [{ ...manualRoot, id: createId() }, ...children],
  };
}

type LiteralOp = FilterConditionOp | "in";

function literalConditions(column: string, value: string, op: LiteralOp, kind?: CellKind): Condition[] {
  const rules: Condition[] = [{ column, op, values: [value], negated: false }];
  if (kind && op !== "contains") rules.push({ column, op: "kind", values: [kind], negated: op === "ne" });
  return rules;
}

export function exactMatch(column: string, value: string, kind?: CellKind): Node {
  const children = literalConditions(column, value, "eq", kind);
  return children.length === 1 ? children[0] : { kind: "and", children };
}

export function literalRules(column: string, value: string, op: LiteralOp, kind?: CellKind, createId = defaultId): EditorCondition[] {
  return literalConditions(column, value, op, kind).map(rule => ({
    type: "condition", id: createId(), column, op: rule.op, value: rule.values[0],
    ...(op === "contains" && !column ? { searchScope: true } : {}),
    exact: true, negated: rule.negated,
  }));
}

export function appendFilterCondition(
  root: EditorGroup,
  column: string,
  op: FilterConditionOp,
  value: string,
  kind?: CellKind,
  createId: () => string = defaultId,
): EditorGroup {
  const children = literalRules(column, value, op, kind, createId);
  // Exclude the pair only when both the text and the type match.
  if (op === "ne" && children.length > 1) {
    return appendConditionsAnd(root, [{ type: "group", kind: "or", id: createId(), collapsed: false, children }], createId);
  }
  return appendConditionsAnd(root, children, createId);
}
