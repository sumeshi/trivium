import type {
  EditorCondition,
  EditorGroup,
  EditorNode,
} from "../stores/condition";

/** Operators exposed by the cell context menu. */
export type FilterConditionOp = "eq" | "ne" | "contains";

const defaultId = () => crypto.randomUUID();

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

/** Keep cell text literal, including quotes, whitespace and search operators. */
export function appendFilterCondition(
  root: EditorGroup,
  column: string,
  op: FilterConditionOp,
  value: string,
  createId: () => string = defaultId
): EditorGroup {
  const condition: EditorCondition = {
    type: "condition",
    id: createId(),
    column,
    op,
    value,
    ...(op === "contains" && !column ? { searchScope: true } : {}),
    exact: true,
    negated: false,
  };

  return appendConditionsAnd(root, [condition], createId);
}
