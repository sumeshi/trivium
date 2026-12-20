import type { JsonParent } from "../types";

export function incompleteParents<T extends JsonParent>(parents: T[] | undefined, fields: string[]): T[] {
  if (!parents?.length) return [];
  const included = new Set(fields);
  // Children precede ancestors, so each omitted field also hides its enclosing objects.
  return parents.filter(({ id, children, partial }) => {
    if (!partial && children.every(child => included.has(child))) return false;
    return included.delete(id);
  });
}
