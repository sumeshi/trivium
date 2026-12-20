type Parent = { id: string; children: string[] };

export function incompleteParents<T extends Parent>(parents: T[] | undefined, fields: string[]): T[] {
  if (!parents?.length) return [];
  const included = new Set(fields);
  // Children precede ancestors, so each omitted field also hides its enclosing objects.
  return parents.filter(({ id, children }) => {
    if (children.length && children.every(child => included.has(child))) return false;
    return included.delete(id);
  });
}
