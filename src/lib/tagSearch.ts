/** A literal annotation tag; the original search grammar has no backslash escapes. */
export function tagSearch(tag: string): string {
  if (/["\\%\x00-\x1f\x7f]/.test(tag) || tag.trim() !== tag) {
    return `@tag:${encodeURIComponent(tag)}`;
  }
  return `@tag:"${tag}"`;
}

export function tagLabel(tag: string): string {
  const emptyLabel = '(empty tag)';
  if (!tag) return emptyLabel;
  if (tag === emptyLabel || tag.trim() !== tag || /^"|[\x00-\x1f]/.test(tag)) {
    return JSON.stringify(tag);
  }
  return tag;
}
