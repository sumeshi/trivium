import { exactValueLabel } from "../ipcValues.ts";
import { fitsSearchLimit, MAX_SEARCH_BYTES } from "./searchScope.ts";

/** Empty or oversized search operands require an exact tag rule. */
export function tagSearch(tag: string): string | null {
  if (!tag || tag.length > MAX_SEARCH_BYTES) return null;
  const encoded = /["\\%\x00-\x1f\x7f]/.test(tag) || tag.trim() !== tag;
  const query = encoded ? `@tag:${encodeURIComponent(tag)}` : `@tag:"${tag}"`;
  return fitsSearchLimit(query) ? query : null;
}

export function tagLabel(tag: string): string {
  return exactValueLabel(tag, '(empty tag)');
}
