import { exactValueLabel } from "./ipcValues.ts";

/** A literal annotation tag; the original search grammar has no backslash escapes. */
export function tagSearch(tag: string): string {
  if (/["\\%\x00-\x1f\x7f]/.test(tag) || tag.trim() !== tag) {
    return `@tag:${encodeURIComponent(tag)}`;
  }
  return `@tag:"${tag}"`;
}

export function tagLabel(tag: string): string {
  return exactValueLabel(tag, '(empty tag)');
}
