import { formatCount } from '../utils/formatCount.ts';
import { isTauri } from '@tauri-apps/api/core';
import { sep } from '@tauri-apps/api/path';
import type { ImportOptions, ImportReport } from '../types';

export const isCsvSource = (path: string) => /\.csv$/i.test(path);

export function importFileName(path: string): string {
  const slash = path.lastIndexOf('/');
  // Windows accepts both separators. Outside the desktop, fixtures can use either style.
  const backslash = !isTauri() || sep() === '\\' ? path.lastIndexOf('\\') : -1;
  return path.slice(Math.max(slash, backslash) + 1);
}

/** A new selection must never inherit a previous file's recovery choices. */
export const defaultImportOptions = (): ImportOptions => ({ encoding: 'auto', hasHeaders: true, recover: false });

export type ImportColumns = {
  sources: string[];
  excluded: NonNullable<ImportOptions['excludedColumns']>;
  check?: 'schema' | 'width';
};

export const importColumnCount = ({ sources, excluded, check }: ImportColumns) =>
  check ? 'Check columns' : `${sources.length - excluded.length}/${sources.length} columns`;

export function sameSources(a: readonly string[], b: readonly string[], allowResize = false) {
  return (allowResize || a.length === b.length)
    && a.every((name, index) => index >= b.length || name === b[index]);
}

export function recheckedSelection(selection: ImportColumns, sources: string[]): ImportColumns | undefined {
  const valid = sameSources(selection.sources, sources, selection.check === 'width')
    && selection.excluded.every(([index, name]) => sources[index] === name);
  if (!valid) return undefined;
  return { sources: sources.length === selection.sources.length ? selection.sources : sources, excluded: selection.excluded };
}

export function createColumnRecheck() {
  const resized = new Map<string[], Map<number | string, string[]>>();
  return (selection: ImportColumns, sources: string[]) => {
    const checked = recheckedSelection(selection, sources);
    const original = selection.sources;
    if (!checked || checked.sources === original) return checked;
    // The prefix already matched. Only the new width or appended names can differ.
    const variants = resized.get(original) ?? new Map<number | string, string[]>();
    resized.set(original, variants);
    const key = sources.length < original.length ? sources.length : JSON.stringify(sources.slice(original.length));
    checked.sources = variants.get(key) ?? sources;
    variants.set(key, checked.sources);
    return checked;
  };
}

export function withImportColumns(options: ImportOptions, columns?: ImportColumns): ImportOptions {
  return columns?.excluded.length ? { ...options, excludedColumns: columns.excluded } : options;
}

export const importNeedsAttention = (report: ImportReport | null | undefined): boolean => Boolean(report && (
  report.skippedRecords || report.repairedRecords || report.generatedColumns || report.unreadableTail || report.warnings?.length
));

export function shortSha(sha: string): string {
  return sha.slice(0, 8);
}

export function importReportSummary(report: ImportReport): string {
  const parts: string[] = [];
  if (report.skippedRecords) parts.push(`${report.skippedRecords.toLocaleString()} skipped`);
  if (report.repairedRecords) parts.push(`${report.repairedRecords.toLocaleString()} repaired`);
  if (report.generatedColumns) parts.push(`${formatCount(report.generatedColumns, 'column')} named`);
  if (report.unreadableTail) parts.push('unreadable remainder');
  if (report.warnings?.length) parts.push(...report.warnings);
  return parts.join(', ') || `${formatCount(report.importedRecords, 'row')} imported`;
}
