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

export type ImportColumns = { total: number | null; excluded: NonNullable<ImportOptions['excludedColumns']> };

export const importColumnCount = ({ total, excluded }: ImportColumns) =>
  total === null ? 'Check columns' : `${total - excluded.length}/${total} columns`;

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
