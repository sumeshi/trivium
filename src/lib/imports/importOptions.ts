import { formatCount } from '../utils/formatCount.ts';
import { isTauri } from '@tauri-apps/api/core';
import { sep } from '@tauri-apps/api/path';
import type { ImportOptions, ImportPreview, ImportReport } from '../types';

export const isCsvSource = (path: string) => /\.csv$/i.test(path);

export function importFileName(path: string): string {
  const slash = path.lastIndexOf('/');
  // Windows accepts both separators. Outside the desktop, fixtures can use either style.
  const backslash = !isTauri() || sep() === '\\' ? path.lastIndexOf('\\') : -1;
  return path.slice(Math.max(slash, backslash) + 1);
}

/** A new selection must never inherit a previous file's recovery choices. */
export const defaultImportOptions = (): ImportOptions => ({ encoding: 'auto', hasHeaders: true, recover: false });

type ColumnLayout = { sources: string[]; csvHeaderWidth?: number };

export function columnLayout(sample: ImportPreview): ColumnLayout {
  const { columnSources: sources = [], csvHeaderWidth } = sample;
  return csvHeaderWidth === undefined ? { sources } : { sources, csvHeaderWidth };
}

export type ImportColumns = ColumnLayout & {
  excluded: NonNullable<ImportOptions['excludedColumns']>;
  check?: 'schema' | 'width';
};

export const importColumnCount = ({ sources, excluded, check }: ImportColumns) =>
  check ? 'Check columns' : `${sources.length - excluded.length}/${sources.length} columns`;

export function sameSources(a: ColumnLayout, b: ColumnLayout, allowResize = false) {
  return a.csvHeaderWidth === b.csvHeaderWidth
    && (allowResize || a.sources.length === b.sources.length)
    && a.sources.every((name, index) => index >= b.sources.length || name === b.sources[index]);
}

export function recheckedSelection(selection: ImportColumns, layout: ColumnLayout): ImportColumns | undefined {
  if (!sameSources(selection, layout, selection.check === 'width')
    || selection.excluded.some(([index, name]) => layout.sources[index] !== name)) return undefined;
  const sources = layout.sources.length === selection.sources.length ? selection.sources : layout.sources;
  return { ...layout, sources, excluded: selection.excluded };
}

export function createColumnRecheck() {
  const layouts = new Map<string, ColumnLayout[]>();
  return (selection: ImportColumns, sample: ImportPreview) => {
    const checked = recheckedSelection(selection, columnLayout(sample));
    if (!checked) return;
    // Recovery can split or merge layouts. Compare the resulting names without copying long JSON paths.
    const key = checked.sources[checked.sources.length - 1];
    const candidates = layouts.get(key) ?? [];
    const match = candidates.find(other => sameSources(other, checked));
    if (match) checked.sources = match.sources;
    else {
      candidates.push(checked);
      layouts.set(key, candidates);
    }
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
