import { isDecodeFormat, decodeText, type DecodeFormat } from './decode.ts';
import type { Cell } from '../types';
import { displayText } from '../ipcValues.ts';
import { formatTimelineNanos, parseTimelineNanos } from '../analysis/timelineRange.ts';

export type UtcOffset = `${'+' | '-'}${string}`;
type DateDisplayFormat = 'iso' | UtcOffset;
export type ColumnDisplayFormat = DateDisplayFormat | DecodeFormat;

export const decodeLabels: Record<DecodeFormat, string> = {
  base64: 'Base64',
  'base64-parts': 'Base64 in text',
  percent: 'Percent encoding',
};

export function columnUtcOffset(format?: ColumnDisplayFormat | 'original'): UtcOffset | null {
  return !format || format === 'original' || format === 'iso' || isDecodeFormat(format) ? null : format;
}

export function columnBadge(format?: ColumnDisplayFormat) {
  if (!format || format === 'iso') return;
  return isDecodeFormat(format)
    ? { text: format === 'percent' ? '%' : 'Base64', title: decodeLabels[format] }
    : { text: format, title: `UTC${format}` };
}

export interface FormattedCell { text: string; decoded?: string; error?: string }
const cache = new WeakMap<Cell, { format: ColumnDisplayFormat; result: FormattedCell }>();

function offsetMinutes(value: string): number {
  const minutes = Number(value.slice(1, 3)) * 60 + Number(value.slice(4));
  return value.startsWith('-') ? -minutes : minutes;
}

export function isColumnDisplayFormat(value: unknown): value is ColumnDisplayFormat {
  if (value === 'iso' || isDecodeFormat(value)) return true;
  if (typeof value !== 'string' || value.length !== 6 || !/^[+-]\d{2}:[0-5]\d$/.test(value) || value === '-00:00') return false;
  const minutes = offsetMinutes(value);
  return minutes >= -12 * 60 && minutes <= 14 * 60;
}

function offsetLabel(minutes: number): UtcOffset {
  const absolute = Math.abs(minutes);
  const hours = String(Math.floor(absolute / 60)).padStart(2, '0');
  const remainder = String(absolute % 60).padStart(2, '0');
  return `${minutes < 0 ? '-' : '+'}${hours}:${remainder}`;
}

export const UTC_OFFSETS = [
  ...Array.from({ length: 27 }, (_, index) => (index - 12) * 60),
  -570, -210, -150, 210, 270, 330, 345, 390, 525, 570, 630, 765, 825,
].sort((left, right) => left - right).map(offsetLabel);

function fractionalDigits(source: string): number {
  return /\d{1,2}:\d{1,2}:\d{1,2}[.,](\d{1,9})(?!\d)/.exec(source)?.[1].length ?? 0;
}

function formatInZone(nanos: bigint, format: DateDisplayFormat, precision = 0): string {
  const shifted = format === 'iso' ? nanos : nanos + BigInt(offsetMinutes(format)) * 60_000_000_000n;
  let text = formatTimelineNanos(shifted);
  if (precision > 0) {
    const [whole, fraction = ''] = text.split('.');
    text = `${whole}.${fraction.padEnd(precision, '0')}`;
  }
  return `${text}${format === 'iso' ? 'Z' : format}`;
}

/** Display a canonical analysis timestamp using the column's presentation. */
export function formatDateTimeInColumn(value: string, format?: ColumnDisplayFormat): string {
  if (!format || isDecodeFormat(format)) return value;
  const nanos = parseTimelineNanos(value);
  return nanos === null ? value : formatInZone(nanos, format, fractionalDigits(value));
}

/** Presentation only. Source text remains the copy, filter and export value. */
export function formatColumnCell(cell: Cell | null | undefined, format: ColumnDisplayFormat = 'iso'): FormattedCell {
  if (!cell) return { text: '' };
  const previous = cache.get(cell);
  if (previous?.format === format) return previous.result;
  const original = displayText(cell);
  let result: FormattedCell;
  if (cell.kind === 'null' || cell.kind === 'missing') {
    result = { text: original };
  } else if (isDecodeFormat(format)) {
    const decoded = cell.kind === 'string' ? decodeText(cell.text ?? '', format, cell.truncated) : null;
    const text = decoded === null ? original : displayText({ ...cell, text: decoded });
    result = { text: cell.truncated ? text + '…' : text, decoded: decoded ?? undefined };
  } else if (cell.datetime_nanos != null) {
    try {
      const precision = cell.datetime_fraction_digits ?? fractionalDigits(original);
      const iso = formatInZone(BigInt(cell.datetime_nanos), format, precision);
      result = /^\d{4}-\d{2}-\d{2}T/.test(iso)
        ? { text: iso }
        : { text: original, error: 'Timestamp is outside the display range.' };
    } catch {
      result = { text: original, error: 'Timestamp is outside the display range.' };
    }
  } else if (cell.truncated) {
    result = { text: `${original}…`, error: 'Timestamp preview is truncated.' };
  } else if (/^\p{White_Space}*$/u.test(cell.text ?? '')) {
    result = { text: cell.text ?? '' };
  } else {
    result = { text: original, error: 'Unrecognized timestamp.' };
  }
  cache.set(cell, { format, result });
  return result;
}

