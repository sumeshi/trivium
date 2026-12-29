import { previewPrefix } from '../ipcValues.ts';

export type DecodeFormat = 'base64' | 'base64-parts' | 'percent';

export function isDecodeFormat(value: unknown): value is DecodeFormat {
  return value === 'base64' || value === 'base64-parts' || value === 'percent';
}

function readable(text: string): string | null {
  // Keep tabs and line breaks, but leave binary values in their source form.
  return text && !/[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]/.test(text) ? text : null;
}

function looksUtf16LE(bytes: Uint8Array): boolean {
  if (bytes[0] === 0xff && bytes[1] === 0xfe) return true;
  // PowerShell's EncodedCommand often has no BOM. Require a strong ASCII pattern.
  let pairs = 0;
  for (let i = 0; i + 1 < bytes.length; i += 2) {
    if (bytes[i] >= 32 && bytes[i] <= 126 && bytes[i + 1] === 0) pairs++;
  }
  return pairs >= 2 && pairs >= Math.floor(bytes.length / 2) * 0.75;
}

function base64(token: string, truncated: boolean): string | null {
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(token)) return null;
  // A preview can end within a quartet or a multibyte character. Only emit complete bytes and characters.
  const partial = truncated && !token.endsWith('=');
  if (partial && token.length % 4 === 1) token = token.slice(0, -1);
  if (truncated && token.endsWith('=') && token.length % 4 === 3) token += '=';
  try {
    const raw = atob(token);
    if (!partial) {
      const canonical = btoa(raw);
      if (token !== canonical && token !== canonical.replace(/=+$/, '')) return null;
    }
    const bytes = new Uint8Array(raw.length);
    for (let i = 0; i < raw.length; i++) bytes[i] = raw.charCodeAt(i);
    const decoder = new TextDecoder(looksUtf16LE(bytes) ? 'utf-16le' : 'utf-8', { fatal: true });
    return readable(decoder.decode(bytes, { stream: partial }));
  } catch {
    return null;
  }
}

function embeddedCandidate(token: string, before = '', after = ''): boolean {
  // Skip assignment names and tokens attached to a path or identifier.
  if (/[\\_-]/.test(before) || /[\w+\/=\\-]/.test(after)) return false;
  // Ordinary short words like "User" also decode to valid UTF-8.
  if (token.length < 4) return false;
  return /[\d+/=]/.test(token) || (token.length >= 6 && /[A-Z]/.test(token) && /[a-z]/.test(token));
}

function percent(run: string, partial: boolean): string | null {
  try {
    if (!partial) return readable(decodeURIComponent(run));
    // A preview can end inside either a %HH escape or a multi-byte character.
    const bytes = new Uint8Array(Math.floor(run.length / 3));
    for (let i = 0; i < bytes.length; i++) bytes[i] = parseInt(run.slice(3 * i + 1, 3 * i + 3), 16);
    const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
    return readable(decoder.decode(bytes, { stream: true }));
  } catch {
    return null;
  }
}

const PREVIEW_LIMIT = 64 * 1024;

/** Row details can hold a full record. Bound decoding and mark any shortened display. */
export function decodeText(value: string, format: DecodeFormat, truncated = false): string | null {
  if (!value) return null;
  if (value.length <= PREVIEW_LIMIT) return decode(value, format, truncated);
  const prefix = decode(previewPrefix(value, PREVIEW_LIMIT), format, true);
  return prefix === null ? null : prefix + '…';
}

function decode(value: string, format: DecodeFormat, truncated: boolean): string | null {
  if (format === 'base64') {
    const token = value.trim();
    const decoded = base64(token, truncated && value.endsWith(token));
    return decoded === null ? null : value.replace(token, () => decoded);
  }

  const escapes = truncated ? /(?:%[\da-f]{2})+(?:%[\da-f]?$)?/gi : /(?:%[\da-f]{2})+/gi;
  const pattern = format === 'percent' ? escapes : /[A-Za-z0-9+/]+={0,2}/g;
  const result = value.replace(pattern, (token, start: number) => {
    const end = start + token.length;
    const partial = truncated && end === value.length;
    if (format === 'percent') return percent(token, partial) ?? token;
    if (!embeddedCandidate(token, value[start - 1], value[end])) return token;
    return base64(token, partial) ?? token;
  });
  return result === value ? null : result;
}
