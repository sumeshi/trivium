export const unixModes = [
  ['unix', 'Unix seconds'],
  ['unix_ms', 'Unix milliseconds'],
  ['unix_us', 'Unix microseconds'],
  ['unix_ns', 'Unix nanoseconds'],
] as const;

export function isUnixFormat(pattern?: string | null) {
  return unixModes.some(([id]) => id === pattern);
}
