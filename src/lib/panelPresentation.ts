import type { TimeSpan } from "./types";

export const INITIAL_SPAN_COUNT = 20;
type SpanRank = Pick<TimeSpan, "count" | "duration_nanos">;

// Durations are unsigned decimal integers from the engine, with no leading zeros.
function longestFirst(a: SpanRank, b: SpanRank) {
  const left = a.duration_nanos, right = b.duration_nanos;
  return right.length - left.length || (left === right ? 0 : left > right ? -1 : 1);
}

export function rankedSpans<T extends SpanRank>(
  spans: readonly T[], mode: "count" | "duration" | "time" = "count", firstPageOnly = false
): readonly T[] {
  const limit = firstPageOnly ? INITIAL_SPAN_COUNT : spans.length;
  if (mode === "time") return limit < spans.length ? spans.slice(0, limit) : spans;
  const compare = mode === "duration" ? longestFirst : (a: T, b: T) => b.count - a.count;
  const ranked = spans.slice(0, limit).sort(compare);
  for (let i = limit; i < spans.length; i++) {
    const span = spans[i];
    if (compare(span, ranked[limit - 1]) >= 0) continue;
    const index = ranked.findIndex(other => compare(span, other) < 0);
    ranked.splice(index, 0, span);
    ranked.pop();
  }
  return ranked;
}

/** Consume the engine's exact duration without interpreting source timestamps. */
export function durationNanos(span: Pick<TimeSpan, "duration_nanos">): bigint {
  return BigInt(span.duration_nanos);
}

export function durationLabel(nanos: bigint): string {
  if (nanos === 0n) return "0s";
  if (nanos < 1_000n) return `${nanos}ns`;
  if (nanos < 1_000_000n) return `${Number(nanos) / 1_000}µs`;
  if (nanos < 1_000_000_000n) return `${Number(nanos) / 1_000_000}ms`;
  const seconds = nanos / 1_000_000_000n;
  const fraction = (nanos % 1_000_000_000n).toString().padStart(9, "0").replace(/0+$/, "");
  const days = seconds / 86_400n;
  const hours = seconds % 86_400n / 3_600n;
  const minutes = seconds % 3_600n / 60n;
  const remaining = seconds % 60n;
  return [
    days ? `${days}d` : "",
    hours ? `${hours}h` : "",
    minutes ? `${minutes}m` : "",
    remaining || fraction ? `${remaining}${fraction ? `.${fraction}` : ""}s` : "",
  ].filter(Boolean).join(" ");
}
