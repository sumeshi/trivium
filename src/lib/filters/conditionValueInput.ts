import type { ColumnKind, CompareOp } from "../types";
import type { ConditionValuesValidation, ValidateConditionValuesArgs } from "../backend";

type ConditionValueCheckInput = ValidateConditionValuesArgs;
export type ConditionValueCheckResult = ConditionValuesValidation;
export type ConditionValueCheckState =
  | { status: "idle" }
  | { status: "checking" }
  | { status: "checked"; result: ConditionValueCheckResult }
  | { status: "unavailable"; error: unknown };

export function isOrderedCondition(op: CompareOp): boolean {
  return op === "gt" || op === "ge" || op === "lt" || op === "le";
}

/** Formatting help follows the evaluator: equality/membership remain text. */
export function conditionValueHelp(kind: ColumnKind, op: CompareOp, exact = false) {
  if (op === "kind") return {
    placeholder: "Source type",
    hint: "Matches the source type of each cell.",
  };
  if (op === "regex") return {
    placeholder: "e.g. (?i)error|failed",
    hint: "Regular expression (Rust syntax); (?i) ignores case.",
  };
  if (isOrderedCondition(op) && kind === "datetime") return {
    placeholder: "2026-11-12T09:30:00.123456789Z",
    hint: "Use a year-first date (-, /, or .) or an English month with a four-digit year. Both support date-only values. Use up to 9 fractional digits after a dot or comma. Zones include Z, UTC, GMT and ±HH:mm or ±HHmm. The default is UTC.",
  };
  if (isOrderedCondition(op) && (kind === "int" || kind === "float")) return {
    placeholder: kind === "int" ? "e.g. 18446744073709551615" : "e.g. 1.5 or 1e3",
    hint: "Exact numbers; integers, decimals and exponents keep their precision.",
  };
  if (op === "in") return {
    placeholder: exact ? "One exact source value" : "a, b, c",
    hint: exact
      ? "One exact source value; commas are part of it. Editing switches to a comma-separated list."
      : "Comma-separated text values. Each value is matched literally.",
  };
  if (op === "eq" || op === "ne") return {
    placeholder: "Exact text value",
    hint: kind === "datetime"
      ? "Exact text comparison: timezone spelling and fractional digits must match the source. Use <, ≤, > or ≥ for time comparison."
      : "Exact text comparison; spelling is preserved.",
  };
  if (isOrderedCondition(op)) return {
    placeholder: "Number or timestamp",
    hint: "Ordered comparisons accept exact numbers or timestamps.",
  };
  return { placeholder: "Text to match", hint: "Case-insensitive text match; dates and numbers are searched as text." };
}

export function needsConditionCheck({ op, values }: ConditionValueCheckInput): boolean {
  return values.length === 0 || isOrderedCondition(op) || op === "regex" || op === "kind";
}

/** Debounce parser-only IPC and discard every superseded/disposed response. */
export function createConditionValueChecker(options: {
  validate: (input: ConditionValueCheckInput) => Promise<ConditionValueCheckResult>;
  publish: (state: ConditionValueCheckState) => void;
  delay?: number;
}) {
  let generation = 0;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let disposed = false;
  const clear = () => { if (timer) clearTimeout(timer); timer = null; };
  return {
    schedule(input: ConditionValueCheckInput) {
      if (disposed) return;
      const ticket = ++generation;
      clear();
      if (!input.values.length) {
        options.publish({ status: "checked", result: { valid: false, values: [] } });
        return;
      }
      if (!needsConditionCheck(input)) {
        options.publish({ status: "idle" });
        return;
      }
      const snapshot = { ...input, values: [...input.values] };
      options.publish({ status: "checking" });
      timer = setTimeout(async () => {
        timer = null;
        try {
          const result = await options.validate(snapshot);
          if (!disposed && ticket === generation) options.publish({ status: "checked", result });
        } catch (error) {
          if (!disposed && ticket === generation) options.publish({ status: "unavailable", error });
        }
      }, options.delay ?? 200);
    },
    dispose() { disposed = true; generation += 1; clear(); },
  };
}
