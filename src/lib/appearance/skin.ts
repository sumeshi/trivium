import type { FlagSymbol } from "../types";

export const FLAG_HINTS: Record<FlagSymbol, string> = {
  safe: "✓",
  suspicious: "?",
  critical: "!",
};

interface ConditionColorEntry {
  name: string;
  dark: string;
  light: string;
}

// Saved rules can contain palette colors from either theme.
const CONDITION_COLORS: ReadonlyArray<ConditionColorEntry> = [
  { name: "red", dark: "#4a2b2f", light: "#fbe4e4" },
  { name: "orange", dark: "#4a3323", light: "#fbe9db" },
  { name: "amber", dark: "#463d20", light: "#faf1d5" },
  { name: "green", dark: "#24402f", light: "#e2f3e8" },
  { name: "teal", dark: "#1f3b3b", light: "#dcf2f0" },
  { name: "blue", dark: "#26364f", light: "#e3ecfb" },
  { name: "purple", dark: "#362c4a", light: "#ece6fb" },
  { name: "pink", dark: "#472a3b", light: "#fbe4ef" },
];

export function displayRowColor(color: string | null | undefined): string | null {
  const normalized = color?.trim().toLowerCase();
  if (!normalized || !/^#(?:[a-f0-9]{3}|[a-f0-9]{6})$/.test(normalized)) return null;
  const entry = CONDITION_COLORS.find(
    (item) =>
      item.dark.toLowerCase() === normalized ||
      item.light.toLowerCase() === normalized
  );
  if (!entry) {
    return normalized;
  }
  return `var(--rule-${entry.name})`;
}
