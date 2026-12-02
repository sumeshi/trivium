import type { FlagSymbol } from "./types";

// フラグ記号（記号の単一ソース）
export const FLAG_HINTS: Record<FlagSymbol, string> = {
  safe: "✓",
  suspicious: "?",
  critical: "!",
};

// 条件色パレット。name は表示用の識別子で、
// definitions/themes の CSS 変数 --rule-<name> と対応する。
// 両テーマの hex は保存済み色の識別にも使うため維持する。
interface ConditionColorEntry {
  name: string;
  dark: string;
  light: string;
}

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

// 保存済み hex（dark/light のどちらで保存されたか不明）を UI 表示用の
// CSS 変数参照に変換する。パレット外の hex はそのまま返す。
// SQLite の colors 設定には hex のまま保存し、var(...) は保存しない。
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
