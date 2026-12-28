import { rootGroup } from "../stores/condition.ts";
import { appendConditionsAnd } from "./conditionFilters.ts";
import { columnLabelList } from "../columns/columnLabelFilter.ts";
import { previewLabel } from "../ipcValues.ts";
import { formatCount } from "../utils/formatCount.ts";
import type { ConditionNode, QueryFilters } from "../types";
import type { WorkspaceController } from "../workspace/controller";
import { FLAG_FILTER_VALUES, parseFlagFilter } from "./flagFilters.ts";
import { normalizeSearchText, sameColumnOrder, usesSearchScope } from "./searchScope.ts";

const operators: Record<string, string> = {
  eq: "=", kind: "type is", ne: "≠", gt: ">", lt: "<", ge: "≥", le: "≤",
  contains: "contains", startsWith: "starts with", endsWith: "ends with",
  regex: "matches regex", in: "is one of",
};
const flagNames: Record<string, string> = {
  safe: "Safe", suspicious: "Suspicious", critical: "Critical", none: "Unflagged",
};

type Preview = { shortened: boolean };
const PREVIEW_LENGTH = 512;

/** Avoid formatting large lists until the user requests the full details. */
export function valueListSummary(values: readonly string[]): string | undefined {
  if (values.length > 10 || (values.length > 1 && values.reduce((n, value) => n + value.length, 0) > PREVIEW_LENGTH)) {
    return formatCount(values.length, "value");
  }
}

function quote(value: string, preview?: Preview) {
  const text = preview ? previewLabel(value) : value;
  if (preview && text !== value) preview.shortened = true;
  return JSON.stringify(text);
}

export function describeCondition(
  node: ConditionNode | null, labels: ReadonlyMap<string, string>, searchColumns: readonly string[] = [],
  preview?: Preview,
): string {
  if (!node) return "";
  if ("children" in node) {
    if (!node.children.length) return node.kind === "and" ? "Matches all rows" : "Matches no rows";
    const children = node.children.map((child) => describeCondition(child, labels, searchColumns, preview));
    if (children.length === 1) return children[0];
    return `(${children.join(` ${node.kind.toUpperCase()} `)})`;
  }
  if ("format" in node) {
    const all = node.columns.length > 0 && node.columns.length === labels.size
      && sameColumnOrder(node.columns, [...labels.keys()]);
    const pattern = all ? `${node.format.name} (all data columns)`
      : `${columnLabelList(node.columns, labels) || "No columns"} matches ${node.format.name}`;
    const expression = node.equals === undefined ? pattern : `${pattern} = ${quote(node.equals, preview)}`;
    return node.negated ? `NOT (${expression})` : expression;
  }
  if ("tag" in node) {
    const expression = `Tag is ${quote(node.tag, preview)}`;
    return node.negated ? `NOT (${expression})` : expression;
  }
  let column: string;
  if (node.column) column = columnLabelList([node.column], labels);
  else if (node.op === "contains") column = "Any search column";
  else if ((searchColumns.length || labels.size) === 1) column = "Search column";
  else column = searchColumns.length ? "Search columns joined with spaces" : "All columns joined with spaces in source order";
  const summary = preview && valueListSummary(node.values);
  if (preview && summary) preview.shortened = true;
  const values = summary ?? node.values.map(value => quote(value, preview)).join(", ");
  const value = node.op === "in" && !summary ? `[${values}]` : values;
  const expression = `${column} ${operators[node.op] ?? node.op} ${value}`;
  return node.negated ? `NOT (${expression})` : expression;
}

export type SummaryField = { label: string; value: string; fullValue?: () => string };

export function summaryField(label: string, text: string, fullValue?: () => string): SummaryField {
  const value = previewLabel(text).replace(/\r\n?|[\n\u2028\u2029]/g, " ");
  if (fullValue || value !== text) return { label, value, fullValue: fullValue ?? (() => text) };
  return { label, value };
}

export interface AppliedFilterDescription {
  filters: SummaryField[];
  active: boolean;
  text: string;
}

/** Search scope alone does not hide rows; all four flag selections are unrestricted. */
export function describeAppliedFilters(
  filters: QueryFilters, labels: ReadonlyMap<string, string>, qualified = false,
): AppliedFilterDescription {
  const result: AppliedFilterDescription["filters"] = [];
  const { condition } = filters;
  const hasSearch = Boolean(normalizeSearchText(filters.search));
  if (hasSearch) result.push(summaryField("Search", filters.search));
  if (usesSearchScope(filters.search, condition, qualified)) {
    result.push(summaryField("Search in", columnLabelList(filters.searchColumns, labels) || "All data columns"));
  }
  const selectedFlags = parseFlagFilter(filters.flagFilter);
  if (selectedFlags && selectedFlags.length < FLAG_FILTER_VALUES.length) {
    result.push({ label: "Flags", value: selectedFlags.map((flag) => flagNames[flag]).join(" + ") || "No rows" });
  }
  if (filters.bookmarkedOnly) result.push({ label: "Bookmarks", value: "Bookmarked rows only" });
  const emptyRoot = condition && "children" in condition && condition.kind === "and" && !condition.children.length;
  if (condition && !emptyRoot) {
    const preview = { shortened: false };
    const rules = describeCondition(condition, labels, filters.searchColumns, preview);
    result.push(summaryField("Rules", rules,
      preview.shortened ? () => describeCondition(condition, labels, filters.searchColumns) : undefined));
  }
  return { filters: result, active: result.length > 0,
    text: result.length ? result.map(({ label, value }) => `${label}: ${value}`).join("  /  ") : "No filters applied" };
}

/** Clear investigation filters without altering columns, sorting or evidence annotations. */
export function clearFilterInputs(workspace: Pick<WorkspaceController,
  "search" | "searchColumns" | "flagFilter" | "bookmarkedOnly" | "conditionTree">): void {
  workspace.search.set("");
  workspace.searchColumns.set([]);
  workspace.flagFilter.set("all");
  workspace.bookmarkedOnly.set(false);
  workspace.conditionTree.set(rootGroup());
}

/** Adding a new rule narrows an existing OR group once the value is entered. */
export function appendEmptyColumnRule(tree: import("../stores/condition").EditorGroup, column: string): {
  tree: import("../stores/condition").EditorGroup; ruleId: string;
} {
  const ruleId = crypto.randomUUID();
  const rule: import("../stores/condition").EditorCondition = {
    type: "condition", id: ruleId, column, op: "contains", value: "", negated: false,
  };
  return { tree: appendConditionsAnd(tree, [rule]), ruleId };
}
