import type * as Wire from "./generated/engine";

// Wire shapes are generated from Rust; refinements express UI enums.
export type ImportOptions = Wire.ImportOptions;
export type ImportReport = Wire.ImportReport;
export type JsonParent = Wire.JsonParent;
export type ImportPreview = Wire.ImportPreview;
export type TextEncoding = Wire.TextEncoding;
export type ProjectListing = Wire.ProjectListing;
export type ProjectSummary = Wire.ProjectSummary;
export type FlagSymbol = "safe" | "suspicious" | "critical";
export type CellKind = Wire.CellKind;
/** Source integers and timestamps stay in text, never JavaScript Number. */
export type Cell = Wire.Cell;
export type ProjectRow = Omit<Wire.ProjectRow, "cells"> & { cells: Record<string, Cell> };
export type FlagEntry = Wire.FlagEntry;
export type FlagFilterSelection = FlagSymbol | "none";
/** Multiple selected flags use canonical pipe-separated tokens. */
export type FlagFilterValue = "all" | "empty" | FlagFilterSelection |
  `${FlagFilterSelection}|${string}`;
export type CompareOp = Wire.Op;
export type ConditionNode = Wire.Node;
/** Normalized UI query; omission/null remain supported in the wire input. */
export type QueryFilters = { [K in keyof Required<Wire.QueryFilters>]:
  K extends "condition" ? Exclude<Wire.QueryFilters[K], undefined> : NonNullable<Wire.QueryFilters[K]>
} & { flagFilter: FlagFilterValue };
export type QuerySpec = QueryFilters & { sortKey: Wire.QuerySpec["sortKey"]; sortDirection: "asc" | "desc" };
/** Invalid stored IOC flags stay visible until the user corrects them. */
export type IocEntry = Wire.IocEntry & { id?: string };
export type ColumnKind = "null" | "int" | "float" | "datetime" | "string";
export type PresetFilters = Omit<QueryFilters, "condition">;
export interface PresetSettings {
  name?: string | null;
  condition?: ConditionNode | null;
  patterns?: Wire.FormatDefinition[];
  hiddenColumns: string[];
  sortKey?: string | null;
  sortDirection?: "asc" | "desc" | null;
  columnOrder?: string[];
  columnWidths?: Record<string, number>;
  filters?: PresetFilters;
}
export interface PresetData extends PresetSettings {
  version: string;
  unknown_columns: string[];
}
export type LoadProjectResponse = Omit<Wire.LoadProjectResponse,
  "project" | "column_max_chars" | "column_kinds" | "inferred_column_kinds" | "iocs"> & {
  project: ProjectSummary;
  column_max_chars: Record<string, number>;
  column_kinds: Record<string, ColumnKind>;
  inferred_column_kinds?: Record<string, ColumnKind>;
  iocs: IocEntry[];
};
export type ViewState = Omit<Wire.ViewState,
  "condition" | "flagFilter" | "sortDirection" | "columnWidths"> & {
  condition: Record<string, unknown> | null;
  flagFilter: FlagFilterValue;
  sortDirection: "asc" | "desc";
  columnWidths: Record<string, number>;
};
export type LoadViewStateResult = Omit<Wire.ViewStateLoad, "state"> & {
  state: ViewState | null;
};
export type ValueCount = Wire.ValueCount;
export type ColumnStats = Omit<Wire.ColumnStats, "kind"> & { kind: ColumnKind };
export type HistogramBucket = Wire.HistogramBucket;
export type Histogram = Omit<Wire.Histogram, "kind"> & { kind: ColumnKind };
export type TimeSpan = Wire.TimeSpan;
export type TimeAnalysis = Wire.TimeAnalysis;
export type GroupTreeNode = Omit<Wire.GroupTreeNode, "value" | "children"> & {
  value: unknown;
  children: GroupTreeNode[];
};
export type GroupTreeResponse = Omit<Wire.GroupTreeResponse, "nodes"> & { nodes: GroupTreeNode[] };
export type BulkCount = Pick<Wire.BulkCount, "count" | "previewToken">;
export type BulkApplied = Pick<Wire.BulkApplied, "updated">;
export type JobInfo = Wire.JobInfo;
export type JobProgress = Wire.JobProgress;
