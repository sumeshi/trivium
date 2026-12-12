import type * as Wire from "./generated/engine";

// Wire shapes are generated from Rust; refinements express UI enums.
export type ColumnMeta = Wire.ColumnMeta;
export type ImportOptions = Wire.ImportOptions;
export type ImportReport = Wire.ImportReport;
export type ImportPreview = Wire.ImportPreview;
export type TextEncoding = Wire.TextEncoding;
export type ProjectListing = Wire.ProjectListing;
export type ProjectMeta = Wire.ProjectMeta;
export type ProjectSummary = Omit<Wire.ProjectSummary, "meta"> & { meta: ProjectMeta };
export type FlagSymbol = "safe" | "suspicious" | "critical";
export type CellKind = "string" | "int" | "float" | "bool" | "array" | "object" | "null" | "missing";
/** Source integers and timestamps stay in text, never JavaScript Number. */
export type Cell = Omit<Wire.Cell, "kind"> & { kind: CellKind };
export type ProjectRow = Omit<Wire.ProjectRow, "cells"> & { cells: Record<string, Cell> };
export type FlagEntry = Wire.FlagEntry;
export type FlagFilterSelection = FlagSymbol | "none";
/** Multiple selected flags use canonical pipe-separated tokens. */
export type FlagFilterValue = "all" | FlagFilterSelection |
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
export type ColorRule = Wire.ColorRule;
export type PresetFilters = Omit<QueryFilters, "condition">;
export interface PresetData {
  name?: string | null;
  condition?: ConditionNode | null;
  hiddenColumns: string[];
  sortKey: string | null;
  sortDirection: "asc" | "desc" | null;
  columnOrder?: string[];
  columnWidths?: Record<string, number>;
  filters?: PresetFilters;
  unknown_columns: string[];
}
export type LoadProjectResponse = Omit<Wire.LoadProjectResponse,
  "project" | "column_max_chars" | "column_kinds" | "iocs"> & {
  project: ProjectSummary;
  column_max_chars: Record<string, number>;
  column_kinds: Record<string, ColumnKind>;
  iocs: IocEntry[];
};
export type ViewState = Omit<Wire.ViewState,
  "condition" | "flagFilter" | "sortDirection" | "columnWidths" | "groupPanel"> & {
  condition: Record<string, unknown> | null;
  flagFilter: FlagFilterValue;
  sortDirection: "asc" | "desc";
  columnWidths: Record<string, number>;
  groupPanel?: import("./grouping").SavedGroupPanel;
};
export type LoadViewStateResult = Omit<Wire.ViewStateLoad, "state" | "status"> & {
  state: ViewState | null;
  status: "ok" | "missing" | "unreadable" | "newer";
};
export type ValueCount = Wire.ValueCount;
export type ColumnStats = Omit<Wire.ColumnStats, "kind"> & { kind: ColumnKind };
export type HistogramBucket = Wire.HistogramBucket;
export type Histogram = Omit<Wire.Histogram, "kind"> & { kind: ColumnKind };
export type TimeSpan = Wire.TimeSpan;
export type TimeAnalysis = Wire.TimeAnalysis;
export interface SurroundingRows { rows: ProjectRow[]; offset: number; total: number }
export type GroupTreeNode = Omit<Wire.GroupTreeNode, "value" | "children"> & {
  value: unknown;
  children: GroupTreeNode[];
};
export type GroupTreeResponse = Omit<Wire.GroupTreeResponse, "nodes"> & { nodes: GroupTreeNode[] };
export type BulkCount = Wire.BulkCount;
export type BulkApplied = Pick<Wire.BulkApplied, "updated">;
export type JobKind = Wire.JobKind;
export type JobInfo = Wire.JobInfo;
export type JobProgress = Wire.JobProgress;
