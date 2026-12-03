import type * as Wire from "./generated/engine";
import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import type { UnlistenFn } from "@tauri-apps/api/event";
import { queueHiddenColumnWrite, waitForHiddenColumnWrites } from "./hiddenColumnWrites.ts";
import { forgetAnnotationWrites, queueAfterAnnotationWrites, queueAnnotationRead, queueAnnotationWrite, waitForAnnotationWrites } from "./annotationWrites.ts";
import type { AnnotationReadLabel } from "./annotationWrites";
import type { FormatDefinition, FormatCatalogEntry } from "./formats";
import type { ExtractBackend, ExtractPayload } from "./extractTypes";
import type { NearbyIntent } from "./nearbyEvents";
import { markAnnotationsChanged, markBulkAnnotationsChanged, forgetAnnotationVersion } from "./annotationVersions.ts";
import { acceptSave, trackAcceptedSave } from "./saveDrain.ts";
import { waitForWorkspaceSave } from "./workspaceSession.ts";
import { applyBulkAnnotation } from "./bulkAnnotation.ts";
import { BulkUndoRejectedError, importSourceErrorMessage, isBulkUndoRejected, isJobCancelled } from "./errors.ts";
import { IocRuleSourceError, isIocRuleSourceError, persistAndApplyIocRule, type ApplyIocRuleArgs, type IocApplyProgress, type IocApplyResult } from "./iocRules.ts";
import type {
  CellKind,
  ColorRule,
  ConditionNode,
  FlagFilterValue,
  IocEntry,
  BulkApplied,
  BulkCount,
  ColumnStats,
  GroupTreeResponse,
  Histogram,
  JobInfo,
  JobProgress,
  LoadProjectResponse,
  LoadViewStateResult,
  PresetData,
  PresetFilters,
  QuerySpec,
  TimeAnalysis,
  SurroundingRows,
  ProjectRow,
  ProjectSummary,
  ViewState,
  ImportOptions,
  ImportPreview,
} from "./types";

function rethrowIocRuleError(error: unknown): never {
  const message = importSourceErrorMessage(error);
  throw message === null ? error : new IocRuleSourceError(message);
}

class InvalidFormatDefinitionError extends Error {}

function rethrowFormatError(error: unknown): never {
  if (typeof error === "object" && error !== null && "formatError" in error
    && typeof error.formatError === "string") {
    throw new InvalidFormatDefinitionError(error.formatError);
  }
  throw error;
}

/** Transport ownership never participates in query/result identity. */
export type ValidateConditionValuesArgs = Wire.ValidateConditionValuesPayload;
export type ConditionValuesValidation = Wire.ConditionValuesValidation;

export interface RequestOwned {
  requestId?: string;
}

export interface ListProjectTagsArgs extends RequestOwned {
  projectId: string;
  offset?: number;
}

export interface CreateProjectArgs extends RequestOwned {
  description?: string | null;
  path?: string;
  delimiter?: string | null;
  /** Explicitly interpret Trivium's exported CSV columns as annotations. */
  restoreAnnotations?: boolean;
  importOptions?: ImportOptions;
}

export interface PreviewImportArgs extends RequestOwned {
  path: string;
  delimiter?: string | null;
  importOptions?: ImportOptions;
  restoreAnnotations?: boolean;
}

export interface PreviewSkippedRecordsArgs extends RequestOwned {
  projectId: string;
  cursor?: number;
}

export interface ExportImportReportArgs extends RequestOwned {
  projectId: string;
  destination: string;
  allowOverwrite?: boolean;
}

export type ExportImportReportResult = Wire.ExportImportReportResult;

/** Partial updates preserve omitted fields; explicit memo null clears it. */
export type AnnotationPatch = Partial<Omit<Wire.AnnotationPatch, "flag" | "tags" | "bookmarked">> & {
  flag?: "" | "safe" | "suspicious" | "critical";
  tags?: string[];
  bookmarked?: boolean;
};

export interface UpdateFlagArgs extends AnnotationPatch {
  projectId: string;
  rowIndex: number;
}

export type UpdateFlagResult = Omit<Wire.UpdateFlagResponse, "change"> & { changed: boolean };

export interface HiddenColumnsArgs {
  projectId: string;
  hiddenColumns: string[];
}

export interface LoadViewStateArgs {
  projectId: string;
}

export interface SaveViewStateArgs {
  projectId: string;
  state: ViewState;
}

export type ExportScope = "all" | "filtered" | "selected";

export interface ExportProjectArgs extends RequestOwned {
  projectId: string;
  destination?: string;
  /** Explicit approval to replace an existing output file. */
  allowOverwrite?: boolean;
  /** `"filtered"` (default) uses the query fields; `"selected"` intersects `rowIndices`. */
  scope?: ExportScope;
  search?: string;
  searchColumns?: string[];
  condition?: ConditionNode | null;
  flagFilter?: FlagFilterValue;
  bookmarkedOnly?: boolean;
  sortKey?: string | null;
  sortDirection?: "asc" | "desc";
  /** Output columns only; search scope is `searchColumns`. */
  columns?: string[];
  /** Required for the `"selected"` scope. Ids keep the query result order. */
  rowIndices?: number[];
  /** Adds the independent `trivium-*` columns; defaults to true. */
  includeAnnotations?: boolean;
}

export interface ExportResult {
  /** Data rows written, excluding the header. */
  rows: number;
  /** Header labels in output order. */
  columns: string[];
  /** Non-fatal notes, such as an annotation column renamed to avoid a clash. */
  warnings: string[];
}

export interface SaveIocsArgs {
  projectId: string;
  entries: IocEntry[];
}

export interface ImportIocsArgs {
  projectId: string;
  path: string;
}

export interface ExportIocsArgs {
  projectId: string;
  destination: string;
  allowOverwrite?: boolean;
  entries?: IocEntry[];
}

export interface SavePresetArgs {
  projectId: string;
  name?: string | null;
  condition?: unknown;
  hiddenColumns: string[];
  sortKey?: string | null;
  sortDirection?: "asc" | "desc" | null;
  columnOrder?: string[];
  columnWidths?: Record<string, number>;
  filters?: PresetFilters;
  destination: string;
  allowOverwrite?: boolean;
}

export interface LoadPresetArgs {
  projectId?: string | null;
  source: string;
}

export interface ColorRuleArgs {
  projectId: string;
}

export interface SaveColorRulesArgs {
  projectId: string;
  rules: ColorRule[];
}

export interface ColorRulesResponse {
  rules: ColorRule[];
}

export interface ColumnStatsArgs extends QuerySpec, RequestOwned {
  projectId: string;
  column: string;
  rareMax?: number;
}

export interface HistogramArgs extends RequestOwned {
  /** Analyze source values as datetime even when the import type is string. */
  asDatetime?: boolean;
  projectId: string;
  column: string;
  buckets?: number;
  search?: string;
  searchColumns?: string[];
  flagFilter?: FlagFilterValue;
  bookmarkedOnly?: boolean;
  condition?: ConditionNode | null;
  range?: { min: string; max: string } | null;
  /** Focus the initial datetime histogram on its main populated interval. */
  focus?: boolean;
  tagBreakdown?: boolean;
}

export interface SurroundingRowsArgs extends RequestOwned {
  projectId: string;
  rowIndex: number;
  column: string;
  mode: "neighbors" | "window";
  count: number;
}

export interface TimeAnalysisArgs extends RequestOwned {
  /** Analyze source values as datetime even when the import type is string. */
  asDatetime?: boolean;
  projectId: string;
  column: string;
  gapSeconds?: number;
  sessionMinutes?: number;
  burstWindowSeconds?: number;
  burstMin?: number;
  search?: string;
  searchColumns?: string[];
  flagFilter?: FlagFilterValue;
  bookmarkedOnly?: boolean;
  condition?: ConditionNode | null;
}

export interface QueryProjectRowsArgs extends QuerySpec, RequestOwned {
  projectId: string;
  offset?: number;
  limit?: number;
  /** Materialized cells only; independent of search scope and saved visibility. */
  pageColumns?: string[];
  /** Check these IDs against the whole result independently of the requested page. */
  selectedRowIds?: number[];
}

export interface LocateProjectRowArgs extends QuerySpec, RequestOwned {
  projectId: string;
  /** Original zero-based row ID, independent of result order. */
  rowIndex: number;
}

export type LocateProjectRowResponse = Wire.LocateRowResponse;
export type QueryProjectRowsResponse = Omit<Wire.QueryRowsResponse, "rows"> & { rows: ProjectRow[] };

export interface GetCellArgs extends RequestOwned {
  projectId: string;
  /** Original row id, independent of the current query result order. */
  rowIndex: number;
  columnId: string;
}

/** Full cell value from `getCell`; `text` is never a list preview. */
export type GetCellResult = Omit<Wire.Cell, "kind"> & { kind: CellKind };
export type GetRowCellsArgs = Omit<GetCellArgs, "columnId"> & { columnIds?: readonly string[] };
export type GetRowCellsResult = Record<string, GetCellResult>;

export interface GroupTreeArgs extends RequestOwned {
  projectId: string;
  groupColumns: string[];
  groupGranularities?: Wire.GroupGranularity[];
  timeColumn?: string;
  search?: string;
  searchColumns?: string[];
  flagFilter?: FlagFilterValue;
  bookmarkedOnly?: boolean;
  condition?: ConditionNode | null;
}

export interface OpenGroupCsvArgs extends GroupTreeArgs {
  groupSortBy: "name" | "count";
  groupSortDirection: "asc" | "desc";
}

export interface BulkAnnotateArgs extends AnnotationPatch, RequestOwned {
  projectId: string;
  target: "selection" | "filtered" | "all";
  rowIndices?: number[];
  search?: string;
  searchColumns?: string[];
  condition?: ConditionNode | null;
  flagFilter?: FlagFilterValue;
  bookmarkedOnly?: boolean;
  sortKey?: string | null;
  sortDirection?: "asc" | "desc";
  /** Token returned by `bulkPreview`; required by `bulkUpdate`. */
  previewToken?: string;
}

export interface BulkUndoArgs extends RequestOwned {
  projectId: string;
}

export interface Backend extends ExtractBackend {
  readonly isNative: boolean;
  listFormats(): Promise<FormatCatalogEntry[]>;
  saveFormat(definition: FormatDefinition): Promise<FormatCatalogEntry>;
  deleteFormat(id: string): Promise<void>;
  listProjects(): Promise<ProjectSummary[]>;
  createProject(args: CreateProjectArgs): Promise<ProjectSummary>;
  previewImport(args: PreviewImportArgs): Promise<ImportPreview>;
  previewSkippedRecords(args: PreviewSkippedRecordsArgs): Promise<Wire.SkippedRecordsPage>;
  exportImportReport(args: ExportImportReportArgs): Promise<ExportImportReportResult>;
  deleteProject(projectId: string): Promise<void>;
  loadProject(projectId: string, requestId?: string): Promise<LoadProjectResponse>;
  validateConditionValues(args: ValidateConditionValuesArgs): Promise<ConditionValuesValidation>;
  columnStats(args: ColumnStatsArgs): Promise<ColumnStats>;
  listProjectTags(args: ListProjectTagsArgs): Promise<Wire.TagInventory>;
  histogram(args: HistogramArgs): Promise<Histogram>;
  timeAnalysis(args: TimeAnalysisArgs): Promise<TimeAnalysis>;
  surroundingRows(args: SurroundingRowsArgs): Promise<SurroundingRows>;
  queryProjectRows(
    args: QueryProjectRowsArgs
  ): Promise<QueryProjectRowsResponse>;
  locateProjectRow(args: LocateProjectRowArgs): Promise<LocateProjectRowResponse>;
  getCell(args: GetCellArgs): Promise<GetCellResult>;
  getRowCells(args: GetRowCellsArgs): Promise<GetRowCellsResult>;
  groupTree(args: GroupTreeArgs): Promise<GroupTreeResponse>;
  openGroupCsv(args: OpenGroupCsvArgs): Promise<ProjectSummary>;
  openNearbyCsv(args: NearbyIntent & RequestOwned): Promise<ProjectSummary>;
  bulkPreview(args: BulkAnnotateArgs): Promise<BulkCount>;
  bulkApply(args: BulkAnnotateArgs, isCurrent: () => boolean): Promise<BulkApplied | null>;
  bulkUpdate(args: BulkAnnotateArgs): Promise<BulkApplied>;
  bulkUndo(args: BulkUndoArgs): Promise<BulkApplied>;
  saveIocs(args: SaveIocsArgs): Promise<void>;
  applyIocRule(args: ApplyIocRuleArgs, progress: IocApplyProgress): Promise<IocApplyResult>;
  importIocs(args: ImportIocsArgs): Promise<IocEntry[]>;
  exportIocs(args: ExportIocsArgs): Promise<void>;
  savePreset(args: SavePresetArgs): Promise<void>;
  loadPreset(args: LoadPresetArgs): Promise<PresetData>;
  colorRules(args: ColorRuleArgs): Promise<ColorRulesResponse>;
  saveColorRules(args: SaveColorRulesArgs): Promise<ColorRulesResponse>;
  updateFlag(args: UpdateFlagArgs): Promise<UpdateFlagResult>;
  setHiddenColumns(args: HiddenColumnsArgs): Promise<void>;
  /** Rebuildable per-project view state; null when the project has none yet. */
  loadViewState(args: LoadViewStateArgs): Promise<LoadViewStateResult>;
  saveViewState(args: SaveViewStateArgs): Promise<void>;
  exportProject(args: ExportProjectArgs): Promise<ExportResult>;
  /** Requests cancellation of one running job; `false` means it already ended. */
  cancelJob(jobId: number): Promise<boolean>;
  cancelRequest(requestId: string): Promise<number>;
  /** Explicitly cancels an import or export request. */
  cancelOperation(requestId: string): Promise<number>;
  /** Lists running background jobs. */
  activeJobs(): Promise<JobInfo[]>;
}

/**
 * Keeps AnnotationPatch's omission semantics across IPC: only fields the
 * caller supplied are sent, so an absent key means "keep the stored value".
 */
function annotationFields(
  args: AnnotationPatch
): Record<string, string | string[] | boolean | null> {
  const fields: Record<string, string | string[] | boolean | null> = {};
  if (args.flag !== undefined) {
    fields.flag = args.flag;
  }
  if (args.memo !== undefined) {
    fields.memo = args.memo;
  }
  if (args.tags !== undefined) {
    fields.tags = args.tags;
  }
  if (args.add_tags !== undefined) {
    fields.add_tags = args.add_tags;
  }
  if (args.remove_tags !== undefined) {
    fields.remove_tags = args.remove_tags;
  }
  if (args.bookmarked !== undefined) {
    fields.bookmarked = args.bookmarked;
  }
  return fields;
}

function invokeOwned<T>(command: string, wire: Record<string, unknown>, owner: RequestOwned): Promise<T> {
  return invoke<T>(command, { ...wire, requestId: owner.requestId });
}

class NativeBackend implements Backend {
  readonly isNative = true;
  private readonly pendingAnalysisReads = new Map<string, { cancelled: boolean }>();
  private readonly pendingExports = new Map<string, { cancelled: boolean }>();

  listFormats(): Promise<FormatCatalogEntry[]> { return invoke("list_formats"); }
  saveFormat(definition: FormatDefinition): Promise<FormatCatalogEntry> {
    return acceptSave(
      () => invoke<FormatCatalogEntry>("save_format", { payload: { definition } }).catch(rethrowFormatError),
      error => error instanceof InvalidFormatDefinitionError,
    );
  }
  deleteFormat(id: string): Promise<void> {
    return acceptSave(() => invoke("delete_format", { payload: { id } }));
  }

  extractValues(args: ExtractPayload & RequestOwned): Promise<ProjectSummary> {
    return this.openAnalysisCsv("extract_values", args, "Extraction");
  }

  private openAnalysisCsv(
    command: "extract_values" | "open_group_csv" | "open_nearby_csv",
    args: (ExtractPayload & RequestOwned) | OpenGroupCsvArgs | (NearbyIntent & RequestOwned),
    label: AnnotationReadLabel,
  ): Promise<ProjectSummary> {
    const { requestId, ...payload } = structuredClone(args);
    const token = { cancelled: false };
    if (requestId) this.pendingAnalysisReads.set(requestId, token);
    return queueAnnotationRead(payload.projectId,
      () => invokeOwned<ProjectSummary>(command, { payload }, { requestId }),
      () => token.cancelled, label,
    ).finally(() => { if (requestId) this.pendingAnalysisReads.delete(requestId); });
  }
  listProjects(): Promise<ProjectSummary[]> {
    return invoke("list_projects");
  }

  createProject(args: CreateProjectArgs): Promise<ProjectSummary> {
    if (!args.path) {
      return Promise.reject(new Error("Path is required to create a project."));
    }
    return acceptSave(() => invokeOwned<ProjectSummary>("create_project", {
      payload: {
        path: args.path,
        description: args.description ?? null,
        delimiter: args.delimiter ?? null,
        restore_annotations: args.restoreAnnotations === true,
        ...(args.importOptions ? { importOptions: { ...args.importOptions } } : {}),
      },
    }, args), error => importSourceErrorMessage(error) !== null || isJobCancelled(error)).catch((error: unknown) => {
      const message = importSourceErrorMessage(error);
      if (message !== null) throw new Error(message);
      throw error;
    });
  }

  previewImport(args: PreviewImportArgs): Promise<ImportPreview> {
    return invokeOwned<ImportPreview>("preview_import", { payload: {
      path: args.path, delimiter: args.delimiter ?? null,
      ...(args.importOptions ? { importOptions: { ...args.importOptions } } : {}),
      ...(args.restoreAnnotations ? { restore_annotations: true } : {}),
    } }, args);
  }

  previewSkippedRecords(args: PreviewSkippedRecordsArgs): Promise<Wire.SkippedRecordsPage> {
    return invokeOwned<Wire.SkippedRecordsPage>("preview_skipped_records", {
      payload: { projectId: args.projectId, cursor: args.cursor },
    }, args);
  }

  exportImportReport(args: ExportImportReportArgs): Promise<ExportImportReportResult> {
    const snapshot = structuredClone(args);
    return acceptSave(() => invokeOwned<ExportImportReportResult>("export_import_report", { payload: {
      projectId: snapshot.projectId, destination: snapshot.destination,
      allowOverwrite: snapshot.allowOverwrite === true,
    } }, snapshot));
  }

  deleteProject(projectId: string): Promise<void> {
    return acceptSave(async () => {
      // A closed tab can still own accepted writes, including its teardown view.
      // Delete only after all three project queues have settled.
      await Promise.all([waitForWorkspaceSave(projectId),
        waitForAnnotationWrites(projectId), waitForHiddenColumnWrites(projectId)]);
      const request = { projectId };
      try {
        await invoke("delete_project", { request });
      } catch (error) {
        if (typeof error === "object" && error !== null && "deleteError" in error
          && typeof error.deleteError === "string") {
          throw new Error(error.deleteError);
        }
        // A lost reply can follow the native directory move. Verify only that
        // case before treating the accepted deletion as a failed mutation.
        const exists = await invoke<boolean>("project_exists", { request }).catch(() => undefined);
        if (exists !== false) throw error;
      }
      forgetAnnotationWrites(projectId);
      forgetAnnotationVersion(projectId);
    });
  }

  async loadProject(projectId: string, requestId?: string): Promise<LoadProjectResponse> {
    await Promise.all([waitForHiddenColumnWrites(projectId), waitForAnnotationWrites(projectId)]);
    return invoke("load_project", {
      request: { projectId: projectId },
      requestId,
    });
  }

  validateConditionValues(args: ValidateConditionValuesArgs): Promise<ConditionValuesValidation> {
    return invoke("validate_condition_values", { payload: args });
  }

  columnStats(args: ColumnStatsArgs): Promise<ColumnStats> {
    return invokeOwned("column_stats", {
      payload: {
        projectId: args.projectId,
        column: args.column,
        rareMax: args.rareMax ?? 1,
        search: args.search,
        searchColumns: args.searchColumns,
        flagFilter: args.flagFilter,
        bookmarkedOnly: args.bookmarkedOnly,
        condition: args.condition,
        sortKey: args.sortKey,
        sortDirection: args.sortDirection,
      },
    }, args);
  }

  listProjectTags(args: ListProjectTagsArgs): Promise<Wire.TagInventory> {
    return invokeOwned("list_project_tags", {
      payload: { projectId: args.projectId, offset: args.offset ?? 0 },
    }, args);
  }

  histogram(args: HistogramArgs): Promise<Histogram> {
    return invokeOwned("histogram", {
      payload: {
        asDatetime: args.asDatetime ?? false,
        projectId: args.projectId,
        column: args.column,
        buckets: args.buckets ?? 50,
        search: args.search ?? null,
        searchColumns: args.searchColumns ?? null,
        flagFilter: args.flagFilter ?? null,
        bookmarkedOnly: args.bookmarkedOnly ?? null,
        condition: args.condition ?? null,
        range: args.range ?? null,
        focus: args.focus ?? false,
        ...(args.tagBreakdown ? { tagBreakdown: true } : {}),
      },
    }, args);
  }

  timeAnalysis(args: TimeAnalysisArgs): Promise<TimeAnalysis> {
    return invokeOwned("time_analysis", {
      payload: {
        asDatetime: args.asDatetime ?? false,
        projectId: args.projectId,
        column: args.column,
        gapSeconds: args.gapSeconds ?? 60,
        sessionMinutes: args.sessionMinutes ?? 30,
        burstWindowSeconds: args.burstWindowSeconds ?? 60,
        burstMin: args.burstMin ?? 10,
        search: args.search ?? null,
        searchColumns: args.searchColumns ?? null,
        flagFilter: args.flagFilter ?? null,
        bookmarkedOnly: args.bookmarkedOnly ?? null,
        condition: args.condition ?? null,
      },
    }, args);
  }

  surroundingRows(args: SurroundingRowsArgs): Promise<SurroundingRows> {
    return invokeOwned("surrounding_rows", {
      payload: {
        projectId: args.projectId,
        rowIndex: args.rowIndex,
        column: args.column,
        mode: args.mode,
        count: args.count,
      },
    }, args);
  }

  queryProjectRows(
    args: QueryProjectRowsArgs
  ): Promise<QueryProjectRowsResponse> {
    return invokeOwned("query_project_rows", {
      pageColumns: args.pageColumns,
      selectedRowIds: args.selectedRowIds,
      payload: {
        projectId: args.projectId,
        search: args.search,
        searchColumns: args.searchColumns,
        flagFilter: args.flagFilter,
        bookmarkedOnly: args.bookmarkedOnly,
        offset: args.offset ?? null,
        limit: args.limit ?? null,
        sortKey: args.sortKey,
        sortDirection: args.sortDirection,
        condition: args.condition,
      },
    }, args);
  }

  locateProjectRow(args: LocateProjectRowArgs): Promise<LocateProjectRowResponse> {
    const { requestId: _owner, ...payload } = args;
    return invokeOwned("locate_project_row", { payload }, args);
  }

  getCell(args: GetCellArgs): Promise<GetCellResult> {
    return invokeOwned("get_cell", {
      payload: {
        projectId: args.projectId,
        rowIndex: args.rowIndex,
        columnId: args.columnId,
      },
    }, args);
  }

  getRowCells(args: GetRowCellsArgs): Promise<GetRowCellsResult> {
    const { requestId: _owner, ...payload } = args;
    return invokeOwned("get_row_cells", { payload }, args);
  }

  groupTree(args: GroupTreeArgs): Promise<GroupTreeResponse> {
    const { requestId, ...payload } = args;
    return invokeOwned("group_tree", { payload }, { requestId });
  }

  openGroupCsv(args: OpenGroupCsvArgs): Promise<ProjectSummary> {
    return this.openAnalysisCsv("open_group_csv", args, "Grouping");
  }

  openNearbyCsv(args: NearbyIntent & RequestOwned): Promise<ProjectSummary> {
    return this.openAnalysisCsv("open_nearby_csv", args, "Nearby events");
  }

  bulkPreview(args: BulkAnnotateArgs): Promise<BulkCount> {
    return invokeOwned("bulk_preview", {
      payload: {
        projectId: args.projectId,
        target: args.target,
        rowIndices: args.rowIndices ?? null,
        search: args.search ?? null,
        searchColumns: args.searchColumns ?? null,
        flagFilter: args.flagFilter ?? null,
        bookmarkedOnly: args.bookmarkedOnly ?? null,
        sortKey: args.sortKey ?? null,
        sortDirection: args.sortDirection ?? null,
        condition: args.condition ?? null,
        previewToken: args.previewToken ?? null,
        ...annotationFields(args),
      },
    }, args);
  }

  bulkApply(args: BulkAnnotateArgs, isCurrent: () => boolean): Promise<BulkApplied | null> {
    if (!isCurrent()) return Promise.resolve(null);
    const snapshot = structuredClone(args);
    // Reserve the whole Apply before its internal preview: an export or later
    // edit must not overtake the user's accepted operation while it counts rows.
    return queueAnnotationWrite(snapshot.projectId, () => this.performBulkApply(snapshot, isCurrent));
  }

  private performBulkApply(args: BulkAnnotateArgs, isCurrent: () => boolean): Promise<BulkApplied | null> {
    return applyBulkAnnotation({
      bulkPreview: payload => this.bulkPreview(payload),
      bulkUpdate: payload => this.performBulkUpdate(payload),
    }, args, { isCurrent });
  }

  bulkUpdate(args: BulkAnnotateArgs): Promise<BulkApplied> {
    const snapshot = structuredClone(args);
    return queueAnnotationWrite(snapshot.projectId, () => this.performBulkUpdate(snapshot));
  }

  private async performBulkUpdate(args: BulkAnnotateArgs): Promise<BulkApplied> {
    const result = await invokeOwned<BulkApplied>("bulk_update", {
      payload: {
        projectId: args.projectId,
        target: args.target,
        rowIndices: args.rowIndices ?? null,
        search: args.search ?? null,
        searchColumns: args.searchColumns ?? null,
        flagFilter: args.flagFilter ?? null,
        bookmarkedOnly: args.bookmarkedOnly ?? null,
        sortKey: args.sortKey ?? null,
        sortDirection: args.sortDirection ?? null,
        condition: args.condition ?? null,
        previewToken: args.previewToken ?? null,
        ...annotationFields(args),
      },
    }, args);
    if (result.updated > 0) markBulkAnnotationsChanged(args.projectId);
    return result;
  }

  async bulkUndo(args: BulkUndoArgs): Promise<BulkApplied> {
    const snapshot = structuredClone(args);
    return queueAnnotationWrite(snapshot.projectId, async () => {
      const result = await invokeOwned<BulkApplied>("bulk_undo", {
        payload: {
          projectId: snapshot.projectId,
        },
      }, snapshot).catch((error: unknown) => {
        if (typeof error === "object" && error !== null && "undoRejection" in error
          && typeof error.undoRejection === "string") {
          throw new BulkUndoRejectedError(error.undoRejection);
        }
        throw error;
      });
      if (result.updated > 0) markBulkAnnotationsChanged(snapshot.projectId);
      return result;
    }, isBulkUndoRejected);
  }

  saveIocs(args: SaveIocsArgs): Promise<void> {
    return acceptSave(() => this.performSaveIocs(args), isIocRuleSourceError);
  }

  applyIocRule(args: ApplyIocRuleArgs, progress: IocApplyProgress): Promise<IocApplyResult> {
    const snapshot = structuredClone(args);
    // Reserve before saving definitions so later edits and exports cannot overtake Apply.
    return queueAnnotationWrite(snapshot.projectId, () => persistAndApplyIocRule({
      saveIocs: payload => this.performSaveIocs(payload),
      bulkApply: (payload, isCurrent) => this.performBulkApply(payload, isCurrent),
    }, snapshot, progress), isIocRuleSourceError);
  }

  private performSaveIocs(args: SaveIocsArgs): Promise<void> {
    return invoke<void>("save_iocs", {
      payload: {
        projectId: args.projectId,
        entries: args.entries,
      },
    }).catch(rethrowIocRuleError);
  }

  importIocs(args: ImportIocsArgs): Promise<IocEntry[]> {
    return acceptSave(() => invoke<IocEntry[]>("import_iocs", {
      payload: { projectId: args.projectId, path: args.path },
    }).catch(rethrowIocRuleError), isIocRuleSourceError);
  }

  exportIocs(args: ExportIocsArgs): Promise<void> {
    return acceptSave(() => invoke<void>("export_iocs", {
      payload: {
        projectId: args.projectId,
        destination: args.destination,
        allowOverwrite: args.allowOverwrite ?? false,
        entries: args.entries ?? null,
      },
    }).catch(rethrowIocRuleError), isIocRuleSourceError);
  }

  savePreset(args: SavePresetArgs): Promise<void> {
    return acceptSave(() => invoke<void>("save_preset", {
      payload: {
        projectId: args.projectId,
        name: args.name ?? null,
        condition: args.condition ?? null,
        hiddenColumns: args.hiddenColumns,
        sortKey: args.sortKey ?? null,
        sortDirection: args.sortDirection ?? null,
        ...(args.columnOrder !== undefined ? { columnOrder: args.columnOrder } : {}),
        ...(args.columnWidths !== undefined ? { columnWidths: args.columnWidths } : {}),
        ...(args.filters !== undefined ? { filters: args.filters } : {}),
        destination: args.destination,
        allowOverwrite: args.allowOverwrite ?? false,
      },
    }));
  }

  loadPreset(args: LoadPresetArgs): Promise<PresetData> {
    return invoke("load_preset", {
      payload: {
        projectId: args.projectId ?? null,
        source: args.source,
      },
    });
  }

  colorRules(args: ColorRuleArgs): Promise<ColorRulesResponse> {
    return invoke("color_rules", {
      request: {
        projectId: args.projectId,
      },
    });
  }

  saveColorRules(args: SaveColorRulesArgs): Promise<ColorRulesResponse> {
    return acceptSave(() => invoke<ColorRulesResponse>("save_color_rules", {
      payload: {
        projectId: args.projectId,
        rules: args.rules,
      },
    }));
  }

  async updateFlag(args: UpdateFlagArgs): Promise<UpdateFlagResult> {
    const snapshot = structuredClone(args);
    return queueAnnotationWrite(snapshot.projectId, async () => {
      const { change, ...result } = await invoke<Wire.UpdateFlagResponse>("update_flag", {
        payload: {
          projectId: snapshot.projectId,
          row_index: snapshot.rowIndex,
          ...annotationFields(snapshot),
        },
      });
      if (change) markAnnotationsChanged(snapshot.projectId, change);
      return { ...result, changed: Boolean(change) };
    });
  }

  setHiddenColumns(args: HiddenColumnsArgs): Promise<void> {
    const projectId = args.projectId;
    return queueHiddenColumnWrite(projectId, args.hiddenColumns, (hiddenColumns) =>
      invoke("set_hidden_columns", {
        payload: { projectId, hidden_columns: hiddenColumns },
      })
    );
  }

  loadViewState(args: LoadViewStateArgs): Promise<LoadViewStateResult> {
    return invoke("load_view_state", {
      request: { projectId: args.projectId },
    });
  }

  saveViewState(args: SaveViewStateArgs): Promise<void> {
    // View callbacks may already be accepted by saveWorkspaceView's queue.
    return trackAcceptedSave(invoke<void>("save_view_state", {
      payload: {
        projectId: args.projectId,
        state: args.state,
      },
    }));
  }

  exportProject(args: ExportProjectArgs): Promise<ExportResult> {
    if (!args.destination) {
      return Promise.reject(
        new Error("Destination path is required to export a project.")
      );
    }
    // Waiting must not change the selected destination or investigation scope.
    const snapshot = structuredClone(args);
    const { requestId } = snapshot;
    const token = { cancelled: false };
    if (requestId) this.pendingExports.set(requestId, token);
    return queueAfterAnnotationWrites(snapshot.projectId, () => invokeOwned<ExportResult>("export_project", {
      payload: {
        projectId: snapshot.projectId,
        destination: snapshot.destination,
        allowOverwrite: snapshot.allowOverwrite ?? false,
        scope: snapshot.scope ?? "filtered",
        search: snapshot.search ?? null,
        searchColumns: snapshot.searchColumns ?? null,
        condition: snapshot.condition ?? null,
        flagFilter: snapshot.flagFilter ?? null,
        bookmarkedOnly: snapshot.bookmarkedOnly ?? null,
        sortKey: snapshot.sortKey ?? null,
        sortDirection: snapshot.sortDirection ?? null,
        columns: snapshot.columns ?? null,
        rowIndices: snapshot.rowIndices ?? null,
        includeAnnotations: snapshot.includeAnnotations ?? true,
      },
    }, snapshot), () => token.cancelled).finally(() => {
      if (requestId) this.pendingExports.delete(requestId);
    });
  }

  cancelJob(jobId: number): Promise<boolean> {
    return invoke("cancel_job", { jobId });
  }

  cancelRequest(requestId: string): Promise<number> {
    const pending = this.pendingAnalysisReads.get(requestId);
    if (pending) pending.cancelled = true;
    return invoke("cancel_request_jobs", { requestId });
  }

  cancelOperation(requestId: string): Promise<number> {
    const pending = this.pendingExports.get(requestId);
    if (pending) pending.cancelled = true;
    return invoke("cancel_operation_request", { requestId });
  }

  activeJobs(): Promise<JobInfo[]> {
    return invoke("active_jobs");
  }
}

export const JOB_STARTED_EVENT = "trivium:job-started";
export const JOB_PROGRESS_EVENT = "trivium:job-progress";
export const JOB_FINISHED_EVENT = "trivium:job-finished";

export interface JobEventHandlers {
  onStarted?: (job: JobInfo) => void;
  onProgress?: (progress: JobProgress) => void;
  onFinished?: (job: JobInfo) => void;
}

/**
 * Subscribes to background-job events and returns one unlisten function for
 * all listeners. ProjectView uses this to cancel the previous query when a new
 * one is applied and to drop finished job ids.
 */
export async function listenToJobEvents(
  handlers: JobEventHandlers
): Promise<UnlistenFn> {
  const unlistenStarted = await listen<JobInfo>(
    JOB_STARTED_EVENT,
    (event) => handlers.onStarted?.(event.payload)
  );
  let unlistenProgress: (() => void) | null = null;
  try {
    unlistenProgress = await listen<JobProgress>(
      JOB_PROGRESS_EVENT,
      (event) => handlers.onProgress?.(event.payload)
    );
    const unlistenFinished = await listen<JobInfo>(
      JOB_FINISHED_EVENT,
      (event) => handlers.onFinished?.(event.payload)
    );
    return () => {
      unlistenStarted();
      unlistenProgress?.();
      unlistenFinished();
    };
  } catch (error) {
    unlistenStarted();
    unlistenProgress?.();
    throw error;
  }
}

export function createBackend(): Backend {
  return new NativeBackend();
}
