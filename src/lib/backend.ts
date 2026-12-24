import type * as Wire from "./generated/engine";
import { invoke } from "@tauri-apps/api/core";
import { awaitAnnotationWritesChecked, forgetAnnotationWrites, queueAfterAnnotationWrites, queueAnnotationRead, queueAnnotationWrite, waitForAnnotationWrites } from "./annotations/annotationWrites.ts";
import type { AnnotationReadLabel } from "./annotations/annotationWrites";
import type { FormatDefinition, FormatCatalog, FormatCatalogEntry } from "./patterns/formats";
import type { ExtractBackend, ExtractPayload } from "./patterns/extractTypes";
import type { ComparedRow } from "./analysis/compare";
import type { NearbyIntent } from "./analysis/nearbyEvents";
import { conditionTags, markAnnotationsChanged, markBulkAnnotationsChanged, forgetAnnotationVersion } from "./annotations/annotationVersions.ts";
import { acceptSave, trackAcceptedSave } from "./workspace/saveDrain.ts";
import { waitForWorkspaceSave } from "./workspace/session.ts";
import { applyBulkAnnotation } from "./annotations/bulkAnnotation.ts";
import { CatalogRejectedError, rethrowCatalogError, BulkUndoRejectedError, importSourceErrorMessage, isBulkUndoRejected, isExpectedStorageFailure, isJobCancelled, isMemoConflict, isResultChanged, rethrowStorageRejection } from "./errors.ts";
import { IocRuleSourceError, isIocRuleSourceError, persistAndApplyIocRule, type ApplyIocRuleArgs, type IocApplyProgress, type IocApplyResult } from "./annotations/iocRules.ts";
import type {
  IocEntry,
  BulkApplied,
  BulkCount,
  ColumnStats,
  GroupTreeResponse,
  Histogram,
  LoadProjectResponse,
  LoadViewStateResult,
  PresetData,
  PresetFilters,
  QueryFilters,
  QuerySpec,
  TimeAnalysis,
  ProjectRow,
  ProjectSummary,
  ViewState,
  ImportOptions,
  ImportPreview,
} from "./types";

function rethrowIocRuleError(error: unknown): never {
  const message = importSourceErrorMessage(error);
  if (message !== null) throw new IocRuleSourceError(message);
  rethrowStorageRejection(error);
}

export type ValidateConditionValuesArgs = Wire.ValidateConditionValuesPayload;
export type ConditionValuesValidation = Wire.ConditionValuesValidation;
export type DateTimeFormatPreview = Wire.DateTimeFormatPreview;
export type DateTimeFormatEdit = Wire.DateTimeFormatRequest & { expected: string | null };
export type SaveDateTimeFormat = (edit: DateTimeFormatEdit) => Promise<void>;
export type DateTimeFormatSetting = Omit<Wire.DateTimeFormatSetting, "columnKinds"> & {
  columnKinds?: LoadProjectResponse["column_kinds"];
};

/** Transport ownership never participates in query/result identity. */
export interface RequestOwned {
  requestId?: string;
}

export interface ListProjectTagsArgs extends RequestOwned {
  projectId: string;
  offset?: number;
}

interface ImportArgs extends RequestOwned {
  delimiter?: string | null;
  /** Explicitly interpret Trivium's exported CSV columns as annotations. */
  restoreAnnotations?: boolean;
  importOptions?: ImportOptions;
}

export interface CreateProjectArgs extends ImportArgs {
  description?: string | null;
  path?: string;
  /** Source snapshot token from `previewImport`; rejects a changed file. */
  previewToken?: string;
}

export interface PreviewImportArgs extends ImportArgs {
  path: string;
  columnsOnly?: boolean;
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

export interface UpdateFlagArgs extends AnnotationPatch, ProjectRowId {
  expectedMemo?: string | null;
  tagFilter?: { filters: QueryFilters; matchedRevision?: number };
}

export type UpdateFlagResult = Omit<Wire.UpdateFlagResponse, "change" | "tagMatchChanged"> & { changed: boolean };

export interface LoadViewStateArgs {
  projectId: string;
}

export interface SaveViewStateArgs {
  projectId: string;
  expectedRevision: string;
  state: ViewState;
}

export type ExportScope = "all" | "filtered" | "filteredExcept" | "selected";

export interface ExportProjectArgs extends Partial<QuerySpec>, RequestOwned {
  expectedResultToken?: string;
  projectId: string;
  destination?: string;
  /** Explicit approval to replace an existing output file. */
  allowOverwrite?: boolean;
  /** `"filtered"` (default) uses the query fields; `"selected"` intersects `rowIndices`. */
  scope?: ExportScope;
  /** Output columns only; search scope is `searchColumns`. */
  columns?: string[];
  /** Included IDs for "selected", excluded IDs for "filteredExcept". */
  rowIndices?: number[];
  /** Adds the independent `trivium-*` columns; defaults to true. */
  includeAnnotations?: boolean;
}

export type ExportResult = Wire.ExportResult;

export interface SaveIocsArgs {
  expected: IocEntry[];
  projectId: string;
  entries: IocEntry[];
}

export interface ImportIocsArgs {
  expected: IocEntry[];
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

export type AnalysisQuery = QuerySpec & { expectedResultToken?: string };
export type ColumnStatsArgs = Omit<Wire.ColumnStatsPayload, keyof QuerySpec> & AnalysisQuery & RequestOwned;

type AnalysisRequest<T> = Omit<T, keyof QuerySpec> & Partial<AnalysisQuery> & RequestOwned;

export type HistogramArgs = AnalysisRequest<Wire.HistogramPayload>;

export type TimeAnalysisArgs = AnalysisRequest<Wire.TimeAnalysisPayload>;

export interface QueryProjectRowsArgs extends QuerySpec, RequestOwned {
  projectId: string;
  offset?: number;
  limit?: number;
  /** Materialized cells only; independent of search scope and saved visibility. */
  pageColumns?: string[];
  /** Check these IDs against the whole result independently of the requested page. */
  selectedRowIds?: number[];
}

type ProjectRowId = Pick<Wire.LocateRowPayload, "projectId" | "rowIndex">;

export type LocateProjectRowArgs = ProjectRowId & QuerySpec & RequestOwned;

export type LocateProjectRowResponse = Wire.LocateRowResponse;
export type QueryProjectRowsResponse = Omit<Wire.QueryRowsResponse, "rows"> & { rows: ProjectRow[] };

export interface GetCellArgs extends ProjectRowId, RequestOwned {
  columnId: string;
}

/** Full cell value from `getCell`; `text` is never a list preview. */
export type GetCellResult = Wire.Cell;
export type GetRowCellsArgs = Omit<GetCellArgs, "columnId"> & { columnIds?: readonly string[] };
type ComparisonRows = RequestOwned & QuerySpec & {
  projectId: string;
  ignoredColumns?: string[];
  scope: ExportScope;
  rowIndices?: number[];
  expectedResultToken?: string;
  total?: number;
};
export type GetRowCellsResult = Record<string, GetCellResult>;

type GroupRequest = AnalysisRequest<Wire.GroupTreePayload>;
export type GroupTreeArgs = GroupRequest & { exactMatch?: Wire.Node };

export interface OpenGroupCsvArgs extends GroupRequest {
  expectedDatetimeFormats?: Wire.GroupTreeResponse["datetimeFormats"];
  groupSortBy: "name" | "count";
  groupSortDirection: "asc" | "desc";
}

export interface BulkAnnotateArgs extends AnnotationPatch, Partial<QuerySpec>, RequestOwned {
  expectedResultToken?: string;
  projectId: string;
  target: "selection" | "filtered" | "filteredExcept" | "all";
  rowIndices?: number[];
  /** Token returned by `bulkPreview`; required by `bulkUpdate`. */
  previewToken?: string;
}

export interface BulkUndoArgs extends RequestOwned {
  projectId: string;
}

export interface Backend extends ExtractBackend {
  listFormats(): Promise<FormatCatalog>;
  saveFormat(definition: FormatDefinition, expected: FormatDefinition | null): Promise<FormatCatalogEntry>;
  deleteFormat(expected: FormatDefinition): Promise<void>;
  listProjects(): Promise<Wire.ProjectListing>;
  createProject(args: CreateProjectArgs): Promise<ProjectSummary>;
  previewImport(args: PreviewImportArgs): Promise<ImportPreview>;
  previewSkippedRecords(args: PreviewSkippedRecordsArgs): Promise<Wire.SkippedRecordsPage>;
  exportImportReport(args: ExportImportReportArgs): Promise<ExportImportReportResult>;
  deleteProject(projectId: string): Promise<void>;
  loadProject(projectId: string, requestId?: string): Promise<LoadProjectResponse>;
  loadColumnKinds(projectId: string, requestId?: string): Promise<LoadProjectResponse["column_kinds"]>;
  saveProjectDescription(projectId: string, expected: string | null, description: string | null): Promise<void>;
  previewDateTimeFormat(projectId: string, columnId: string, pattern: string | null, requestId?: string): Promise<DateTimeFormatPreview>;
  saveDateTimeFormat(edit: DateTimeFormatEdit): Promise<DateTimeFormatSetting>;
  validateConditionValues(args: ValidateConditionValuesArgs): Promise<ConditionValuesValidation>;
  columnStats(args: ColumnStatsArgs): Promise<ColumnStats>;
  listProjectTags(args: ListProjectTagsArgs): Promise<Wire.TagInventory>;
  histogram(args: HistogramArgs): Promise<Histogram>;
  timeAnalysis(args: TimeAnalysisArgs): Promise<TimeAnalysis>;
  queryProjectRows(
    args: QueryProjectRowsArgs
  ): Promise<QueryProjectRowsResponse>;
  locateProjectRow(args: LocateProjectRowArgs): Promise<LocateProjectRowResponse>;
  getCell(args: GetCellArgs): Promise<GetCellResult>;
  getRowCells(args: GetRowCellsArgs): Promise<GetRowCellsResult>;
  getComparisonRows(args: ComparisonRows): Promise<ComparedRow[]>;
  groupTree(args: GroupTreeArgs): Promise<GroupTreeResponse>;
  openGroupCsv(args: OpenGroupCsvArgs): Promise<ProjectSummary>;
  countLog(args: Wire.LogQuery & RequestOwned): Promise<Wire.LogCount>;
  openLogsCsv(args: Wire.OpenLogsPayload & RequestOwned): Promise<ProjectSummary>;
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
  updateFlag(args: UpdateFlagArgs): Promise<UpdateFlagResult>;
  /** Rebuildable per-project view state; null when the project has none yet. */
  loadViewState(args: LoadViewStateArgs): Promise<LoadViewStateResult>;
  saveViewState(args: SaveViewStateArgs): Promise<string | null>;
  exportProject(args: ExportProjectArgs): Promise<ExportResult>;
  cancelRequest(requestId: string): Promise<number>;
  /** Explicitly cancels an import or export request. */
  cancelOperation(requestId: string): Promise<number>;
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

function filterFields(args: Partial<QueryFilters>, missing?: null): Wire.QueryFilters {
  const {
    search = missing,
    searchColumns = missing,
    condition = missing,
    flagFilter = missing,
    bookmarkedOnly = missing,
  } = args;
  return { search, searchColumns, condition, flagFilter, bookmarkedOnly };
}

function queryFields(args: Partial<QuerySpec>, missing?: null): Wire.QuerySpec {
  const { sortKey = missing, sortDirection = missing } = args;
  return { ...filterFields(args, missing), sortKey, sortDirection };
}

function invokeOwned<T>(command: string, wire: Record<string, unknown>, owner: RequestOwned): Promise<T> {
  return invoke<T>(command, { ...wire, requestId: owner.requestId });
}

function invokePayload<T>(command: string, { requestId, ...payload }: RequestOwned): Promise<T> {
  return invoke<T>(command, { payload, requestId });
}

function rethrowConflict(projectIds: readonly string[], error: unknown): never {
  if (isResultChanged(error) || isMemoConflict(error)) {
    for (const id of projectIds) markBulkAnnotationsChanged(id);
  }
  throw error;
}

function invokeResult<T>(
  command: string, payload: Record<string, unknown>, args: BulkAnnotateArgs | ExportProjectArgs | ComparisonRows,
): Promise<T> {
  if (args.expectedResultToken) payload.expectedResultToken = args.expectedResultToken;
  return invokeOwned<T>(command, { payload }, args).catch(error => rethrowConflict([args.projectId], error));
}

function bulkFields(args: BulkAnnotateArgs) {
  return {
    projectId: args.projectId,
    target: args.target,
    rowIndices: args.rowIndices ?? null,
    ...queryFields(args, null),
    previewToken: args.previewToken ?? null,
    ...annotationFields(args),
  };
}

export function analysisSourceIds(args: { projectId: string } | Wire.OpenLogsPayload): string[] {
  return "logs" in args ? args.logs.map(log => log.projectId) : [args.projectId];
}

class PendingRequests {
  private readonly requests = new Map<string, AbortController>();

  async run<T>(id: string | undefined, start: (signal?: AbortSignal) => Promise<T>): Promise<T> {
    if (!id) return start();
    const controller = new AbortController();
    this.requests.set(id, controller);
    try {
      return await start(controller.signal);
    } finally {
      if (this.requests.get(id) === controller) this.requests.delete(id);
    }
  }

  cancel(id: string) {
    this.requests.get(id)?.abort();
  }
}

class NativeBackend implements Backend {
  private readonly pendingAnalysisReads = new PendingRequests();
  private readonly pendingExports = new PendingRequests();

  listFormats(): Promise<FormatCatalog> { return invoke("list_formats"); }
  saveFormat(definition: FormatDefinition, expected: FormatDefinition | null): Promise<FormatCatalogEntry> {
    return acceptSave(
      () => invoke<FormatCatalogEntry>("save_format", { payload: { definition, expected } }).catch(rethrowCatalogError),
      error => error instanceof CatalogRejectedError,
    );
  }
  deleteFormat(expected: FormatDefinition): Promise<void> {
    return acceptSave(
      () => invoke<void>("delete_format", { payload: { expected } }).catch(rethrowCatalogError),
      error => error instanceof CatalogRejectedError,
    );
  }

  extractValues(args: ExtractPayload & RequestOwned): Promise<ProjectSummary> {
    return this.openAnalysisCsv("extract_values", args, "Extraction");
  }

  private openAnalysisCsv(
    command: "extract_values" | "open_group_csv" | "open_nearby_csv" | "open_logs_csv",
    args: (ExtractPayload | OpenGroupCsvArgs | NearbyIntent | Wire.OpenLogsPayload) & RequestOwned,
    label: AnnotationReadLabel,
  ): Promise<ProjectSummary> {
    const { requestId, ...payload } = structuredClone(args);
    const sources = analysisSourceIds(payload);
    return this.pendingAnalysisReads.run(requestId, signal => {
      const read = () => invokeOwned<ProjectSummary>(command, { payload }, { requestId })
        .catch(error => rethrowConflict(signal?.aborted ? [] : sources, error));
      return queueAnnotationRead(sources, read, label, signal);
    });
  }

  listProjects(): Promise<Wire.ProjectListing> {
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
        ...(args.previewToken ? { previewToken: args.previewToken } : {}),
      },
    }, args), error => importSourceErrorMessage(error) !== null || isJobCancelled(error)).catch((error: unknown) => {
      const message = importSourceErrorMessage(error);
      if (message !== null) throw new Error(message);
      throw error;
    });
  }

  previewImport(args: PreviewImportArgs): Promise<ImportPreview> {
    return invokeOwned<ImportPreview>("preview_import", { ...(args.columnsOnly ? { columnsOnly: true } : {}), payload: {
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
    return acceptSave(
      () => invokeOwned<ExportImportReportResult>("export_import_report", { payload: {
        projectId: snapshot.projectId, destination: snapshot.destination,
        allowOverwrite: snapshot.allowOverwrite === true,
      } }, snapshot).catch(rethrowStorageRejection),
      isExpectedStorageFailure,
    );
  }

  deleteProject(projectId: string): Promise<void> {
    return acceptSave(async () => {
      // A closed tab can still own accepted writes, including its teardown view.
      await Promise.all([waitForWorkspaceSave(projectId), waitForAnnotationWrites(projectId, { includeReads: true })]);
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

  loadColumnKinds(projectId: string, requestId?: string): Promise<LoadProjectResponse["column_kinds"]> {
    return invoke("load_column_kinds", { request: { projectId }, requestId });
  }

  loadProject(projectId: string, requestId?: string): Promise<LoadProjectResponse> {
    return this.pendingAnalysisReads.run(requestId, async signal => {
      await awaitAnnotationWritesChecked([projectId], "Project", signal);
      return invoke("load_project", {
        request: { projectId: projectId },
        requestId,
      });
    });
  }

  saveProjectDescription(projectId: string, expected: string | null, description: string | null): Promise<void> {
    return acceptSave(
      () => invoke<void>("save_project_description", { projectId, expected, description }).catch(rethrowStorageRejection),
      isExpectedStorageFailure,
    );
  }

  validateConditionValues(args: ValidateConditionValuesArgs): Promise<ConditionValuesValidation> {
    return invoke("validate_condition_values", { payload: args });
  }

  previewDateTimeFormat(
    projectId: string, columnId: string, pattern: string | null, requestId?: string,
  ): Promise<DateTimeFormatPreview> {
    return invoke("preview_datetime_format", {
      request: { projectId, columnId, pattern },
      ...(requestId ? { requestId } : {}),
    });
  }

  saveDateTimeFormat({ expected, ...request }: DateTimeFormatEdit): Promise<DateTimeFormatSetting> {
    return acceptSave(
      () => invoke<DateTimeFormatSetting>("save_datetime_format", { request, expected }).catch(rethrowStorageRejection),
      isExpectedStorageFailure,
    );
  }

  columnStats(args: ColumnStatsArgs): Promise<ColumnStats> {
    return invokePayload("column_stats", args);
  }

  listProjectTags(args: ListProjectTagsArgs): Promise<Wire.TagInventory> {
    return invokeOwned("list_project_tags", {
      payload: { projectId: args.projectId, offset: args.offset ?? 0 },
    }, args);
  }

  histogram(args: HistogramArgs): Promise<Histogram> {
    return invokePayload("histogram", args);
  }

  timeAnalysis(args: TimeAnalysisArgs): Promise<TimeAnalysis> {
    return invokePayload("time_analysis", args);
  }

  queryProjectRows(
    args: QueryProjectRowsArgs
  ): Promise<QueryProjectRowsResponse> {
    return invokeOwned("query_project_rows", {
      pageColumns: args.pageColumns,
      selectedRowIds: args.selectedRowIds,
      payload: {
        projectId: args.projectId,
        offset: args.offset ?? null,
        limit: args.limit ?? null,
        ...queryFields(args),
      },
    }, args);
  }

  locateProjectRow(args: LocateProjectRowArgs): Promise<LocateProjectRowResponse> {
    return invokePayload("locate_project_row", args);
  }

  getCell(args: GetCellArgs): Promise<GetCellResult> {
    return invokePayload("get_cell", args);
  }

  getComparisonRows(args: ComparisonRows): Promise<ComparedRow[]> {
    const { requestId, ...payload } = args;
    return invokeResult("get_comparison_rows", payload, args);
  }

  getRowCells(args: GetRowCellsArgs): Promise<GetRowCellsResult> {
    return invokePayload("get_row_cells", args);
  }

  groupTree(args: GroupTreeArgs): Promise<GroupTreeResponse> {
    return invokePayload("group_tree", args);
  }

  openGroupCsv(args: OpenGroupCsvArgs): Promise<ProjectSummary> {
    return this.openAnalysisCsv("open_group_csv", args, "Grouping");
  }

  countLog(args: Wire.LogQuery & RequestOwned): Promise<Wire.LogCount> {
    return this.pendingAnalysisReads.run(args.requestId, async signal => {
      await awaitAnnotationWritesChecked([args.projectId], "Log results", signal);
      return invokePayload<Wire.LogCount>("count_log", args);
    });
  }

  openLogsCsv(args: Wire.OpenLogsPayload & RequestOwned): Promise<ProjectSummary> {
    return this.openAnalysisCsv("open_logs_csv", args, "Log results");
  }

  openNearbyCsv(args: NearbyIntent & RequestOwned): Promise<ProjectSummary> {
    return this.openAnalysisCsv("open_nearby_csv", args, "Nearby events");
  }

  bulkPreview(args: BulkAnnotateArgs): Promise<BulkCount> {
    return invokeResult("bulk_preview", bulkFields(args), args);
  }

  bulkApply(args: BulkAnnotateArgs, isCurrent: () => boolean): Promise<BulkApplied | null> {
    if (!isCurrent()) return Promise.resolve(null);
    const snapshot = structuredClone(args);
    // Reserve the whole Apply before its internal preview: an export or later
    // edit must not overtake the user's accepted operation while it counts rows.
    return queueAnnotationWrite(snapshot.projectId, () => this.performBulkApply(snapshot, isCurrent),
      { expectedFailure: isResultChanged });
  }

  private performBulkApply(args: BulkAnnotateArgs, isCurrent: () => boolean): Promise<BulkApplied | null> {
    return applyBulkAnnotation({
      bulkPreview: payload => this.bulkPreview(payload),
      bulkUpdate: payload => this.performBulkUpdate(payload),
    }, args, { isCurrent });
  }

  bulkUpdate(args: BulkAnnotateArgs): Promise<BulkApplied> {
    const snapshot = structuredClone(args);
    return queueAnnotationWrite(snapshot.projectId, () => this.performBulkUpdate(snapshot),
      { expectedFailure: isResultChanged });
  }

  private async performBulkUpdate(args: BulkAnnotateArgs): Promise<BulkApplied> {
    const result = await invokeResult<Wire.BulkApplied>("bulk_update", bulkFields(args), args);
    if (result.updated > 0) markBulkAnnotationsChanged(args.projectId, result.revision);
    return result;
  }

  async bulkUndo(args: BulkUndoArgs): Promise<BulkApplied> {
    const snapshot = structuredClone(args);
    return queueAnnotationWrite(snapshot.projectId, async () => {
      const result = await invokeOwned<Wire.BulkApplied>("bulk_undo", {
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
      if (result.updated > 0) markBulkAnnotationsChanged(snapshot.projectId, result.revision);
      return result;
    }, { expectedFailure: isBulkUndoRejected });
  }

  saveIocs(args: SaveIocsArgs): Promise<void> {
    return acceptSave(() => this.performSaveIocs(args), error =>
      isIocRuleSourceError(error) || isExpectedStorageFailure(error));
  }

  applyIocRule(args: ApplyIocRuleArgs, progress: IocApplyProgress): Promise<IocApplyResult> {
    const snapshot = structuredClone(args);
    // Reserve before saving definitions so later edits and exports cannot overtake Apply.
    return queueAnnotationWrite(snapshot.projectId, () => persistAndApplyIocRule({
      saveIocs: payload => this.performSaveIocs(payload),
      bulkApply: (payload, isCurrent) => this.performBulkApply(payload, isCurrent),
    }, snapshot, progress), { expectedFailure: error =>
      isIocRuleSourceError(error) || isExpectedStorageFailure(error) || isResultChanged(error) });
  }

  private performSaveIocs(args: SaveIocsArgs): Promise<void> {
    return invoke<void>("save_iocs", { payload: args }).catch(rethrowIocRuleError);
  }

  importIocs(args: ImportIocsArgs): Promise<IocEntry[]> {
    return acceptSave(
      () => invoke<IocEntry[]>("import_iocs", { payload: args }).catch(rethrowIocRuleError),
      error => isIocRuleSourceError(error) || isExpectedStorageFailure(error),
    );
  }

  exportIocs(args: ExportIocsArgs): Promise<void> {
    return acceptSave(() => invoke<void>("export_iocs", {
      payload: {
        projectId: args.projectId,
        destination: args.destination,
        allowOverwrite: args.allowOverwrite ?? false,
        entries: args.entries ?? null,
      },
    }).catch(rethrowIocRuleError), error =>
      isIocRuleSourceError(error) || isExpectedStorageFailure(error));
  }

  savePreset(args: SavePresetArgs): Promise<void> {
    return acceptSave(
      () => invoke<void>("save_preset", {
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
      }).catch(rethrowStorageRejection),
      isExpectedStorageFailure,
    );
  }

  loadPreset(args: LoadPresetArgs): Promise<PresetData> {
    return invoke("load_preset", {
      payload: {
        projectId: args.projectId ?? null,
        source: args.source,
      },
    });
  }

  async updateFlag(args: UpdateFlagArgs): Promise<UpdateFlagResult> {
    const { tagFilter, ...edit } = args;
    const snapshot = structuredClone(edit);
    const fields = annotationFields(snapshot);
    const predicates = tagFilter && {
      search: tagFilter.filters.search, condition: conditionTags(tagFilter.filters.condition),
      matchedRevision: tagFilter.matchedRevision,
    };
    return queueAnnotationWrite(snapshot.projectId, async () => {
      const { change, tagMatchChanged, ...result } = await invoke<Wire.UpdateFlagResponse>("update_flag", {
        payload: {
          projectId: snapshot.projectId,
          row_index: snapshot.rowIndex,
          ...(predicates && { tagFilter: predicates }),
          ...(snapshot.expectedMemo !== undefined ? { expectedMemo: snapshot.expectedMemo } : {}),
          ...fields,
        },
      }).catch(error => {
        if (isResultChanged(error) || isMemoConflict(error)) {
          markBulkAnnotationsChanged(snapshot.projectId);
        }
        rethrowStorageRejection(error);
      });
      if (change) {
        // A queued edit may complete after the user has applied a different filter.
        const event = tagMatchChanged === false ? { ...change, unchangedTagsFor: tagFilter?.filters } : change;
        markAnnotationsChanged(snapshot.projectId, event, result.revision);
      }
      return { ...result, changed: Boolean(change) };
    }, { expectedFailure: error =>
      isMemoConflict(error) || isResultChanged(error) || isExpectedStorageFailure(error),
    affectsFilters: Object.keys(fields).some(key => key !== "memo") });
  }

  loadViewState(args: LoadViewStateArgs): Promise<LoadViewStateResult> {
    return invoke("load_view_state", {
      request: { projectId: args.projectId },
    });
  }

  saveViewState(args: SaveViewStateArgs): Promise<string | null> {
    // View callbacks may already be accepted by saveWorkspaceView's queue.
    return trackAcceptedSave(
      invoke<string | null>("save_view_state", { payload: args }).catch(rethrowStorageRejection),
      isExpectedStorageFailure,
    );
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
    return this.pendingExports.run(requestId, signal =>
      queueAfterAnnotationWrites(snapshot.projectId, () => invokeResult<ExportResult>("export_project", {
        projectId: snapshot.projectId,
        destination: snapshot.destination,
        allowOverwrite: snapshot.allowOverwrite ?? false,
        scope: snapshot.scope ?? "filtered",
        ...queryFields(snapshot, null),
        columns: snapshot.columns ?? null,
        rowIndices: snapshot.rowIndices ?? null,
        includeAnnotations: snapshot.includeAnnotations ?? true,
      }, snapshot), signal).catch(rethrowStorageRejection),
    );
  }

  cancelRequest(requestId: string): Promise<number> {
    this.pendingAnalysisReads.cancel(requestId);
    return invoke("cancel_request_jobs", { requestId });
  }

  cancelOperation(requestId: string): Promise<number> {
    this.pendingExports.cancel(requestId);
    return invoke("cancel_operation_request", { requestId });
  }
}

export function createBackend(): Backend {
  return new NativeBackend();
}
