import type { BulkDraft } from "../annotations/bulkAnnotation";
import { analysisDefaults } from "../generated/engine.ts";

export interface TimeAnalysisInputs {
  // Null is uninitialized. An empty string is an explicit choice.
  column: string | null;
  gapSeconds: number | null;
  sessionMinutes: number | null;
  burstWindowSeconds: number | null;
  burstMin: number | null;
}

export const DEFAULT_TIME_ANALYSIS_INPUTS: Readonly<TimeAnalysisInputs> = {
  column: null,
  ...analysisDefaults.time,
};

export interface ColumnStatsInputs {
  column: string;
  histogramMode: "auto" | "datetime";
  rareMax: number | null;
  bucketCount: number | null;
}

export const DEFAULT_COLUMN_STATS_INPUTS: Readonly<ColumnStatsInputs> = {
  column: "",
  histogramMode: "auto",
  ...analysisDefaults.stats,
};

export interface TimelineInputs {
  column: string | null;
  view: "flags" | "tags";
  fullPeriodScope: string | null;
}

export interface AnalysisInputs {
  bulk: BulkDraft | null;
  time: TimeAnalysisInputs;
  stats: ColumnStatsInputs;
  timeline: TimelineInputs;
}

export function initialAnalysisInputs(): AnalysisInputs {
  return {
    bulk: null,
    time: { ...DEFAULT_TIME_ANALYSIS_INPUTS },
    stats: { ...DEFAULT_COLUMN_STATS_INPUTS },
    timeline: { column: null, view: "flags", fullPeriodScope: null },
  };
}
