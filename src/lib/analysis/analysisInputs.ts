import { analysisDefaults } from "../generated/engine.ts";
import type { TimelineRange } from "./timelineRange.ts";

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
  // A null viewport requests auto-focus. A null range requests the full period.
  viewport: { scope: string; range: TimelineRange | null } | null;
}

export interface AnalysisInputs {
  time: TimeAnalysisInputs;
  stats: ColumnStatsInputs;
  timeline: TimelineInputs;
}

export function initialAnalysisInputs(): AnalysisInputs {
  return {
    time: { ...DEFAULT_TIME_ANALYSIS_INPUTS },
    stats: { ...DEFAULT_COLUMN_STATS_INPUTS },
    timeline: { column: null, view: "flags", viewport: null },
  };
}
