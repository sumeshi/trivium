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
  gapSeconds: 60,
  sessionMinutes: 30,
  burstWindowSeconds: 60,
  burstMin: 10,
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
  rareMax: 1,
  bucketCount: 50,
};

export interface TimelineInputs {
  column: string | null;
  view: "flags" | "tags";
  fullPeriodScope: string | null;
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
    timeline: { column: null, view: "flags", fullPeriodScope: null },
  };
}
