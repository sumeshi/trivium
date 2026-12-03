export interface TimeAnalysisInputs {
  column: string;
  gapSeconds: number | null;
  sessionMinutes: number | null;
  burstWindowSeconds: number | null;
  burstMin: number | null;
}

export const DEFAULT_TIME_ANALYSIS_INPUTS: Readonly<TimeAnalysisInputs> = {
  column: "",
  gapSeconds: 60,
  sessionMinutes: 30,
  burstWindowSeconds: 60,
  burstMin: 10,
};
