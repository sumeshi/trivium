import type { Backend } from '../backend';
import type * as Wire from '../generated/engine';

export type ExtractPayload = Wire.ExtractPayload;
export interface ExtractIntent { request: ExtractPayload; sourceName: string }
export interface ExtractPanelState {
  open: boolean;
  selectedColumns: string[] | null;
  scope: 'all' | 'filtered';
}
export interface ExtractPending {
  projectId: string;
  sourceName: string;
  requestId: string;
  jobId: number | null;
  done: number;
  total: number | null;
  message: string;
}

export type ExtractBackend = Pick<Backend, 'extractValues' | 'deleteProject' | 'cancelRequest'>;
