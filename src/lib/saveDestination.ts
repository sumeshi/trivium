import { invoke } from "@tauri-apps/api/core";
import { isExpectedStorageFailure, rethrowStorageRejection } from "./errors.ts";
import { trackAcceptedSave } from "./workspace/saveDrain.ts";

type CaseExport = "project" | "importReport" | "iocs" | "preset";
type DefinitionExport = "theme" | "pattern";

export function chooseSaveDestination(kind: CaseExport, suggestedName: string, projectId: string): Promise<string | null>;
export function chooseSaveDestination(kind: DefinitionExport, suggestedName: string): Promise<string | null>;
export function chooseSaveDestination(kind: CaseExport | DefinitionExport, suggestedName: string, projectId: string | null = null): Promise<string | null> {
  return invoke("choose_save_destination", { kind, suggestedName, projectId });
}

export function forgetSaveDestination(kind: CaseExport, destination: string, projectId: string): Promise<void>;
export function forgetSaveDestination(kind: DefinitionExport, destination: string): Promise<void>;
export function forgetSaveDestination(kind: CaseExport | DefinitionExport, destination: string, projectId: string | null = null): Promise<void> {
  return invoke<void>("forget_save_destination", { kind, projectId, destination }).catch(() => {});
}

export function exportDefinitionFile(kind: DefinitionExport, destination: string, contents: string): Promise<void> {
  return trackAcceptedSave(
    invoke<void>("export_definition_file", { kind, destination, contents }).catch(rethrowStorageRejection),
    isExpectedStorageFailure,
  );
}
