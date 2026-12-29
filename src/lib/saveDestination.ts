import { invoke } from "@tauri-apps/api/core";
import { errorMessage, rethrowStorageRejection } from "./errors.ts";
import { acceptSavePreparation, trackAcceptedSave } from "./workspace/saveDrain.ts";
import { displayName } from "./ipcValues.ts";
import { shortLogLabel } from "./utils/logLabels.ts";
import { queueToast } from "./utils/toast.ts";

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

interface ProjectFile {
  kind: "project" | "preset" | "importReport";
  projectId: string;
  suggestedName: string;
  sourceName: string;
  isCurrent: () => boolean;
  write: (destination: string) => Promise<void | boolean>;
}

/** The picker belongs to the tab. Once accepted, the write can outlive it. */
export function saveProjectFile({ kind, projectId, suggestedName, sourceName, isCurrent, write }: ProjectFile) {
  return acceptSavePreparation(async () => {
    const destination = await chooseSaveDestination(kind, suggestedName, projectId);
    if (!destination) return false;
    if (!isCurrent()) {
      await forgetSaveDestination(kind, destination, projectId);
      return false;
    }
    // A closed tab may no longer be in the list used to distinguish same-name logs.
    const label = shortLogLabel({ id: projectId, name: displayName(sourceName) });
    try {
      const result = await write(destination);
      if (result === false) {
        await forgetSaveDestination(kind, destination, projectId);
        return false;
      }
    } catch (error) {
      await forgetSaveDestination(kind, destination, projectId);
      if (kind === "project" || isCurrent()) throw error;
      const action = kind === "preset" ? "save preset" : "export import report";
      queueToast(`Could not ${action} for ${label}. ${errorMessage(error)}`, "error");
      return false;
    }
    if (kind === "project" || isCurrent()) return true;
    const action = kind === "preset" ? "Preset saved" : "Exported import report";
    queueToast(`${action} for ${label}.`, "success");
    return false;
  });
}

export function exportDefinitionFile(kind: DefinitionExport, destination: string, contents: string): Promise<void> {
  return trackAcceptedSave(
    invoke<void>("export_definition_file", { kind, destination, contents }).catch(rethrowStorageRejection),
  );
}
