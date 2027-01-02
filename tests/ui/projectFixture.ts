import manifest from "../../package.json" with { type: "json" };
import type { LoadProjectResponse, RecentProject } from "../../src/lib/types.ts";

export const version = manifest.version;

export function summary(id: string, name = id): RecentProject {
  return { meta: {
    id, name, source_file_name: name, description: null, source_sha256: null, source_path: null,
    created_with_version: version, created_at: "2026-11-15", total_records: 2, flagged_records: 0,
  } };
}

export function detail({ meta }: RecentProject): LoadProjectResponse {
  return {
    project: { meta: { ...meta, source_format: null, source_size: null, has_json_types: false, columns: [] } },
    columns: [], column_max_chars: {}, column_kinds: {}, iocs: [],
  };
}

export function workspaceDetail(id: string, total: number, fileName: string | null = null): LoadProjectResponse {
  const project = summary(id);
  project.meta.source_file_name = fileName;
  project.meta.total_records = total;
  return { ...detail(project), columns: ["c1"] };
}
