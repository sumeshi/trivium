import { rootGroup } from "../../src/lib/stores/condition.ts";
import { emptySelection } from "../../src/lib/table/selection.ts";
import type { ViewState } from "../../src/lib/types.ts";
import type { WorkspaceSession } from "../../src/lib/workspace/session.ts";
import { emptyHistory } from "../../src/lib/workspace/viewState.ts";

export function viewState(search = ""): ViewState {
  return {
    search, searchColumns: [], condition: null, flagFilter: "all", bookmarkedOnly: false,
    sortKey: null, sortDirection: "asc", hiddenColumns: [], columnWidths: {}, logicalRow: 0,
  };
}

export function tabSession(projectId: string, search: string, writable = true): WorkspaceSession {
  return {
    projectId, view: viewState(search), sourceColumns: ["c1"], rowSelection: emptySelection(),
    selectionSignature: "scope", history: emptyHistory(rootGroup(), 0), scrollLeft: 0, writable,
  };
}
