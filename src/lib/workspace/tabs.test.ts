import assert from "node:assert/strict";
import { test } from "node:test";
import { viewState } from "../../../tests/ui/viewFixture.ts";
import { get } from "svelte/store";
import { createWorkspaceController } from "./controller.ts";
import { createProjectController } from "../stores/projects.ts";
import { saveWorkspaceView, waitForWorkspaceSave } from "./session.ts";
import type { Backend } from "../backend.ts";
import type { LoadProjectResponse, ProjectListing, ProjectSummary, ViewState } from "../types.ts";
import { workspaceDetail } from "../../../tests/ui/projectFixture.ts";

const detail = (id: string) => workspaceDetail(id, 100, `${id}.csv`);
const summary = (id: string) => detail(id).project;

function fixture(overrides: Partial<Backend> = {}) {
  let deleted = 0;
  const projects = [summary("a"), summary("b"), summary("c")];
  const backend = {
    listProjects: async () => ({ projects, warnings: [] }),
    loadProject: async (id: string) => detail(id),
    deleteProject: async () => { deleted += 1; },
    saveProjectDescription: async () => {},
    ...overrides,
  } as Backend;
  return { controller: createProjectController(backend), backend, projects, deleted: () => deleted };
}

test("saved-case discovery failures remain visible until a successful retry without losing open tabs", async () => {
  let failed = true;
  const { controller, projects } = fixture({ listProjects: async () => {
    if (failed) throw new Error("Cannot read saved case; its files were preserved.");
    return { projects: [summary("a"), summary("b"), summary("c")], warnings: [] };
  } });
  await assert.rejects(controller.loadProjects(), /Cannot read saved case/);
  assert.deepEqual(get(controller.state).projectWarnings, [{ project_id: null, message: "Cannot read saved case; its files were preserved." }]);
  assert.equal(get(controller.state).projectsLoaded, false);
  assert.equal(get(controller.state).isLoadingProjects, false);
  failed = false;
  await controller.loadProjects();
  assert.deepEqual(get(controller.state).projectWarnings, []);
  assert.deepEqual(get(controller.state).projects, projects);
  await controller.selectProject("a");
  failed = true;
  await assert.rejects(controller.loadProjects(true), /Cannot read saved case/);
  assert.deepEqual(get(controller.state).projects, projects);
  assert.deepEqual(get(controller.state).openProjectIds, ["a"]);
  assert.equal(get(controller.state).projectDetail?.project.meta.id, "a");
  assert.match(get(controller.state).projectWarnings[0].message, /files were preserved/);
  controller.dispose();
});

test("a late discovery failure cannot replace a newer successful project list", async () => {
  const old = Promise.withResolvers<ProjectListing>();
  let calls = 0;
  const { controller, projects } = fixture({ listProjects: () => ++calls === 1 ? old.promise : Promise.resolve({ projects: [summary("a"), summary("b"), summary("c")], warnings: [] }) });
  const first = controller.loadProjects();
  await controller.loadProjects(true);
  old.reject(new Error("stale discovery failure"));
  await first;
  assert.deepEqual(get(controller.state).projectWarnings, []);
  assert.equal(get(controller.state).projectsLoaded, true);
  assert.deepEqual(get(controller.state).projects, projects);
  controller.dispose();
});

test("saved IOC definitions update only the active case metadata without reopening its view", async () => {
  let loads = 0;
  const { controller, backend } = fixture({
    loadProject: async id => {
      loads += 1;
      return { ...detail(id), ioc_error: id === "a" ? { message: "Invalid rules", revision: "bad" } : undefined };
    },
    saveIocs: async ({ expected }) => { assert.equal(expected, "bad"); },
  });
  await controller.selectProject("a");
  const before = get(controller.state);
  let entries: LoadProjectResponse["iocs"] = [];
  const workspace = createWorkspaceController((id, saved) => {
    entries = saved;
    controller.updateIocs(id, saved);
  });
  workspace.backend.set(backend);
  const unsubscribe = controller.state.subscribe(state => workspace.projectDetail.set(state.projectDetail));
  workspace.iocEditor.initialize("a", []);
  const draft = workspace.iocEditor.addCell("c1", ' "evidence" ');
  workspace.iocEditor.selectForApply(draft, false);
  let publications = 0;
  const stop = workspace.projectDetail.subscribe(detail => { if (detail?.iocs.length) publications += 1; });
  assert.equal(await workspace.iocEditor.save(), true);
  assert.equal(publications, 1);
  stop();
  unsubscribe();
  entries[0].cell!.value = "later draft edit";
  workspace.dispose();
  const after = get(controller.state);
  assert.equal(loads, 1);
  assert.equal(after.projectDetail?.ioc_error, undefined);
  assert.equal(after.projectDetail?.iocs[0].cell?.value, ' "evidence" ');
  assert.equal(after.projectDetail?.project, before.projectDetail?.project);
  assert.equal(after.openProjectIds, before.openProjectIds);
  await controller.selectProject("b");
  controller.updateIocs("a", entries);
  assert.deepEqual(get(controller.state).projectDetail?.iocs, []);
  assert.equal(loads, 2);
  controller.dispose();
});

test("Recent appends unique tabs, checks duplicates within the batch and loads only its first selection", async () => {
  const loaded: string[] = [], prompts: string[][] = [];
  const { backend, projects } = fixture({ loadProject: async id => { loaded.push(id); return detail(id); } });
  projects[0].meta.source_sha256 = projects[1].meta.source_sha256 = "a".repeat(64);
  const controller = createProjectController(backend, { canNavigate: mode => mode === "explicit", confirmDuplicate: async (...names) => {
    prompts.push(names);
    return prompts.length > 1;
  } });
  await controller.loadProjects();
  await controller.selectProject("c");
  await controller.adoptTemporaryProject(summary("temporary"), false);
  await controller.selectProject(["missing", "temporary", "a", "b", "a", "c"]);
  assert.deepEqual(get(controller.state).openProjectIds, ["c", "temporary", "a"]);
  assert.equal(get(controller.state).selectedProjectId, "a");
  await controller.selectProject(["a", "b", "c"]);
  assert.deepEqual(get(controller.state).openProjectIds, ["c", "temporary", "a", "b"]);
  assert.deepEqual(loaded, ["c", "a"]);
  assert.deepEqual(prompts, [["b.csv", "a.csv"], ["b.csv", "a.csv"]]);
  controller.dispose();
});

test("duplicate prompts distinguish matching filenames by path, then by project", async () => {
  const { backend, projects } = fixture();
  for (const { meta } of projects) {
    meta.source_sha256 = "a".repeat(64);
    meta.source_file_name = "access.csv";
    meta.source_path = meta.id === "b" ? "/b/access.csv" : "/a/access.csv";
  }
  const prompts: string[][] = [];
  const controller = createProjectController(backend, { confirmDuplicate: async (...names) => {
    prompts.push(names);
    return false;
  } });
  await controller.loadProjects();
  await controller.selectProject(["a", "b", "c"]);
  assert.deepEqual(prompts, [["/b/access.csv", "/a/access.csv"], ["/a/access.csv [c]", "/a/access.csv [a]"]]);
  controller.dispose();
});

test("late duplicate confirmation cannot take over a newer selection or add partial tabs", async () => {
  const { backend, projects } = fixture();
  projects[0].meta.source_sha256 = projects[1].meta.source_sha256 = "a".repeat(64);
  const held = Promise.withResolvers<boolean>();
  const controller = createProjectController(backend, { confirmDuplicate: () => held.promise });
  await controller.loadProjects();
  const opening = controller.selectProject(["a", "b"]);
  await controller.selectProject("c");
  held.resolve(true);
  assert.equal(await opening, false);
  assert.deepEqual(get(controller.state).openProjectIds, ["c"]);
  controller.dispose();
});

test("opening and closing compact tabs never deletes saved projects or caches inactive rows", async () => {
  const { controller, deleted } = fixture();
  await controller.loadProjects();
  await controller.selectProject("a");
  await controller.selectProject("b");
  await controller.selectProject("c");
  assert.deepEqual(get(controller.state).openProjectIds, ["a", "b", "c"]);
  await controller.closeProjects(["b"]);
  assert.equal(get(controller.state).selectedProjectId, "c");
  await controller.closeProjects(["c"]);
  assert.equal(get(controller.state).selectedProjectId, "a");
  await controller.closeProjects(["a"]);
  assert.equal(get(controller.state).selectedProjectId, null);
  assert.equal(get(controller.state).projectDetail, null);
  assert.equal(get(controller.state).projects.length, 3);
  assert.equal(deleted(), 0);
  await controller.selectProject("b");
  assert.equal(get(controller.state).projectDetail?.project.meta.id, "b");
});

test("late project details cannot replace the active tab", async () => {
  const a = Promise.withResolvers<LoadProjectResponse>();
  const b = Promise.withResolvers<LoadProjectResponse>();
  const { controller } = fixture({ loadProject: (id) => id === "a" ? a.promise : b.promise });
  const first = controller.selectProject("a");
  const second = controller.selectProject("b");
  b.resolve(detail("b"));
  await second;
  a.resolve(detail("a"));
  await first;
  assert.equal(get(controller.state).selectedProjectId, "b");
  assert.equal(get(controller.state).projectDetail?.project.meta.id, "b");
  assert.deepEqual(get(controller.state).openProjectIds, ["a", "b"]);
});

test("an unreadable selected case retains an owned error and retries without another import or list scan", async () => {
  const retry = Promise.withResolvers<LoadProjectResponse>();
  const loads: string[] = [];
  let lists = 0, failed = true;
  const f = fixture({
    listProjects: async () => { lists += 1; return { projects: [summary("a"), summary("b")], warnings: [] }; },
    loadProject: async id => {
      loads.push(id);
      if (id === "b") return detail(id);
      if (failed) throw new Error("Project data file missing.");
      return retry.promise;
    },
    createProject: async () => { throw new Error("Retry must not import the source again"); },
  });
  await f.controller.loadProjects();
  await f.controller.selectProject("b");
  await assert.rejects(f.controller.selectProject("a"), /Project data file missing/);
  let state = get(f.controller.state);
  assert.equal(state.selectedProjectId, "a");
  assert.equal(state.projectDetail, null, "a failed case must never display the previous case's data");
  assert.equal(state.isLoadingDetail, false);
  assert.equal(state.detailError, "Project data file missing.");
  await f.controller.loadProjects(true);
  assert.equal(get(f.controller.state).detailError, "Project data file missing.", "refreshing Recent does not erase the failed case's reason");
  failed = false;
  const retrying = f.controller.selectProject("a");
  assert.equal(get(f.controller.state).detailError, "");
  assert.equal(get(f.controller.state).isLoadingDetail, true);
  retry.resolve(detail("a"));
  await retrying;
  state = get(f.controller.state);
  assert.equal(state.detailError, "");
  assert.equal(state.projectDetail?.project.meta.id, "a");
  assert.deepEqual(loads, ["b", "a", "a"]);
  assert.equal(lists, 2, "retry reads only the selected saved case");
  f.controller.dispose();
});

test("late case-load failures cannot replace a newer error and closing the failed case clears it", async () => {
  const old = Promise.withResolvers<LoadProjectResponse>();
  const f = fixture({ loadProject: id => id === "a" ? old.promise : Promise.reject("Current case is unreadable.") });
  const first = f.controller.selectProject("a");
  await assert.rejects(f.controller.selectProject("b"));
  assert.equal(get(f.controller.state).detailError, "Current case is unreadable.");
  old.reject(new Error("Stale case load failed."));
  await first;
  assert.equal(get(f.controller.state).selectedProjectId, "b");
  assert.equal(get(f.controller.state).detailError, "Current case is unreadable.");
  await f.controller.closeProjects(["a"]);
  assert.equal(get(f.controller.state).detailError, "Current case is unreadable.");
  await f.controller.closeProjects(["b"]);
  assert.equal(get(f.controller.state).selectedProjectId, null);
  assert.equal(get(f.controller.state).detailError, "");
  f.controller.dispose();
  assert.equal(get(f.controller.state).detailError, "");
});

test("closing a tab and refreshing Recent publish the replacement with its own read", async () => {
  for (const action of ["close", "refresh"]) {
    const { controller, backend } = fixture();
    await controller.loadProjects();
    await controller.selectProject("a");
    await controller.selectProject("b");
    const pending = Promise.withResolvers<LoadProjectResponse>();
    backend.loadProject = () => pending.promise;
    backend.listProjects = async () => ({ projects: [summary("a")], warnings: [] });
    const selections: Promise<boolean>[] = [];
    const stop = controller.state.subscribe(state => {
      if (state.selectedProjectId === "a" && state.isLoadingDetail) selections.push(controller.selectProject("a"));
    });
    const switching = action === "close" ? controller.closeProjects(["b"]) : controller.loadProjects(true);
    await Promise.resolve();
    pending.reject(new Error("Read failed"));
    await assert.rejects(switching, /Read failed/);
    assert.deepEqual(await Promise.all(selections), [false], action);
    stop();
    controller.dispose();
  }
});

test("closing a loading tab invalidates both its late success and late failure", async () => {
  for (const reject of [false, true]) {
    const response = Promise.withResolvers<LoadProjectResponse>();
    const { controller } = fixture({ loadProject: () => response.promise });
    const loading = controller.selectProject("a");
    await controller.closeProjects(["a"]);
    if (reject) response.reject(new Error("late failure"));
    else response.resolve(detail("a"));
    await loading;
    assert.equal(get(controller.state).selectedProjectId, null);
    assert.equal(get(controller.state).projectDetail, null);
    assert.equal(get(controller.state).isLoadingDetail, false);
    assert.deepEqual(get(controller.state).openProjectIds, []);
  }
});

test("an import finishing after a user switches tabs does not steal the active tab", async () => {
  const imported = Promise.withResolvers<ProjectSummary>();
  const { controller } = fixture({ createProject: () => imported.promise });
  await controller.loadProjects();
  controller.setPendingFiles(["/tmp/c.csv"]);
  const creating = controller.createProjects();
  await controller.selectProject("b");
  imported.resolve(summary("c"));
  await creating;
  assert.equal(get(controller.state).selectedProjectId, "b");
  assert.equal(get(controller.state).projectDetail?.project.meta.id, "b");
  assert.deepEqual(get(controller.state).openProjectIds, ["b", "c"]);
});

test("only changed summaries from the active tab publish project updates", async () => {
  const { controller } = fixture();
  await controller.loadProjects();
  await controller.selectProject("a");
  const stale = controller.beginSummary("a");
  await controller.selectProject("b");
  let publications = 0;
  const unsubscribe = controller.state.subscribe(() => publications++);
  stale(99);
  controller.beginSummary("b")(0);
  assert.equal(publications, 1);
  controller.beginSummary("b")(4);
  assert.equal(publications, 2);
  assert.equal(get(controller.state).projectDetail?.project.meta.flagged_records, 4);
  assert.equal(get(controller.state).projects[1].meta.flagged_records, 4);
  unsubscribe();
  controller.dispose();
});

test("saving one field preserves independently refreshed metadata in Recent", async () => {
  const datetimeFormats = { c1: "yyyyMMdd", c2: "dd/MM/yyyy" };
  const { controller, projects } = fixture({
    loadProject: async id => ({ ...detail(id), columns: ["c1", "c2"], column_kinds: { c1: "string", c2: "string" } }),
    saveDateTimeFormat: async () => ({ datetimeFormats }),
  });
  await controller.selectProject("a");
  projects[0].meta.description = "From another window";
  projects[0].meta.flagged_records = 25;
  await controller.loadProjects(true);
  await controller.saveDateTimeFormat({ projectId: "a", columnId: "c1", pattern: "yyyyMMdd", expected: null });
  const recent = () => get(controller.state).projects[0].meta;
  assert.equal(recent().description, "From another window");
  assert.deepEqual(get(controller.state).projectDetail?.column_kinds, { c1: "datetime", c2: "datetime" });
  await controller.saveDescription("a", "From another window", "Edited");
  assert.equal(recent().flagged_records, 25);
  assert.ok(!("datetime_formats" in recent()));
  assert.deepEqual(get(controller.state).projectDetail?.project.meta.datetime_formats, datetimeFormats);
  const before = get(controller.state).projectDetail;
  controller.updateFlagCount("a", 0);
  assert.equal(recent().flagged_records, 0);
  assert.equal(get(controller.state).projectDetail, before);
  controller.dispose();
});

test("a late datetime reset cannot replace a reopened tab's column kinds", async () => {
  const pending = Promise.withResolvers<{ datetimeFormats: null }>();
  const started = Promise.withResolvers<void>();
  const { controller } = fixture({
    loadProject: async id => ({ ...detail(id), column_kinds: { c1: "datetime" } }),
    saveDateTimeFormat: async () => { started.resolve(); return pending.promise; },
  });
  await controller.selectProject("a");
  const saving = controller.saveDateTimeFormat({ projectId: "a", columnId: "c1", pattern: null, expected: null });
  await started.promise;
  await controller.selectProject("b");
  await controller.selectProject("a");
  pending.resolve({ datetimeFormats: null });
  await saving;
  assert.equal(get(controller.state).projectDetail?.column_kinds.c1, "datetime");
  controller.dispose();
});

test("Recent and the active tab share the newest description in either reply order", async () => {
  for (const detailFirst of [false, true]) {
    for (const newerDetail of [false, true]) {
      const list = Promise.withResolvers<ProjectListing>();
      const read = Promise.withResolvers<LoadProjectResponse>();
      const { controller } = fixture({ listProjects: () => list.promise, loadProject: () => read.promise });
      const item = summary("a");
      item.meta.description = "From Recent";
      const loaded = detail("a");
      loaded.project.meta.description = "From detail";
      const opening = newerDetail ? undefined : controller.selectProject("a");
      const listing = controller.loadProjects();
      const active = opening ?? controller.selectProject("a");
      const finishList = () => { list.resolve({ projects: [item], warnings: [] }); return listing; };
      const finishRead = () => { read.resolve(loaded); return active; };
      for (const finish of detailFirst ? [finishRead, finishList] : [finishList, finishRead]) await finish();
      const expected = newerDetail ? "From detail" : "From Recent";
      assert.equal(get(controller.state).projects[0].meta.description, expected);
      assert.equal(get(controller.state).projectDetail?.project.meta.description, expected);
      controller.dispose();
    }
  }
});

test("a delayed description save cannot undo a later edit read by Recent", async () => {
  for (const listStartsFirst of [false, true]) {
    for (const listEndsFirst of [false, true]) {
      const write = Promise.withResolvers<void>();
      const listing = Promise.withResolvers<ProjectListing>();
      const { controller, projects } = fixture({
        saveProjectDescription: () => write.promise, listProjects: () => listing.promise,
      });
      await controller.selectProject("a");
      const started = listStartsFirst ? controller.loadProjects(true) : undefined;
      const saving = controller.saveDescription("a", null, "Local");
      const reading = started ?? controller.loadProjects(true);
      projects[0].meta.description = "External";
      const finishList = () => { listing.resolve({ projects, warnings: [] }); return reading; };
      const finishSave = () => { write.resolve(); return saving; };
      for (const finish of listEndsFirst ? [finishList, finishSave] : [finishSave, finishList]) await finish();
      assert.equal(get(controller.state).projects[0].meta.description, "External");
      assert.equal(get(controller.state).projectDetail?.project.meta.description, "External");
      controller.dispose();
    }
  }
});

test("Recent accepts counts from a newer page but never from an older page, in either reply order", async () => {
  for (const pageFirst of [true, false]) {
    for (const newerPage of [false, true]) {
      const pending = Promise.withResolvers<ProjectListing>();
      const { controller } = fixture({ listProjects: () => pending.promise });
      await controller.selectProject("a");
      const before = controller.beginSummary("a");
      const listing = controller.loadProjects(true);
      const page = newerPage ? controller.beginSummary("a") : before;
      const item = summary("a");
      item.meta.flagged_records = 2;
      if (pageFirst) page(1);
      pending.resolve({ projects: [item], warnings: [] });
      await listing;
      if (!pageFirst) page(1);
      assert.equal(get(controller.state).projects[0].meta.flagged_records, newerPage ? 1 : 2);
      controller.dispose();
    }
  }
});

test("Recent keeps edits made during discovery and accepts later refreshes", async () => {
  const pending = Promise.withResolvers<ProjectListing>();
  const { controller, backend } = fixture({ listProjects: () => pending.promise });
  await controller.selectProject("a");
  controller.updateFlagCount("a", 7);
  const read = controller.loadProjects(true);
  const saved = summary("a");
  saved.meta.description = "Edited";
  backend.listProjects = async () => ({ projects: [saved, summary("new")], warnings: [] });
  await controller.saveDescription("a", null, "Edited");
  controller.updateFlagCount("a", 7);
  pending.resolve({ projects: [summary("a"), summary("new")], warnings: [] });
  await read;
  const [edited, discovered] = get(controller.state).projects;
  assert.equal(edited.meta.description, "Edited");
  assert.equal(edited.meta.flagged_records, 7);
  assert.equal(discovered.meta.id, "new");
  backend.listProjects = async () => ({ projects: [summary("a")], warnings: [] });
  await controller.loadProjects(true);
  assert.deepEqual(get(controller.state).projects, [summary("a")]);
  controller.dispose();
});

test("view saves stay ordered across tab instances and reopening waits for the final write", async () => {
  const oldWrite = Promise.withResolvers<void>();
  const calls: string[] = [];
  const backend = { saveViewState: async ({ state }: { state: ViewState }) => {
    calls.push(state.search);
    if (state.search === "old") await oldWrite.promise;
    return "saved";
  } };
  const first = saveWorkspaceView(backend, "project-save-order", viewState("old"));
  const secondState = viewState("new");
  const second = saveWorkspaceView(backend, "project-save-order", secondState);
  secondState.search = "mutated after snapshot";
  let reopened = false;
  const reopening = waitForWorkspaceSave("project-save-order").then(() => { reopened = true; });
  await Promise.resolve();
  await Promise.resolve();
  assert.deepEqual(calls, ["old"]);
  assert.equal(reopened, false);
  oldWrite.resolve();
  await Promise.all([first, second, reopening]);
  assert.deepEqual(calls, ["old", "new"]);
  assert.equal(reopened, true);
});

test("switching or closing a loading tab cancels only its owned native load", async () => {
  const a = Promise.withResolvers<LoadProjectResponse>(), b = Promise.withResolvers<LoadProjectResponse>();
  const cancelled: string[] = [], requests: string[] = [];
  const { controller } = fixture({
    loadProject: (id, requestId) => { requests.push(requestId!); return id === "a" ? a.promise : b.promise; },
    cancelRequest: async (requestId) => { cancelled.push(requestId); return 1; },
  });
  const first = controller.selectProject("a");
  const second = controller.selectProject("b");
  assert.deepEqual(cancelled, [requests[0]]);
  controller.dispose();
  assert.deepEqual(cancelled, requests);
  a.resolve(detail("a")); b.resolve(detail("b"));
  await Promise.all([first, second]);
  assert.equal(get(controller.state).projectDetail, null);
  assert.equal(get(controller.state).isLoadingDetail, false);
  assert.deepEqual(get(controller.state).openProjectIds, []);
});

test("deleting an active case closes its tab and settles teardown before native deletion", async () => {
  const teardown = Promise.withResolvers<void>();
  let deleted = false, enteredHook = false;
  const f = fixture({ deleteProject: async id => {
    assert.equal(id, "a");
    assert.equal(enteredHook, true);
    assert.equal(get(f.controller.state).selectedProjectId, "b");
    assert.ok(!get(f.controller.state).openProjectIds.includes("a"));
    deleted = true;
    f.projects.splice(f.projects.findIndex(project => project.meta.id === id), 1);
  } });
  await f.controller.loadProjects();
  await f.controller.selectProject("a");
  await f.controller.selectProject("b");
  await f.controller.selectProject("a");
  const deleting = f.controller.deleteProject("a", async () => {
    enteredHook = true;
    assert.equal(get(f.controller.state).selectedProjectId, "b");
    await teardown.promise;
  });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(deleted, false);
  assert.equal(enteredHook, true);
  await assert.rejects(f.controller.selectProject("a"), /being deleted/);
  await assert.rejects(f.controller.deleteProject("a"), /already being deleted/);
  teardown.resolve(); await deleting;
  assert.equal(deleted, true);
  assert.deepEqual(get(f.controller.state).openProjectIds, ["b"]);
  assert.equal(get(f.controller.state).selectedProjectId, "b");
  assert.ok(!get(f.controller.state).projects.some(project => project.meta.id === "a"));
  f.controller.dispose();
});

test("a failed deletion restores its open tab, view and selection without deleting saved metadata", async () => {
  const f = fixture({ deleteProject: async () => { throw new Error("could not move saved case"); } });
  await f.controller.loadProjects();
  await f.controller.selectProject("a");
  await f.controller.selectProject("b");
  await f.controller.selectProject("a");
  await assert.rejects(f.controller.deleteProject("a", async () => {
    assert.deepEqual(get(f.controller.state).openProjectIds, ["b"]);
  }), /could not move saved case/);
  assert.deepEqual(get(f.controller.state).openProjectIds, ["a", "b"]);
  assert.equal(get(f.controller.state).selectedProjectId, "a");
  assert.equal(get(f.controller.state).projectDetail?.project.meta.id, "a");
  assert.equal(get(f.controller.state).projects.length, 3);
  assert.deepEqual(get(f.controller.state).deletingProjectIds, new Set());
  await f.controller.selectProject("a"); // Deletion admission was released after failure.
  f.controller.dispose();
});

test("Recent retains pending deletions and removes only the acknowledged case without rescanning", async () => {
  const deletion = Promise.withResolvers<void>();
  let lists = 0;
  const f = fixture({
    listProjects: async () => { lists += 1; return { projects: [summary("a"), summary("b"), summary("c")], warnings: [] }; },
    deleteProject: () => deletion.promise,
  });
  await f.controller.loadProjects();
  await f.controller.selectProject("a");
  const deleting = f.controller.deleteProject("a");
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(get(f.controller.state).projects.map(project => project.meta.id), ["a", "b", "c"]);
  assert.deepEqual(get(f.controller.state).deletingProjectIds, new Set(["a"]));
  assert.equal(get(f.controller.state).isLoadingProjects, false);
  deletion.resolve();
  await deleting;
  assert.deepEqual(get(f.controller.state).projects.map(project => project.meta.id), ["b", "c"]);
  assert.deepEqual(get(f.controller.state).deletingProjectIds, new Set());
  assert.equal(lists, 1, "A confirmed deletion updates its known ID without replacing the entire Recent list");
  f.controller.dispose();
});

test("a delayed Recent refresh keeps new flag counts without reviving a deleted case", async () => {
  const deletion = Promise.withResolvers<void>();
  const staleList = Promise.withResolvers<ProjectListing>();
  let lists = 0;
  const f = fixture({
    listProjects: () => ++lists === 1 ? Promise.resolve({ projects: [summary("a"), summary("b"), summary("c")], warnings: [] }) : staleList.promise,
    deleteProject: () => deletion.promise,
  });
  await f.controller.loadProjects();
  await f.controller.selectProject("a");
  await f.controller.selectProject("b");
  const deleting = f.controller.deleteProject("a");
  await new Promise(resolve => setImmediate(resolve));
  const refreshing = f.controller.loadProjects(true);
  assert.equal(get(f.controller.state).isLoadingProjects, true);
  assert.equal(get(f.controller.state).projects.length, 3);
  deletion.resolve();
  await deleting;
  const updated = summary("c");
  updated.meta.flagged_records = 3;
  staleList.resolve({ projects: [summary("a"), summary("b"), updated], warnings: [] });
  await refreshing;
  assert.deepEqual(get(f.controller.state).projects, [summary("b"), updated]);
  assert.equal(lists, 2);
  assert.equal(get(f.controller.state).selectedProjectId, "b");
  assert.deepEqual(get(f.controller.state).openProjectIds, ["b"]);
  assert.deepEqual(get(f.controller.state).deletingProjectIds, new Set());
  assert.equal(get(f.controller.state).isLoadingProjects, false);
  f.controller.dispose();
});

for (const first of ["refresh", "deletion"]) {
  test(`Recent drops only successfully deleted projects' warnings when ${first} finishes first`, async () => {
    const scan = Promise.withResolvers<ProjectListing>(), deletion = Promise.withResolvers<void>();
    const warnings = ["a", "b", "c", null].map(project_id => ({ project_id, message: "Cannot read project." }));
    let initial = true;
    const { controller } = fixture({
      listProjects: async () => initial ? { projects: ["a", "b", "c"].map(summary), warnings: [] } : scan.promise,
      deleteProject: async id => {
        if (id === "b") throw new Error("Locked");
        await deletion.promise;
      },
    });
    await controller.loadProjects();
    initial = false;
    const refreshing = controller.loadProjects(true);
    const deleting = controller.deleteProjects(["a", "b"], async () => {}, () => true);
    if (first === "deletion") { deletion.resolve(); await deleting; }
    scan.resolve({ projects: [], warnings });
    await refreshing;
    if (first === "refresh") { assert.deepEqual(get(controller.state).projectWarnings, warnings); deletion.resolve(); }
    assert.deepEqual([...(await deleting).failures.keys()], ["b"]);
    assert.deepEqual(get(controller.state).projectWarnings, warnings.slice(1));
    assert.deepEqual(get(controller.state).projects, [summary("b"), summary("c")]);
    controller.dispose();
  });
}

test("discovery keeps an in-flight deletion in place even if storage has already removed it", async () => {
  const deletion = Promise.withResolvers<void>();
  let lists = 0;
  const f = fixture({
    listProjects: async () => ({
      projects: ++lists === 1 ? [summary("a"), summary("b"), summary("c")] : [summary("b"), summary("c")],
      warnings: [],
    }),
    deleteProject: () => deletion.promise,
  });
  await f.controller.loadProjects();
  const deleting = f.controller.deleteProject("a");
  await new Promise(resolve => setImmediate(resolve));
  await f.controller.loadProjects(true);
  assert.deepEqual(get(f.controller.state).projects.map(project => project.meta.id), ["a", "b", "c"]);
  assert.deepEqual(get(f.controller.state).deletingProjectIds, new Set(["a"]));
  deletion.resolve();
  await deleting;
  assert.deepEqual(get(f.controller.state).projects.map(project => project.meta.id), ["b", "c"]);
  assert.deepEqual(get(f.controller.state).deletingProjectIds, new Set());
  f.controller.dispose();
});

for (const active of [false, true]) {
  test(`a failed ${active ? "active" : "inactive"} case deletion does not steal a later tab selection`, async () => {
    const deletion = Promise.withResolvers<void>();
    const f = fixture({ deleteProject: () => deletion.promise });
    await f.controller.loadProjects();
    await f.controller.selectProject("a");
    await f.controller.selectProject("b");
    if (active) await f.controller.selectProject("a");
    const stop = f.controller.state.subscribe(state => {
      if (active && state.selectedProjectId === "b" && state.isLoadingDetail) void f.controller.selectProject("c");
    });
    const deleting = f.controller.deleteProject("a");
    const checked = assert.rejects(deleting, /delete failed/);
    await new Promise(resolve => setImmediate(resolve));
    if (!active) await f.controller.selectProject("c");
    stop();
    deletion.reject(new Error("delete failed")); await checked;
    assert.deepEqual(get(f.controller.state).openProjectIds, ["a", "b", "c"]);
    assert.equal(get(f.controller.state).selectedProjectId, "c");
    assert.equal(get(f.controller.state).projectDetail?.project.meta.id, "c");
    f.controller.dispose();
  });
}

test("a failed view capture preserves the active tab during deletion and discovery", async () => {
  const { backend, deleted } = fixture();
  const controller = createProjectController(backend, { beforeLeave: () => { throw new Error("Capture failed"); } });
  await controller.loadProjects();
  await controller.selectProject(["a", "b"]);
  await assert.rejects(controller.deleteProject("a"), /Capture failed/);
  assert.equal(deleted(), 0);
  backend.listProjects = async () => ({ projects: [summary("b")], warnings: [] });
  await assert.rejects(controller.loadProjects(true), /Capture failed/);
  assert.equal(get(controller.state).isLoadingProjects, false);
  assert.deepEqual(get(controller.state).openProjectIds, ["a", "b"]);
  assert.equal(get(controller.state).projectDetail?.project.meta.id, "a");
  controller.dispose();
});

test("failed teardown aborts deletion and restores the saved case's tab", async () => {
  const f = fixture();
  await f.controller.loadProjects();
  await f.controller.selectProject("a");
  await assert.rejects(f.controller.deleteProject("a", async () => { throw new Error("teardown failed"); }), /teardown failed/);
  assert.equal(f.deleted(), 0);
  assert.deepEqual(get(f.controller.state).openProjectIds, ["a"]);
  assert.equal(get(f.controller.state).selectedProjectId, "a");
  assert.equal(get(f.controller.state).projectDetail?.project.meta.id, "a");
  f.controller.dispose();
});

test("an unreadable adjacent case does not prevent deleting the closed target and returns a warning", async () => {
  let failAdjacent = false, nativeDeletes = 0, teardownSettled = false;
  const f = fixture({
    loadProject: async id => {
      if (id === "b" && failAdjacent) throw new Error("adjacent project unreadable");
      return detail(id);
    },
    deleteProject: async id => {
      assert.equal(id, "a");
      assert.equal(teardownSettled, true);
      nativeDeletes += 1;
      f.projects.splice(f.projects.findIndex(project => project.meta.id === id), 1);
    },
  });
  await f.controller.loadProjects();
  await f.controller.selectProject("a");
  await f.controller.selectProject("b");
  await f.controller.selectProject("a");
  failAdjacent = true;
  const result = await f.controller.deleteProject("a", async () => {
    assert.deepEqual(get(f.controller.state).openProjectIds, ["b"]);
    teardownSettled = true;
  });
  assert.deepEqual(result, { adjacentLoadFailed: true });
  assert.equal(nativeDeletes, 1);
  assert.ok(!get(f.controller.state).projects.some(project => project.meta.id === "a"));
  assert.equal(get(f.controller.state).selectedProjectId, "b");
  assert.equal(get(f.controller.state).projectDetail, null);
  assert.equal(get(f.controller.state).isLoadingDetail, false);
  failAdjacent = false;
  await f.controller.selectProject("b");
  assert.equal(get(f.controller.state).projectDetail?.project.meta.id, "b", "the adjacent saved case remains reopenable");
  f.controller.dispose();
});

test("partial discovery shows readable cases and preserves an open unreadable case until a clean refresh", async () => {
  const warning = { project_id: "b", message: "Cannot read /projects/b: invalid database" };
  let listing: ProjectListing = { projects: [summary("a")], warnings: [warning] };
  const pending = Promise.withResolvers<LoadProjectResponse>();
  const { controller } = fixture({ listProjects: async () => listing, loadProject: () => pending.promise });
  const refresh = async () => {
    await controller.loadProjects(true);
    return get(controller.state);
  };
  const startup = await refresh();
  assert.deepEqual(startup.projects, [summary("a")]);
  assert.deepEqual(startup.projectWarnings, [warning]);
  listing = { projects: [summary("a"), summary("b")], warnings: [] };
  assert.deepEqual((await refresh()).projectWarnings, []);
  const opening = controller.selectProject("b");
  listing = { projects: [summary("c")], warnings: [warning] };
  await refresh();
  const loaded = detail("b");
  loaded.project.meta.description = "New";
  pending.resolve(loaded);
  await opening;
  const before = get(controller.state).projectDetail;
  assert.equal(before?.project.meta.description, "New");
  const partial = await refresh();
  assert.deepEqual(partial.projects.map(project => project.meta.id), ["c", "b"]);
  assert.deepEqual(partial.openProjectIds, ["b"]);
  assert.equal(partial.projectDetail, before);
  listing = { projects: [summary("c")], warnings: [] };
  const removed = await refresh();
  assert.deepEqual(removed.openProjectIds, []);
  assert.deepEqual(removed.projectWarnings, []);
  controller.dispose();
});

test("bulk deletion publishes the remaining tabs together and keeps every failed target", async () => {
  const { controller } = fixture({ deleteProject: async id => {
    if (id !== "b") throw new Error("Locked " + id);
  } });
  await controller.loadProjects();
  await controller.selectProject(["a", "b", "c"]);
  const lists: string[][] = [];
  const unsubscribe = controller.state.subscribe(({ projects }) => {
    const ids = projects.map(p => p.meta.id);
    if (ids.join() !== lists.at(-1)?.join()) lists.push(ids);
  });
  const result = await controller.deleteProjects(["a", "b", "c"], async () => {}, () => true);
  assert.deepEqual([...result.failures], [["c", "Locked c"], ["a", "Locked a"]]);
  assert.deepEqual(lists, [["a", "b", "c"], ["a", "c"]]);
  assert.deepEqual(get(controller.state).openProjectIds, ["a", "c"]);
  assert.equal(get(controller.state).selectedProjectId, "a");
  assert.deepEqual(get(controller.state).deletingProjectIds, new Set());
  unsubscribe();
  controller.dispose();
});

test("datetime edits preserve inferred dates and restore overridden types without rereading the profile", async () => {
  let formats: Record<string, string> = { c1: "yyyy", c2: "dd/MM/yyyy" };
  const base = detail("a");
  const { controller } = fixture({
    loadProject: async id => ({
      ...base, columns: ["c1", "c2", "c3"],
      column_kinds: { c1: "datetime", c2: "datetime", c3: "string" },
      inferred_column_kinds: { c1: "string" },
      project: { ...summary(id), meta: { ...summary(id).meta, datetime_formats: formats } },
    }),
    saveDateTimeFormat: async ({ columnId, pattern }) => {
      const next = { ...formats };
      if (pattern === null) delete next[columnId];
      else next[columnId] = pattern;
      formats = next;
      return { datetimeFormats: Object.keys(next).length ? next : null };
    },
  });
  await controller.selectProject("a");
  await controller.saveDateTimeFormat({ projectId: "a", columnId: "c2", pattern: null, expected: "dd/MM/yyyy" });
  assert.deepEqual(get(controller.state).projectDetail?.column_kinds,
    { c1: "datetime", c2: "datetime", c3: "string" }, "clearing an override retains an inferred datetime");
  await controller.saveDateTimeFormat({ projectId: "a", columnId: "c1", pattern: null, expected: "yyyy" });
  assert.deepEqual(get(controller.state).projectDetail?.column_kinds,
    { c1: "string", c2: "datetime", c3: "string" }, "clearing an override on a string column returns to string");
  await controller.saveDateTimeFormat({ projectId: "a", columnId: "c3", pattern: "yyyy", expected: null });
  assert.equal(get(controller.state).projectDetail?.column_kinds.c3, "datetime");
  await controller.saveDateTimeFormat({ projectId: "a", columnId: "c3", pattern: null, expected: "yyyy" });
  assert.equal(get(controller.state).projectDetail?.column_kinds.c3, "string");
  controller.dispose();
});
