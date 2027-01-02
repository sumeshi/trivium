use std::{fs, path::Path};

use trivium_engine::{
    jobs::JobContext,
    ops::{
        group::open_group_csv,
        projects::{
            arm_delete_fault, delete_project, discard_owned_results, list_projects, DeleteFault,
            ProjectRequest,
        },
    },
    store::ProjectsStore,
};
use uuid::Uuid;

fn import_source(store: &ProjectsStore, source: &Path) -> Uuid {
    fs::write(source, "message\noriginal evidence\n").unwrap();
    crate::common::import(store, source)
}

#[test]
fn orphaned_temporary_leases_without_cases_are_swept_while_locked_markers_remain() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let leases = workspace.join(".temporary-leases");
    fs::create_dir_all(&leases).unwrap();
    let orphan = leases.join(Uuid::new_v4().to_string());
    let active = leases.join(Uuid::new_v4().to_string());
    let unrelated = leases.join(format!("derived-result-{}", Uuid::new_v4()));
    fs::write(&unrelated, b"keep").unwrap();
    fs::write(&orphan, b"lease").unwrap();
    fs::write(&active, b"lease").unwrap();
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&active)
        .unwrap();
    lock.lock().unwrap();

    let store = ProjectsStore::new(workspace.clone()).unwrap();
    assert!(!orphan.exists());
    assert!(active.is_file(), "an active lease marker must be preserved");

    drop(lock);
    let projects = workspace.join("projects");
    fs::remove_dir(&projects).unwrap();
    assert!(list_projects(&store).is_err());
    assert!(
        active.is_file(),
        "a missing project root cannot establish abandonment"
    );

    fs::create_dir(&projects).unwrap();
    list_projects(&store).unwrap();
    assert!(!active.exists());
    assert_eq!(fs::read(unrelated).unwrap(), b"keep");
}

fn open_result(store: &ProjectsStore, source: Uuid) -> Uuid {
    let meta = store.try_find(&source).unwrap().unwrap();
    let payload = serde_json::from_value(serde_json::json!({
        "projectId": source,
        "groupColumns": [meta.columns[0].id],
    }))
    .unwrap();
    open_group_csv(store, payload, &JobContext::none())
        .unwrap()
        .meta
        .id
}

#[test]
fn reap_abandoned_results_without_removing_live_results_or_ordinary_cases() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let source = root.path().join("source.csv");
    let owner = ProjectsStore::new(workspace.clone()).unwrap();
    let observer = ProjectsStore::new(workspace.clone()).unwrap();
    let saved = import_source(&owner, &source);
    let temporary = open_result(&owner, saved);
    assert_eq!(list_projects(&observer).unwrap().projects[0].meta.id, saved);
    assert!(observer
        .project_dir(&temporary)
        .join("source.csv")
        .is_file());

    // All handles owned by the first app disappear at process exit.
    let worker = owner.clone();
    drop(owner);
    list_projects(&observer).unwrap();
    assert!(observer.project_dir(&temporary).is_dir());
    drop(worker);
    let second = observer.clone();
    let listing = std::thread::spawn(move || list_projects(&second).unwrap().projects);
    let remaining = list_projects(&observer).unwrap().projects;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].meta.id, saved);
    let also_remaining = listing.join().unwrap();
    assert_eq!(also_remaining.len(), 1);
    assert_eq!(also_remaining[0].meta.id, saved);
    assert!(!observer.project_dir(&temporary).exists());
    assert!(!workspace
        .join(".temporary-leases")
        .join(temporary.to_string())
        .exists());
    assert_eq!(
        fs::read_to_string(source).unwrap(),
        "message\noriginal evidence\n"
    );
    assert_eq!(list_projects(&observer).unwrap().projects.len(), 1);
}

#[test]
fn preserve_legacy_temporary_cases_and_release_leases_on_normal_delete() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let store = ProjectsStore::new(workspace.clone()).unwrap();
    let source = import_source(&store, &root.path().join("source.csv"));
    let active = open_result(&store, source);
    let legacy = open_result(&store, source);
    let leases = workspace.join(".temporary-leases");
    delete_project(&store, ProjectRequest { project_id: active }).unwrap();
    assert!(!leases.join(active.to_string()).exists());
    drop(store);
    fs::remove_file(leases.join(legacy.to_string())).unwrap();

    let restarted = ProjectsStore::new(workspace).unwrap();
    assert_eq!(list_projects(&restarted).unwrap().projects.len(), 1);
    assert!(restarted.project_dir(&legacy).is_dir());
}

#[cfg(unix)]
#[test]
fn deleting_a_result_never_removes_a_lease_through_a_replaced_parent() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let store = ProjectsStore::new(workspace.clone()).unwrap();
    let source = import_source(&store, &root.path().join("source.csv"));
    let project_id = open_result(&store, source);
    let leases = workspace.join(".temporary-leases");
    let outside = root.path().join("outside");
    fs::create_dir(&outside).unwrap();
    let marker = outside.join(project_id.to_string());
    fs::write(&marker, b"external lease").unwrap();
    fs::rename(&leases, root.path().join("old-leases")).unwrap();
    symlink(outside, leases).unwrap();

    delete_project(&store, ProjectRequest { project_id }).unwrap();
    assert!(!store.project_dir(&project_id).exists());
    assert_eq!(fs::read(marker).unwrap(), b"external lease");
}

#[test]
fn exit_only_discards_owned_results_and_leaves_failed_deletions_for_the_next_scan() {
    let root = tempfile::tempdir().unwrap();
    let owner = ProjectsStore::new(root.path().to_owned()).unwrap();
    let other = ProjectsStore::new(root.path().to_owned()).unwrap();
    let source = import_source(&owner, &root.path().join("source.csv"));
    let active_elsewhere = open_result(&other, source);
    let results = [open_result(&owner, source), open_result(&owner, source)];
    let _failure = arm_delete_fault(&owner.trash_root(), DeleteFault::Rename);
    discard_owned_results(&owner);
    assert_eq!(
        results
            .iter()
            .filter(|id| owner.project_dir(id).exists())
            .count(),
        1
    );
    drop(owner);
    let listing = list_projects(&other).unwrap();
    assert_eq!(listing.projects.len(), 1);
    assert_eq!(listing.projects[0].meta.id, source);
    assert!(other.project_dir(&active_elsewhere).is_dir());
    assert!(results.iter().all(|id| !other.project_dir(id).exists()));
}
