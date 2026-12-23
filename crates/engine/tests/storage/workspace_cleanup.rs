use std::{fs, path::Path};

use trivium_engine::{ops::projects::list_projects, store::ProjectsStore};
use uuid::Uuid;

fn create_staging_workspace(workspace: &Path, name: &str) -> std::path::PathBuf {
    let directory = workspace.join(".staging").join(name);
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("partial.bin"), b"partial evidence").unwrap();
    directory
}

fn write_lease(workspace: &Path, name: &str) -> std::path::PathBuf {
    let directory = workspace.join(".staging-leases");
    fs::create_dir_all(&directory).unwrap();
    let path = directory.join(name);
    fs::write(&path, b"lease").unwrap();
    path
}

#[test]
fn abandoned_owned_staging_and_generated_workspaces_are_removed_on_open_and_list() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let stale_id = Uuid::new_v4().to_string();
    let stale = create_staging_workspace(&workspace, &stale_id);
    let stale_lease = write_lease(&workspace, &stale_id);
    let generated = format!("derived-result-{}", Uuid::new_v4());
    let generated_dir = create_staging_workspace(&workspace, &generated);
    let generated_lease = write_lease(&workspace, &generated);

    let store = ProjectsStore::new(workspace.clone()).unwrap();
    assert!(!stale.exists());
    assert!(!stale_lease.exists());
    assert!(!generated_dir.exists());
    assert!(!generated_lease.exists());

    let listed_id = Uuid::new_v4().to_string();
    let listed = create_staging_workspace(&workspace, &listed_id);
    let listed_lease = write_lease(&workspace, &listed_id);
    list_projects(&store).unwrap();
    assert!(!listed.exists());
    assert!(!listed_lease.exists());
}

#[test]
fn active_leased_workspace_is_preserved_until_its_owner_releases_it() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let store = ProjectsStore::new(workspace.clone()).unwrap();
    let id = Uuid::new_v4().to_string();
    let active = create_staging_workspace(&workspace, &id);
    let lease_path = write_lease(&workspace, &id);
    let lease = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lease_path)
        .unwrap();
    lease.lock().unwrap();

    list_projects(&store).unwrap();
    let observer = ProjectsStore::new(workspace.clone()).unwrap();
    list_projects(&observer).unwrap();
    assert!(active.exists());
    assert!(lease_path.is_file());

    drop(lease);
    list_projects(&observer).unwrap();
    assert!(!active.exists());
    assert!(!lease_path.exists());
}

#[cfg(unix)]
#[test]
fn legacy_workspaces_without_a_lease_need_age_and_ownership_before_cleanup() {
    use std::time::{Duration, SystemTime};

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let old = SystemTime::now() - Duration::from_secs(48 * 60 * 60);
    let old_owned = create_staging_workspace(&workspace, &Uuid::new_v4().to_string());
    let recent_owned = create_staging_workspace(&workspace, &Uuid::new_v4().to_string());
    let old_unknown = create_staging_workspace(&workspace, "notes");
    for directory in [&old_owned, &old_unknown] {
        fs::File::open(directory)
            .unwrap()
            .set_modified(old)
            .unwrap();
    }

    let store = ProjectsStore::new(workspace.clone()).unwrap();
    assert!(!old_owned.exists());
    assert!(recent_owned.exists());
    assert!(old_unknown.exists());
    assert!(store.staging_root().is_dir());
}

#[cfg(unix)]
#[test]
fn failed_stale_cleanup_keeps_the_lease_marker_for_a_later_retry() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let store = ProjectsStore::new(workspace.clone()).unwrap();
    let id = Uuid::new_v4().to_string();
    let directory = create_staging_workspace(&workspace, &id);
    let lease_path = write_lease(&workspace, &id);
    let protected = directory.join("protected");
    fs::create_dir(&protected).unwrap();
    fs::write(protected.join("locked"), b"retained").unwrap();
    let original = fs::metadata(&protected).unwrap().permissions();
    fs::set_permissions(&protected, fs::Permissions::from_mode(0o555)).unwrap();
    if fs::write(protected.join("probe"), b"probe").is_ok() {
        fs::set_permissions(&protected, original).unwrap();
        return;
    }

    list_projects(&store).unwrap();
    assert!(directory.exists());
    assert!(lease_path.is_file());

    fs::set_permissions(&protected, original).unwrap();
    list_projects(&store).unwrap();
    assert!(!directory.exists());
    assert!(!lease_path.exists());
}

#[cfg(unix)]
#[test]
fn staging_cleanup_never_follows_a_symlinked_entry() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let staging = workspace.join(".staging");
    fs::create_dir_all(&staging).unwrap();
    let outside = root.path().join("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("evidence.txt"), b"keep").unwrap();
    symlink(&outside, staging.join(Uuid::new_v4().to_string())).unwrap();

    let _store = ProjectsStore::new(workspace).unwrap();
    assert_eq!(fs::read(outside.join("evidence.txt")).unwrap(), b"keep");
}
