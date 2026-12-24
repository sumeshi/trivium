//! Managed workspace directories must stay ordinary directories.
use std::fs;

use trivium_engine::{
    ops::projects::{create_project, delete_project, ProjectRequest},
    store::ProjectsStore,
};

#[test]
fn normal_workspace_creates_and_reuses_managed_directories() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let source = root.path().join("events.csv");
    fs::write(&source, b"id,value\n1,keep\n").unwrap();

    let store = ProjectsStore::new(workspace.clone()).unwrap();
    assert!(fs::symlink_metadata(workspace.join("projects"))
        .unwrap()
        .file_type()
        .is_dir());
    let project = create_project(&store, crate::common::import_payload(&source)).unwrap();
    assert!(store.try_find(&project.meta.id).unwrap().is_some());
    assert!(fs::symlink_metadata(store.staging_root())
        .unwrap()
        .file_type()
        .is_dir());
    delete_project(
        &store,
        ProjectRequest {
            project_id: project.meta.id,
        },
    )
    .unwrap();
    assert!(store.try_find(&project.meta.id).unwrap().is_none());
    assert!(fs::symlink_metadata(store.trash_root())
        .unwrap()
        .file_type()
        .is_dir());
    assert!(fs::read_dir(store.trash_root()).unwrap().next().is_none());
    assert_eq!(fs::read(&source).unwrap(), b"id,value\n1,keep\n");
}

#[cfg(unix)]
#[test]
fn non_regular_project_data_is_rejected_without_blocking() {
    use std::{process::Command, sync::mpsc, time::Duration};
    use trivium_engine::ops::projects::{list_projects, load_project};

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let source = root.path().join("events.csv");
    fs::write(&source, b"id,value\n1,keep\n").unwrap();
    let store = ProjectsStore::new(workspace).unwrap();
    let project = create_project(&store, crate::common::import_payload(&source)).unwrap();
    let data = store.project_dir(&project.meta.id).join("data.parquet");
    let backup = root.path().join("data.parquet");
    fs::rename(&data, &backup).unwrap();
    assert!(Command::new("mkfifo")
        .arg(&data)
        .status()
        .unwrap()
        .success());

    let (sender, receiver) = mpsc::channel();
    let listing_store = store.clone();
    let listing = std::thread::spawn(move || {
        let _ = sender.send(list_projects(&listing_store).map(|listing| listing.projects.len()));
    });
    assert_eq!(
        receiver
            .recv_timeout(Duration::from_secs(2))
            .expect("listing a FIFO project data file must not block")
            .unwrap(),
        0
    );
    listing.join().unwrap();
    let listing = list_projects(&store).unwrap();
    assert_eq!(listing.projects.len(), 0);
    assert!(listing
        .warnings
        .iter()
        .any(|warning| warning.message.contains("ordinary file")));
    let error = load_project(
        &store,
        ProjectRequest {
            project_id: project.meta.id,
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("ordinary file"), "{error}");

    fs::remove_file(&data).unwrap();
    std::os::unix::fs::symlink(&backup, &data).unwrap();
    assert!(list_projects(&store).unwrap().projects.is_empty());
    assert!(load_project(
        &store,
        ProjectRequest {
            project_id: project.meta.id,
        },
    )
    .is_err());
}

#[test]
fn non_directory_projects_root_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    fs::create_dir(&workspace).unwrap();
    fs::write(workspace.join("projects"), b"not a directory").unwrap();
    assert!(ProjectsStore::new(workspace).is_err());
}

#[cfg(unix)]
#[test]
fn created_managed_workspace_directories_are_private() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let source = root.path().join("events.csv");
    fs::write(&source, b"id,value\n1,keep\n").unwrap();
    let store = ProjectsStore::new(workspace.clone()).unwrap();
    let project = create_project(&store, crate::common::import_payload(&source)).unwrap();
    for directory in [
        workspace.clone(),
        workspace.join("projects"),
        store.project_dir(&project.meta.id),
        store.staging_root(),
    ] {
        assert_eq!(
            fs::metadata(&directory).unwrap().permissions().mode() & 0o777,
            0o700,
            "{}",
            directory.display()
        );
    }
    delete_project(
        &store,
        ProjectRequest {
            project_id: project.meta.id,
        },
    )
    .unwrap();
    assert_eq!(
        fs::metadata(store.trash_root())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
}

#[cfg(unix)]
#[test]
fn symlinked_projects_root_is_rejected() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let outside = root.path().join("outside");
    fs::create_dir(&workspace).unwrap();
    fs::create_dir(&outside).unwrap();
    symlink(&outside, workspace.join("projects")).unwrap();
    let error = ProjectsStore::new(workspace)
        .err()
        .expect("symlinked projects root must be rejected");
    assert!(
        error.to_string().contains("ordinary directory"),
        "{error:#}"
    );
    assert!(fs::read_dir(&outside).unwrap().next().is_none());
}

#[cfg(unix)]
#[test]
fn symlinked_staging_root_is_rejected_without_importing() {
    use std::os::unix::fs::symlink;
    let (directory, store) = crate::common::workspace();
    let root = directory.path();
    let source = root.join("events.csv");
    fs::write(&source, b"id,value\n1,keep\n").unwrap();
    let outside = root.join("outside");
    fs::create_dir(&outside).unwrap();
    symlink(&outside, store.staging_root()).unwrap();

    let error = create_project(&store, crate::common::import_payload(&source)).unwrap_err();
    assert!(
        format!("{error:#}").contains("ordinary directory"),
        "{error:#}"
    );
    assert!(store.try_all().unwrap().is_empty());
    assert!(fs::read_dir(&outside).unwrap().next().is_none());
    assert_eq!(fs::read(&source).unwrap(), b"id,value\n1,keep\n");
}

#[cfg(unix)]
#[test]
fn symlinked_trash_root_preserves_the_saved_case() {
    use std::os::unix::fs::symlink;
    let (directory, store) = crate::common::workspace();
    let root = directory.path();
    let source = root.join("events.csv");
    fs::write(&source, b"id,value\n1,keep\n").unwrap();
    let project = create_project(&store, crate::common::import_payload(&source)).unwrap();
    let outside = root.join("outside");
    fs::create_dir(&outside).unwrap();
    symlink(&outside, store.trash_root()).unwrap();

    let error = delete_project(
        &store,
        ProjectRequest {
            project_id: project.meta.id,
        },
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("deletion workspace"),
        "{error:#}"
    );
    assert!(store.try_find(&project.meta.id).unwrap().is_some());
    assert!(store
        .project_dir(&project.meta.id)
        .join("data.parquet")
        .is_file());
    assert!(fs::read_dir(&outside).unwrap().next().is_none());
    assert_eq!(fs::read(&source).unwrap(), b"id,value\n1,keep\n");
}

#[cfg(unix)]
#[test]
fn replacing_projects_root_after_startup_cannot_redirect_imports_or_deletions() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let store = ProjectsStore::new(workspace.clone()).unwrap();
    let source = root.path().join("events.csv");
    fs::write(&source, b"id,value\n1,keep\n").unwrap();
    let project = create_project(&store, crate::common::import_payload(&source)).unwrap();
    let outside = root.path().join("outside");
    let projects = workspace.join("projects");
    fs::rename(&projects, &outside).unwrap();
    symlink(&outside, &projects).unwrap();

    assert!(store.try_find(&project.meta.id).is_err());
    assert!(trivium_engine::ops::projects::save_project_description(
        &store,
        project.meta.id,
        None,
        Some("changed")
    )
    .is_err());
    assert!(create_project(&store, crate::common::import_payload(&source)).is_err());
    assert!(delete_project(
        &store,
        ProjectRequest {
            project_id: project.meta.id
        }
    )
    .is_err());
    assert_eq!(fs::read_dir(&outside).unwrap().count(), 1);
    assert!(outside
        .join(project.meta.id.to_string())
        .join("data.parquet")
        .is_file());
}
