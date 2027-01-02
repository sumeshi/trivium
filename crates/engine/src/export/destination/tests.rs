use std::{fs, path::PathBuf};
use uuid::Uuid;

use super::*;

struct Fixture {
    store: ProjectsStore,
    root: tempfile::TempDir,
    preferences: PathBuf,
}
impl Fixture {
    fn new(configured: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let preferences = root.path().join("desktop-preferences");
        let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
        let store = if configured {
            store.with_preferences_root(preferences.clone())
        } else {
            store
        };
        Self {
            root,
            store,
            preferences,
        }
    }
    fn managed(&self) -> Vec<PathBuf> {
        vec![
            self.store.formats_dir().join("custom.json"),
            self.store
                .trash_root()
                .join("deleted-case")
                .join("project.sqlite"),
            self.preferences.join("themes").join("custom.json"),
            self.preferences.join("appearance").join("wallpaper.bin"),
            self.preferences.join("theme.json"),
            self.preferences.join("appearance.json"),
            self.preferences.join("table-text-size.json"),
        ]
    }
}

#[test]
fn a_directory_is_never_an_output_file_even_with_overwrite_consent() {
    let fixture = Fixture::new(false);
    let directory = fixture.root.path().join("exported-files");
    fs::create_dir(&directory).unwrap();
    for consent in [false, true] {
        let error = validate_destination(&directory, &fixture.store, consent).unwrap_err();
        assert!(error.to_string().contains("regular file"), "{error}");
    }
    assert!(directory.is_dir());
}

#[test]
fn existing_outputs_require_a_complete_source_check_but_new_files_do_not() {
    use crate::ops::projects::{create_project, CreateProjectPayload};
    let fixture = Fixture::new(false);
    let folder = fixture.root.path().join("logs");
    fs::create_dir(&folder).unwrap();
    let source = folder.join("source.csv");
    fs::write(&source, "id,value\n1,original evidence\n").unwrap();
    let project = create_project(
        &fixture.store,
        CreateProjectPayload::new(source.to_string_lossy()),
    )
    .unwrap();
    let empty = fixture.store.project_dir(&Uuid::new_v4());
    fs::create_dir_all(&empty).unwrap();
    let output = fixture.root.path().join("output.csv");
    fs::write(&output, b"existing output").unwrap();

    assert!(validate_destination(&output, &fixture.store, true).is_ok());
    let error = validate_destination(&source, &fixture.store, true).unwrap_err();
    assert!(
        error.to_string().contains("original evidence file"),
        "{error}"
    );
    // Unreadable columns must not leave the recorded source unprotected.
    rusqlite::Connection::open(fixture.store.database_path(&project.meta.id))
        .unwrap()
        .execute(
            "UPDATE project_state SET metadata=json_set(json_remove(metadata, '$.columns'), '$.id', ?1)",
            [project.meta.id.simple().to_string()],
        )
        .unwrap();
    assert!(fixture.store.try_find(&project.meta.id).is_err());
    assert!(validate_destination(&source, &fixture.store, true)
        .unwrap_err()
        .to_string()
        .contains("original evidence file"));
    let moved = fixture.root.path().join("moved.csv");
    fs::rename(&source, &moved).unwrap();
    assert!(validate_destination(&output, &fixture.store, true).is_ok());
    fs::create_dir(&source).unwrap();
    assert!(validate_destination(&output, &fixture.store, true).is_ok());
    fs::remove_dir(&source).unwrap();
    fs::remove_dir(&folder).unwrap();
    fs::write(&folder, "now a file").unwrap();
    assert!(validate_destination(&output, &fixture.store, true).is_ok());
    fs::remove_file(&folder).unwrap();
    fs::create_dir(&folder).unwrap();
    fs::write(&source, "replacement").unwrap();
    assert!(validate_destination(&moved, &fixture.store, true)
        .unwrap_err()
        .to_string()
        .contains("original evidence file"));
    let damaged = fixture.store.project_dir(&Uuid::new_v4());
    fs::create_dir_all(&damaged).unwrap();
    fs::write(
        damaged.join(crate::storage::PROJECT_DATABASE),
        b"not a database",
    )
    .unwrap();
    let error = validate_destination(&output, &fixture.store, true).unwrap_err();
    assert!(error.to_string().contains("Cannot verify"), "{error}");
    fs::remove_file(&source).unwrap();
    assert_eq!(
        validate_destination(&source, &fixture.store, true).unwrap(),
        PublishMode::CreateNew
    );
    fs::remove_dir_all(damaged).unwrap();
    assert!(validate_destination(&output, &fixture.store, true).is_ok());
    let db = rusqlite::Connection::open(fixture.store.database_path(&project.meta.id)).unwrap();
    db.execute(
        "UPDATE project_state SET metadata=json_remove(metadata, '$.source_path')",
        [],
    )
    .unwrap();
    assert!(validate_destination(&output, &fixture.store, true)
        .unwrap_err()
        .to_string()
        .contains("Cannot verify"));
    db.execute("UPDATE project_state SET deleted=1", [])
        .unwrap();
    assert!(validate_destination(&output, &fixture.store, true).is_ok());
}

#[test]
fn explicit_overwrite_never_replaces_managed_formats_or_desktop_appearance_files() {
    let fixture = Fixture::new(true);
    for path in fixture.managed() {
        // Protect files before their first creation, not only files already on disk.
        assert!(validate_destination(&path, &fixture.store, true)
            .unwrap_err()
            .to_string()
            .contains("managed case storage"));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"saved settings").unwrap();
        for consent in [false, true] {
            assert!(
                validate_destination(&path, &fixture.store, consent).is_err(),
                "{}",
                path.display()
            );
        }
        assert_eq!(fs::read(&path).unwrap(), b"saved settings");
    }
}

#[test]
fn hardlink_aliases_cannot_bypass_new_managed_directories_or_preferences() {
    let fixture = Fixture::new(true);
    for (index, path) in fixture.managed().into_iter().enumerate() {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"managed bytes").unwrap();
        let alias = fixture
            .root
            .path()
            .join(format!("ordinary-output-{index}.csv"));
        fs::hard_link(&path, &alias).unwrap();
        assert!(validate_destination(&alias, &fixture.store, true)
            .unwrap_err()
            .to_string()
            .contains("managed case storage"));
        assert_eq!(fs::read(alias).unwrap(), b"managed bytes");
    }
}

#[test]
fn cli_store_does_not_guess_a_preferences_root_or_block_ordinary_sibling_outputs() {
    let fixture = Fixture::new(false);
    for path in [
        fixture.root.path().join("theme.json"),
        fixture.root.path().join("themes/user.json"),
        fixture.preferences.join("appearance/wallpaper.bin"),
        fixture.root.path().join("workspace/theme.json"),
    ] {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"user output").unwrap();
        assert!(validate_destination(&path, &fixture.store, false)
            .unwrap_err()
            .to_string()
            .contains("Overwrite confirmation required"));
        assert!(
            validate_destination(&path, &fixture.store, true).is_ok(),
            "{}",
            path.display()
        );
    }
    assert!(validate_destination(
        &fixture.store.formats_dir().join("new.json"),
        &fixture.store,
        true
    )
    .is_err());
}

#[test]
fn a_configured_preferences_root_protects_only_owned_paths_and_allows_confirmed_outputs() {
    let fixture = Fixture::new(true);
    for path in [
        fixture.preferences.join("investigation.csv"),
        fixture.root.path().join("output.csv"),
    ] {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"ordinary output").unwrap();
        assert!(validate_destination(&path, &fixture.store, false).is_err());
        assert!(validate_destination(&path, &fixture.store, true).is_ok());
    }
    // Reusing or cloning the configured store retains the explicit protection.
    assert!(validate_destination(
        &fixture.preferences.join("theme.json"),
        &fixture.store.clone(),
        true
    )
    .is_err());
}

#[test]
fn desktop_layout_detection_protects_parent_preferences_without_blocking_ordinary_stores() {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path();

    let named_root = base.join("named/com.trivium.app");
    fs::create_dir_all(named_root.join("trivium")).unwrap();
    let named_store = ProjectsStore::new(named_root.join("trivium")).unwrap();
    for path in [
        named_root.join("theme.json"),
        named_root.join("appearance.json"),
        named_root.join("table-text-size.json"),
        named_root.join("themes/new.json"),
        named_root.join("appearance/wallpaper.bin"),
    ] {
        assert!(
            validate_destination(&path, &named_store, true).is_err(),
            "{}",
            path.display()
        );
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let alias = base.join("linked");
        symlink(&named_root, &alias).unwrap();
        let store = ProjectsStore::new(alias.join("trivium")).unwrap();
        assert!(validate_destination(&named_root.join("theme.json"), &store, true).is_err());

        let parent = base.join("relocated");
        fs::create_dir_all(&parent).unwrap();
        let desktop = base.join("com.trivium.app");
        symlink(&parent, &desktop).unwrap();
        let store = ProjectsStore::new(desktop.join("trivium")).unwrap();
        assert!(validate_destination(&parent.join("theme.json"), &store, true).is_err());
    }

    let marked_root = base.join("marked");
    fs::create_dir_all(marked_root.join("themes")).unwrap();
    fs::write(marked_root.join("theme.json"), b"{}").unwrap();
    let marked_store = ProjectsStore::new(marked_root.join("trivium")).unwrap();
    assert!(
        validate_destination(&marked_root.join("theme.json"), &marked_store, true).is_ok(),
        "a sibling theme file alone must not identify an unrelated workspace as desktop storage"
    );

    let ordinary_root = base.join("ordinary");
    let ordinary_store = ProjectsStore::new(ordinary_root.join("trivium")).unwrap();
    let output = ordinary_root.join("theme.json");
    fs::write(&output, b"saved output").unwrap();
    assert!(validate_destination(&output, &ordinary_store, true).is_ok());
    directory.close().unwrap();
}

#[cfg(unix)]
#[test]
fn symlinked_files_and_directory_aliases_preserve_managed_storage() {
    use std::os::unix::fs::symlink;
    let fixture = Fixture::new(true);
    let formats = fixture.store.formats_dir();
    fs::create_dir_all(&formats).unwrap();
    let directory_alias = fixture.root.path().join("format-alias");
    symlink(&formats, &directory_alias).unwrap();
    assert!(validate_destination(
        &directory_alias.join("new/nested.csv"),
        &fixture.store,
        true
    )
    .is_err());
    fs::create_dir_all(&fixture.preferences).unwrap();
    let setting = fixture.preferences.join("appearance.json");
    fs::write(&setting, b"appearance settings").unwrap();
    let file_alias = fixture.root.path().join("export.csv");
    symlink(&setting, &file_alias).unwrap();
    assert!(validate_destination(&file_alias, &fixture.store, true).is_err());
    assert_eq!(fs::read(setting).unwrap(), b"appearance settings");
    assert!(
        validate_destination(&formats.join("missing/../fresh.json"), &fixture.store, true).is_err()
    );
}

#[cfg(target_os = "linux")]
#[test]
fn parked_selections_do_not_retain_directory_or_file_descriptors() {
    let fixture = Fixture::new(false);
    let folder = fixture.root.path().join("descriptor-folder");
    fs::create_dir(&folder).unwrap();
    let path = folder.join("selected.csv");
    fs::write(&path, b"existing output").unwrap();
    let canonical_folder = fs::canonicalize(&folder).unwrap();
    let canonical_path = fs::canonicalize(&path).unwrap();

    let parked: Vec<_> = (0..64)
        .map(|_| SelectedOutput::capture(&path).unwrap())
        .collect();
    let retained: Vec<_> = fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| fs::read_link(entry.path()).ok())
        .filter(|target| {
            target == &canonical_folder
                || target == &canonical_path
                || target.starts_with(&canonical_folder)
        })
        .collect();
    assert!(
        retained.is_empty(),
        "parked selections retained open descriptors: {retained:?}"
    );
    drop(parked);
}

#[cfg(unix)]
#[test]
fn unix_selection_identity_is_revalidated_from_metadata_before_publication() {
    let fixture = Fixture::new(false);
    let folder = fixture.root.path().join("identity-folder");
    fs::create_dir(&folder).unwrap();
    let path = folder.join("result.csv");
    fs::write(&path, b"original").unwrap();
    let selection = SelectedOutput::capture(&path).unwrap();
    let check = |selected: &SelectedOutput| {
        selected.check(&path, &existing_output(&path, &fixture.store).unwrap())
    };
    check(&selection).unwrap();

    fs::rename(&path, folder.join("original.csv")).unwrap();
    fs::write(&path, b"replacement").unwrap();
    let error = check(&selection).unwrap_err();
    assert_eq!(error.code().as_str(), "invalid_input");

    let replacement = SelectedOutput::capture(&path).unwrap();
    fs::rename(&folder, fixture.root.path().join("old-folder")).unwrap();
    fs::create_dir(&folder).unwrap();
    fs::write(&path, b"new directory").unwrap();
    assert!(check(&replacement).is_err());
}

#[cfg(windows)]
#[test]
fn windows_managed_names_are_protected_before_creation_regardless_of_casing() {
    let fixture = Fixture::new(true);
    for path in [
        fixture.preferences.join("THEME.JSON"),
        fixture.preferences.join("THEMES/new.json"),
        fixture.root.path().join("workspace/FORMATS/new.json"),
    ] {
        assert!(
            validate_destination(&path, &fixture.store, true).is_err(),
            "{}",
            path.display()
        );
    }
}

#[test]
fn queued_saves_recheck_the_selected_file_and_its_parent_before_publication() {
    use crate::export::write_export_file;
    let fixture = Fixture::new(false);
    let folder = fixture.root.path().join("chosen-folder");
    fs::create_dir(&folder).unwrap();
    let path = folder.join("result.json");

    let grant = || {
        fixture
            .store
            .clone()
            .with_selected_output(SelectedOutput::capture(&path).unwrap())
    };
    let new = grant();
    fs::write(&path, "later file").unwrap();
    assert!(write_export_file(&new, &path, true, b"new output").is_err());
    assert_eq!(fs::read(&path).unwrap(), b"later file");

    let edited = grant();
    fs::write(&path, "edited in place").unwrap();
    assert!(write_export_file(&edited, &path, true, b"new output").is_err());
    assert_eq!(fs::read(&path).unwrap(), b"edited in place");

    let replacement = grant();
    fs::rename(&path, folder.join("original.json")).unwrap();
    fs::write(&path, "unrelated replacement").unwrap();
    assert!(write_export_file(&replacement, &path, true, b"new output").is_err());
    assert_eq!(fs::read(&path).unwrap(), b"unrelated replacement");
    let confirmed = grant();
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&path)
            .expect("a queued Save must leave the Windows destination closed");
    }
    write_export_file(&confirmed, &path, true, b"confirmed replacement").unwrap();
    drop(confirmed);
    assert_eq!(fs::read(&path).unwrap(), b"confirmed replacement");

    drop(replacement);
    drop(new);
    fs::remove_file(&path).unwrap();
    let moved = grant();
    fs::rename(&folder, fixture.root.path().join("moved-folder")).unwrap();
    fs::create_dir(&folder).unwrap();
    assert!(write_export_file(&moved, &path, false, b"new output").is_err());
    assert!(!path.exists());
}
