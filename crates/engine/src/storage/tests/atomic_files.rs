use super::*;

#[test]
fn partial_temporary_writes_preserve_previous_files_and_remove_unpublished_bytes() {
    let fixture = Fixture::new();
    let path = fixture.path().join("theme.json");
    let original = br##"{"accent":"#123456"}"##;
    fs::write(&path, original).unwrap();
    let fail_after_partial_write = |file: &mut fs::File, bytes: &[u8]| {
        use std::io::Write;
        file.write_all(&bytes[..8])?;
        Err(std::io::Error::other("synthetic partial write"))
    };
    assert!(write_file_atomic_with(
        &path,
        br##"{"accent":"#654321"}"##,
        fail_after_partial_write
    )
    .is_err());
    assert_eq!(fs::read(&path).unwrap(), original);
    assert_eq!(fs::read_dir(fixture.path()).unwrap().count(), 1);

    fs::remove_file(&path).unwrap();
    assert!(write_file_atomic_with(
        &path,
        br##"{"accent":"#654321"}"##,
        fail_after_partial_write
    )
    .is_err());
    assert!(!path.exists());
    assert_eq!(fs::read_dir(fixture.path()).unwrap().count(), 0);
}

#[cfg(unix)]
#[test]
fn atomic_replacement_uses_private_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = Fixture::new();
    let path = fixture.path().join("theme.json");
    write_file_atomic(&path, br##"{"accent":"#123456"}"##).unwrap();
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let mut temporary_mode = None;
    write_file_atomic_with(&path, b"replacement", |file, bytes| {
        use std::io::Write;
        temporary_mode = Some(file.metadata()?.permissions().mode() & 0o777);
        file.write_all(bytes)
    })
    .unwrap();
    assert_eq!(temporary_mode, Some(0o600));
    assert_eq!(fs::read(&path).unwrap(), b"replacement");
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

#[test]
fn stale_temporary_files_are_removed_without_touching_active_or_unrelated_files() {
    use std::time::{Duration, SystemTime};

    let fixture = Fixture::new();
    let directory = fixture.path().join("themes");
    let path = directory.join("theme.json");
    assert!(write_file_atomic(&path, b"missing parent").is_err());
    fs::create_dir(&directory).unwrap();
    let old = SystemTime::now() - Duration::from_secs(2 * 60 * 60);
    let stale = directory.join(format!(".theme.json.trivium-tmp.123.{}", Uuid::new_v4()));
    let recent = directory.join(format!(".theme.json.trivium-tmp.456.{}", Uuid::new_v4()));
    let unrelated = directory.join(format!(".other.json.trivium-tmp.123.{}", Uuid::new_v4()));
    let other_extension = directory.join(format!(".theme.csv.trivium-tmp.123.{}", Uuid::new_v4()));
    let legacy_name = directory.join(format!("theme.tmp.123.{}", Uuid::new_v4()));
    for temporary in [&stale, &recent, &unrelated, &other_extension, &legacy_name] {
        fs::write(temporary, b"unpublished").unwrap();
    }
    for temporary in [&stale, &unrelated, &other_extension, &legacy_name] {
        fs::OpenOptions::new()
            .write(true)
            .open(temporary)
            .unwrap()
            .set_modified(old)
            .unwrap();
    }

    write_file_atomic(&path, b"current").unwrap();

    assert_eq!(fs::read(&path).unwrap(), b"current");
    assert!(!stale.exists());
    assert!(recent.exists());
    assert!(unrelated.exists());
    assert!(other_extension.exists());
    assert!(legacy_name.exists());

    write_file_atomic(&directory.join("other.json"), b"next").unwrap();
    assert!(!unrelated.exists());
    assert!(other_extension.exists());
}

#[cfg(unix)]
#[test]
fn unsupported_parent_directory_sync_errors_are_best_effort() {
    assert!(unsupported_directory_sync(
        &std::io::Error::from_raw_os_error(libc::EINVAL)
    ));
    assert!(unsupported_directory_sync(
        &std::io::Error::from_raw_os_error(libc::ENOTSUP)
    ));
    assert!(!unsupported_directory_sync(
        &std::io::Error::from_raw_os_error(libc::EIO)
    ));
}

#[cfg(unix)]
#[test]
fn failed_stale_cleanup_is_retried_on_the_next_write() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, SystemTime};

    let fixture = Fixture::new();
    for (name, mode) in [("scan", 0o000), ("remove", 0o500)] {
        let directory = fixture.path().join(name);
        fs::create_dir(&directory).unwrap();
        let target = directory.join("theme.json");
        let stale = directory.join(format!(".theme.json.trivium-tmp.123.{}", Uuid::new_v4()));
        fs::write(&stale, b"unpublished").unwrap();
        fs::OpenOptions::new()
            .write(true)
            .open(&stale)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(2 * 60 * 60))
            .unwrap();
        fs::set_permissions(&directory, fs::Permissions::from_mode(mode)).unwrap();
        // A privileged test process can bypass both directory modes.
        let privileged = fs::write(directory.join("probe"), []).is_ok();
        cleanup_stale_temporary_files(&target);
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
        if privileged {
            assert!(!stale.exists());
            continue;
        }
        assert!(stale.exists(), "{name} failure must leave cleanup pending");
        // A failed scan or removal must not mark the path as recently cleaned.
        write_file_atomic(&target, b"next").unwrap();
        assert!(
            !stale.exists(),
            "{name} cleanup must be retried after the fault clears"
        );
    }
}
