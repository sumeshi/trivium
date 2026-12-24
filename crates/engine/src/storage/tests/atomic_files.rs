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
    let path = fixture.path().join("theme.json");
    let old = SystemTime::now() - Duration::from_secs(2 * 60 * 60);
    let stale = fixture
        .path()
        .join(format!("theme.tmp.123.{}", Uuid::new_v4()));
    let recent = fixture
        .path()
        .join(format!("theme.tmp.456.{}", Uuid::new_v4()));
    let unrelated = fixture
        .path()
        .join(format!("other.tmp.123.{}", Uuid::new_v4()));
    for temporary in [&stale, &recent, &unrelated] {
        fs::write(temporary, b"unpublished").unwrap();
    }
    for temporary in [&stale, &unrelated] {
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
}
