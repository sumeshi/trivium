//! Import metadata must describe the bytes copied from one stable source.
#![cfg(unix)]
use std::fs;
use std::path::Path;

use sha2::{Digest, Sha256};
use trivium_engine::{
    jobs::{queue_job, JobContext, JobKind, ProgressFn},
    ops::projects::{create_project, create_project_with_job},
    store::ProjectsStore,
};

#[test]
fn symlink_import_records_canonical_target_and_matching_hash() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let target_dir = root.path().join("evidence");
    fs::create_dir(&target_dir).unwrap();
    let target = target_dir.join("real.csv");
    let bytes = b"id,value\n1,kept\n";
    fs::write(&target, bytes).unwrap();
    let alias = root.path().join("selected.csv");
    symlink(&target, &alias).unwrap();

    let summary = create_project(&store, crate::common::import_payload(&alias)).unwrap();
    let meta = summary.meta;
    let canonical = target.canonicalize().unwrap();
    assert_eq!(
        meta.source_path.as_deref().map(Path::new),
        Some(canonical.as_path())
    );
    assert_eq!(meta.source_file_name.as_deref(), Some("selected.csv"));
    assert_eq!(
        meta.source_sha256.as_deref(),
        Some(format!("{:x}", Sha256::digest(bytes)).as_str())
    );
    assert_eq!(fs::read(&target).unwrap(), bytes);
}

#[test]
fn retargeting_the_selected_symlink_during_copy_keeps_the_copied_snapshot() {
    use std::os::unix::fs::symlink;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let original = root.path().join("original.csv");
    let replacement = root.path().join("replacement.csv");
    let original_bytes = b"id,value\n1,original\n";
    let replacement_bytes = b"id,value\n1,replacement\n";
    fs::write(&original, original_bytes).unwrap();
    fs::write(&replacement, replacement_bytes).unwrap();
    let alias = root.path().join("selected.csv");
    symlink(&original, &alias).unwrap();

    let alias_for_callback = alias.clone();
    let replacement_for_callback = replacement.clone();
    let swapped = Arc::new(AtomicUsize::new(0));
    let swapped_callback = swapped.clone();
    let progress: ProgressFn = Arc::new(move |event| {
        if event.message.as_deref() == Some("Copying source")
            && event.done > 0
            && swapped_callback.swap(1, Ordering::SeqCst) == 0
        {
            fs::remove_file(&alias_for_callback).unwrap();
            symlink(&replacement_for_callback, &alias_for_callback).unwrap();
        }
    });
    let guard = queue_job(JobKind::Import, None).unwrap();
    let job = JobContext::with_job(guard, Some(progress));
    let summary =
        create_project_with_job(&store, crate::common::import_payload(&alias), &job).unwrap();
    let meta = summary.meta;

    // The source symlink now resolves to the replacement, but the recorded
    // path and hash stay bound to the original file that was copied.
    assert_eq!(fs::read(&alias).unwrap(), replacement_bytes);
    let original_canonical = original.canonicalize().unwrap();
    let replacement_canonical = replacement.canonicalize().unwrap();
    assert_eq!(
        meta.source_path.as_deref().map(Path::new),
        Some(original_canonical.as_path())
    );
    assert_ne!(
        meta.source_path.as_deref().map(Path::new),
        Some(replacement_canonical.as_path())
    );
    assert_eq!(
        meta.source_sha256.as_deref(),
        Some(format!("{:x}", Sha256::digest(original_bytes)).as_str())
    );
    assert_eq!(meta.source_size, Some(original_bytes.len() as u64));
}

#[test]
fn replacing_the_source_during_copy_is_rejected_even_with_same_size_and_mtime() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let source = root.path().join("source.csv");
    let replacement = root.path().join("replacement.csv");
    let original_bytes = b"id,value\n1,original\n";
    let replacement_bytes = b"id,value\n1,replaced\n";
    assert_eq!(original_bytes.len(), replacement_bytes.len());
    fs::write(&source, original_bytes).unwrap();
    fs::write(&replacement, replacement_bytes).unwrap();
    let modified = fs::metadata(&source).unwrap().modified().unwrap();
    let replacement_file = fs::OpenOptions::new()
        .write(true)
        .open(&replacement)
        .unwrap();
    replacement_file
        .set_times(fs::FileTimes::new().set_modified(modified))
        .unwrap();
    drop(replacement_file);

    let source_for_callback = source.clone();
    let replacement_for_callback = replacement.clone();
    let swapped = Arc::new(AtomicUsize::new(0));
    let swapped_callback = swapped.clone();
    let progress: ProgressFn = Arc::new(move |event| {
        if event.message.as_deref() == Some("Copying source")
            && event.done > 0
            && swapped_callback.swap(1, Ordering::SeqCst) == 0
        {
            fs::rename(&replacement_for_callback, &source_for_callback).unwrap();
        }
    });
    let guard = queue_job(JobKind::Import, None).unwrap();
    let job = JobContext::with_job(guard, Some(progress));
    let error = create_project_with_job(&store, crate::common::import_payload(&source), &job)
        .expect_err("a replaced source must not be recorded as imported");
    assert!(
        error
            .to_string()
            .contains("Source file changed during import"),
        "{error}"
    );
    assert!(store.try_all().unwrap().is_empty());
    assert!(fs::read_dir(store.staging_root()).unwrap().next().is_none());
    assert_eq!(fs::read(&source).unwrap(), replacement_bytes);
}
