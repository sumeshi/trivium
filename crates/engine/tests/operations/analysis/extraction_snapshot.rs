//! Extraction binds its scan to the project data file that resolved the query.

#[cfg(unix)]
#[test]
fn extraction_rejects_same_size_same_mtime_data_replacement() {
    use serde_json::json;
    use std::{
        fs,
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
    };
    use trivium_engine::{
        jobs::{queue_job, JobContext, JobKind, ProgressFn},
        ops::{
            extract::{extract_values, ExtractPayload, ExtractScope},
            rows::QuerySpec,
        },
    };

    let (root, store) = crate::common::workspace();
    let source = root.path().join("events.csv");
    fs::write(&source, "value\naa\n").unwrap();
    let id = crate::common::import(&store, &source);
    let path = store.project_dir(&id).join("data.parquet");
    let replacement = store.project_dir(&id).join("replacement.parquet");
    fs::copy(&path, &replacement).unwrap();
    let modified = fs::metadata(&path).unwrap().modified().unwrap();
    let file = fs::OpenOptions::new()
        .write(true)
        .open(&replacement)
        .unwrap();
    file.set_modified(modified).unwrap();
    drop(file);

    let swapped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&swapped);
    let replacement_path = replacement.clone();
    let data_path = path.clone();
    let progress: ProgressFn = Arc::new(move |event| {
        if event.message.as_deref() == Some("Extracting values")
            && event.done == 0
            && !flag.swap(true, Ordering::SeqCst)
        {
            fs::rename(&replacement_path, &data_path).unwrap();
        }
    });
    let guard = queue_job(JobKind::Analysis, Some(id)).unwrap();
    let job = JobContext::with_job(guard, Some(progress));
    let columns = crate::common::column_ids(&store, id);
    let error = extract_values(
        &store,
        ExtractPayload {
            project_id: id,
            columns: vec![columns["value"].clone()],
            format: serde_json::from_value(json!({
                "id": "a-run",
                "name": "A run",
                "pattern": "a+",
                "examples": [{"text": "aa", "values": ["aa"]}]
            }))
            .unwrap(),
            scope: ExtractScope::All,
            expected_result_token: None,
            spec: QuerySpec::default(),
        },
        &job,
    )
    .unwrap_err();
    assert!(error.to_string().contains("source data changed"), "{error}");
    assert!(swapped.load(Ordering::SeqCst));
}
