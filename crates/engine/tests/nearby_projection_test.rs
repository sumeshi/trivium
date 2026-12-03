use std::{fs::File, io::BufWriter, io::Write};

use trivium_engine::{
    jobs::JobContext,
    ops::{
        nearby::{open_nearby_csv, OpenNearbyCsvPayload},
        projects::{create_project, CreateProjectPayload},
    },
    project_io::{project_read_stats, reset_project_read_stats, PROJECT_BATCH_ROWS},
    store::ProjectsStore,
};

// These read counters are process-wide. Keep this measurement independent of
// the Nearby integration cases that open other projects concurrently.
#[test]
fn newest_first_nearby_reads_projected_batches_and_keeps_source_order_for_ties() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("newest-first.csv");
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let rows = PROJECT_BATCH_ROWS * 5;
    let mut source = BufWriter::new(File::create(&path).unwrap());
    writeln!(source, "time,evidence").unwrap();
    for index in 0..rows {
        let nanos = (rows - index) / 2;
        writeln!(
            source,
            "2026-12-03T00:00:00.{nanos:09}Z,event {}",
            index + 1
        )
        .unwrap();
    }
    source.flush().unwrap();
    drop(source);
    let case = create_project(
        &store,
        CreateProjectPayload {
            path: path.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
            import_options: None,
        },
    )
    .unwrap();

    reset_project_read_stats();
    let result = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            project_id: case.meta.id,
            row_index: rows / 2,
            column_id: case.meta.columns[0].id.clone(),
            minutes: 5,
        },
        &JobContext::none(),
    )
    .unwrap();
    let stats = project_read_stats();
    assert!(stats.decoded_row_groups <= 16, "{stats:?}");
    assert!(stats.decoded_rows <= (rows * 4) as u64, "{stats:?}");
    assert!(
        stats.max_batch_rows <= PROJECT_BATCH_ROWS as u64,
        "{stats:?}"
    );

    let mut generated = csv::Reader::from_path(result.meta.source_path.unwrap()).unwrap();
    let mut previous = None;
    let mut count = 0;
    for result in generated.records() {
        let record = result.unwrap();
        let original: usize = record[0].parse().unwrap();
        assert!((1..=rows).contains(&original));
        let nanos = (rows + 1 - original) / 2;
        assert_eq!(&record[1], format!("2026-12-03T00:00:00.{nanos:09}Z"));
        assert_eq!(&record[2], format!("event {original}"));
        let key = (nanos, original);
        assert!(previous.is_none_or(|previous| previous < key));
        previous = Some(key);
        count += 1;
    }
    assert_eq!(count, rows);
    assert_eq!(store.staging_root().read_dir().unwrap().count(), 0);
}
