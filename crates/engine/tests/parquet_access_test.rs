//! Page I/O must scale with touched row groups, not with original row offsets.

use std::{
    fs::{self, File},
    path::PathBuf,
    sync::{Mutex, MutexGuard},
};

use polars::prelude::*;
use uuid::Uuid;

use trivium_engine::{
    jobs::{queue_job, request_cancel, JobContext, JobKind},
    project_io::{
        project_read_stats, read_page_dataframe, read_page_dataframe_with_job,
        read_page_rows_dataframe, read_page_rows_dataframe_with_job, read_project_columns_with_job,
        read_project_schema_and_row_count, reset_project_read_counters, ProjectBatchReader,
        PROJECT_BATCH_ROWS,
    },
};

static LOCK: Mutex<()> = Mutex::new(());

fn guard() -> MutexGuard<'static, ()> {
    LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct Fixture {
    root: PathBuf,
    path: PathBuf,
}

impl Fixture {
    fn new(rows: usize, group_size: usize) -> Self {
        let root = std::env::temp_dir().join(format!("trivium-parquet-access-{}", Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        let path = root.join("data.parquet");
        let nanos: Vec<i64> = (0..rows)
            .map(|row| 1_700_000_000_000_000_000 + row as i64)
            .collect();
        let frame = DataFrame::new_infer_height(vec![
            Series::new("seq".into(), (0..rows as u64).collect::<Vec<_>>()).into(),
            Series::new("text".into(), (0..rows).map(text).collect::<Vec<_>>()).into(),
            Series::new(
                "maybe".into(),
                (0..rows)
                    .map(|row| (row % 3 != 0).then_some(if row % 3 == 1 { "" } else { "value" }))
                    .collect::<Vec<_>>(),
            )
            .into(),
            Series::new(
                "uint".into(),
                (0..rows)
                    .map(|row| u64::MAX - row as u64)
                    .collect::<Vec<_>>(),
            )
            .into(),
            Series::new("nanos".into(), nanos)
                .cast(&DataType::Datetime(TimeUnit::Nanoseconds, None))
                .unwrap()
                .into(),
            Series::new(
                "original".into(),
                (0..rows)
                    .map(|row| {
                        format!(r#"{{"large":18446744073709551615,"row":{row},"explicit":null}}"#)
                    })
                    .collect::<Vec<_>>(),
            )
            .into(),
        ])
        .unwrap();
        let mut writer = ParquetWriter::new(File::create(&path).unwrap())
            .with_statistics(StatisticsOptions::empty())
            .batched(frame.schema())
            .unwrap();
        for start in (0..rows).step_by(group_size) {
            writer
                .write_batch(&frame.slice(start as i64, group_size.min(rows - start)))
                .unwrap();
        }
        writer.finish().unwrap();
        Self { root, path }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn text(row: usize) -> String {
    format!("source-{row:08}-{}", "exact-value-".repeat(20))
}

fn columns() -> Vec<String> {
    ["text", "seq", "maybe", "uint", "nanos", "original"]
        .map(String::from)
        .to_vec()
}

fn assert_rows(frame: &DataFrame, expected: &[usize]) {
    assert_eq!(frame.height(), expected.len());
    assert_eq!(
        frame.get_column_names(),
        ["text", "seq", "maybe", "uint", "nanos", "original"]
    );
    for (index, source) in expected.iter().copied().enumerate() {
        assert_eq!(
            frame.column("text").unwrap().str().unwrap().get(index),
            Some(text(source).as_str())
        );
        assert_eq!(
            frame.column("seq").unwrap().u64().unwrap().get(index),
            Some(source as u64)
        );
        let expected = match source % 3 {
            0 => None,
            1 => Some(""),
            _ => Some("value"),
        };
        assert_eq!(
            frame.column("maybe").unwrap().str().unwrap().get(index),
            expected
        );
        assert_eq!(
            frame.column("uint").unwrap().u64().unwrap().get(index),
            Some(u64::MAX - source as u64)
        );
        assert_eq!(
            frame.column("nanos").unwrap().get(index).unwrap(),
            AnyValue::Datetime(
                1_700_000_000_000_000_000 + source as i64,
                TimeUnit::Nanoseconds,
                None
            )
        );
        assert_eq!(
            frame.column("original").unwrap().str().unwrap().get(index),
            Some(
                format!(r#"{{"large":18446744073709551615,"row":{source},"explicit":null}}"#)
                    .as_str()
            )
        );
    }
}

#[test]
fn source_start_middle_last_read_only_intersected_groups_without_row_id_or_statistics() {
    let _lock = guard();
    let fixture = Fixture::new(5199, 128);
    for offset in [0, 2600, 5189] {
        reset_project_read_counters();
        let page = read_page_dataframe(&fixture.path, &columns(), offset, 10).unwrap();
        assert_rows(&page, &(offset..offset + 10).collect::<Vec<_>>());
        let stats = project_read_stats();
        assert_eq!(stats.decoded_row_groups, 1, "{stats:?}");
        assert_eq!(stats.decoded_rows, 10, "{stats:?}");
        assert!(
            stats.column_bytes > 0
                && stats.io_bytes >= stats.column_bytes
                && stats.column_bytes < fs::metadata(&fixture.path).unwrap().len() / 4,
            "{stats:?}"
        );
        assert!(stats.max_batch_rows <= PROJECT_BATCH_ROWS as u64);
    }
}

#[test]
fn crossing_group_edges_and_sparse_repeated_unsorted_ids_preserve_source_values() {
    let _lock = guard();
    let fixture = Fixture::new(5199, 128);
    reset_project_read_counters();
    let page = read_page_dataframe(&fixture.path, &columns(), 124, 10).unwrap();
    assert_rows(&page, &(124..134).collect::<Vec<_>>());
    assert_eq!(project_read_stats().decoded_row_groups, 2);

    reset_project_read_counters();
    let expected = [5198, 3, 2500, 3, 5198];
    let sparse = read_page_rows_dataframe(&fixture.path, &columns(), &expected).unwrap();
    assert_rows(&sparse, &expected);
    let stats = project_read_stats();
    assert_eq!(stats.decoded_row_groups, 3, "{stats:?}");
    assert!(
        stats.decoded_rows <= 384,
        "sparse gather decoded skipped groups: {stats:?}"
    );
    assert!(
        sparse.estimated_size() < 16_384,
        "page retains unrelated source string buffers"
    );
}

#[test]
fn projection_reads_only_requested_column_chunks_and_empty_requests_do_no_io() {
    let _lock = guard();
    let fixture = Fixture::new(5199, 128);
    let (schema, rows) = read_project_schema_and_row_count(&fixture.path).unwrap();
    assert_eq!(
        schema,
        ["seq", "text", "maybe", "uint", "nanos", "original"]
    );
    assert_eq!(rows, 5199);
    reset_project_read_counters();
    let projected = read_page_dataframe(&fixture.path, &["uint".into()], 5100, 5).unwrap();
    assert_eq!(projected.get_column_names(), ["uint"]);
    assert_eq!(
        projected.column("uint").unwrap().u64().unwrap().get(0),
        Some(u64::MAX - 5100)
    );
    let projected_bytes = project_read_stats().column_bytes;
    reset_project_read_counters();
    read_page_dataframe(&fixture.path, &columns(), 5100, 5).unwrap();
    assert!(project_read_stats().column_bytes > projected_bytes);

    reset_project_read_counters();
    assert_eq!(
        read_page_dataframe(&fixture.path, &columns(), 0, 0)
            .unwrap()
            .height(),
        0
    );
    assert_eq!(
        read_page_rows_dataframe(&fixture.path, &columns(), &[])
            .unwrap()
            .height(),
        0
    );
    assert_eq!(project_read_stats().io_bytes, 0);
    let beyond = read_page_dataframe(&fixture.path, &columns(), 8000, 5).unwrap();
    assert_eq!(beyond.width(), columns().len());
    assert_eq!(beyond.height(), 0);
    assert_eq!(project_read_stats().decoded_row_groups, 0);
    assert!(read_page_rows_dataframe(&fixture.path, &columns(), &[5199]).is_err());
}

#[test]
fn large_row_groups_stream_bounded_chunks_with_original_global_offsets() {
    let _lock = guard();
    let fixture = Fixture::new(25_000, 12_500);
    reset_project_read_counters();
    let reader = ProjectBatchReader::open(&fixture.path, &["seq".into()]).unwrap();
    let mut expected_offset = 0;
    for batch in reader {
        let batch = batch.unwrap();
        assert_eq!(batch.offset, expected_offset);
        assert!(batch.frame.height() <= PROJECT_BATCH_ROWS);
        assert_eq!(
            batch.frame.column("seq").unwrap().u64().unwrap().get(0),
            Some(batch.offset as u64)
        );
        expected_offset += batch.frame.height();
    }
    assert_eq!(expected_offset, 25_000);
    let stats = project_read_stats();
    assert_eq!(stats.decoded_row_groups, 2);
    assert_eq!(stats.decoded_rows, 25_000);
    assert_eq!(stats.max_batch_rows, PROJECT_BATCH_ROWS as u64);
}

#[test]
fn partial_string_batches_do_not_retain_unselected_dictionary_text() {
    let _lock = guard();
    let fixture = Fixture::new(25_000, 25_000);
    let mut reader = ProjectBatchReader::open(&fixture.path, &["text".into()]).unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.frame.height(), PROJECT_BATCH_ROWS);
    let strings = batch.frame.column("text").unwrap().str().unwrap();
    let visible_bytes: usize = strings.no_null_iter().map(str::len).sum();
    let retained_bytes: usize = strings
        .downcast_iter()
        .map(|array| array.total_buffer_len())
        .sum();
    assert!(
        retained_bytes <= visible_bytes + 8192,
        "partial batches must release unselected row-group text: {retained_bytes} retained for {visible_bytes} visible bytes"
    );
}

#[test]
fn small_pages_release_unselected_string_buffers_before_accumulating_groups() {
    let _lock = guard();
    let fixture = Fixture::new(25_000, 25_000);
    for (frame, rows) in [
        (
            read_page_dataframe(&fixture.path, &columns(), 5000, 3).unwrap(),
            vec![5000, 5001, 5002],
        ),
        (
            read_page_rows_dataframe(&fixture.path, &columns(), &[0, 12_500, 24_999, 12_500])
                .unwrap(),
            vec![0, 12_500, 24_999, 12_500],
        ),
    ] {
        assert_rows(&frame, &rows);
        let strings = frame.column("text").unwrap().str().unwrap();
        let visible_bytes: usize = strings.no_null_iter().map(str::len).sum();
        let retained_bytes: usize = strings
            .downcast_iter()
            .map(|array| array.total_buffer_len())
            .sum();
        assert!(
            retained_bytes <= visible_bytes + 8192,
            "pages must release unselected text: {retained_bytes} retained for {visible_bytes} visible bytes"
        );
    }
}

#[test]
fn cancellation_before_or_between_batches_stops_further_parquet_io() {
    let _lock = guard();
    let fixture = Fixture::new(25_000, 12_500);
    let guard = queue_job(JobKind::Query, None).unwrap();
    let job = JobContext::with_job(guard, None);
    let mut reader = ProjectBatchReader::open(&fixture.path, &["seq".into()]).unwrap();
    reset_project_read_counters();
    assert_eq!(
        reader.next_with_job(&job).unwrap().unwrap().frame.height(),
        PROJECT_BATCH_ROWS
    );
    let before = project_read_stats();
    request_cancel(job.id().unwrap());
    assert!(reader
        .next_with_job(&job)
        .unwrap()
        .unwrap_err()
        .to_string()
        .contains("Cancelled"));
    assert_eq!(project_read_stats(), before);
    assert!(reader.next_with_job(&job).is_none());

    reset_project_read_counters();
    assert!(read_page_dataframe_with_job(&fixture.path, &columns(), 0, 10, &job).is_err());
    assert_eq!(project_read_stats().io_bytes, 0);
    assert!(read_page_rows_dataframe_with_job(&fixture.path, &columns(), &[1], &job).is_err());
    assert_eq!(project_read_stats().io_bytes, 0);
    assert!(read_project_columns_with_job(&fixture.path, &columns(), &job).is_err());
    assert_eq!(project_read_stats().io_bytes, 0);
}

#[test]
fn two_million_row_first_middle_last_pages_have_constant_group_io() {
    let _lock = guard();
    let rows = 2_000_000usize;
    let group_rows = 50_000usize;
    let root = std::env::temp_dir().join(format!("trivium-parquet-large-{}", Uuid::new_v4()));
    fs::create_dir_all(&root).unwrap();
    let fixture = Fixture {
        path: root.join("data.parquet"),
        root,
    };
    let frame = DataFrame::new_infer_height(vec![Series::new(
        "exact".into(),
        (0..rows)
            .map(|row| u64::MAX - row as u64)
            .collect::<Vec<_>>(),
    )
    .into()])
    .unwrap();
    let mut writer = ParquetWriter::new(File::create(&fixture.path).unwrap())
        .with_statistics(StatisticsOptions::empty())
        .batched(frame.schema())
        .unwrap();
    for start in (0..rows).step_by(group_rows) {
        writer
            .write_batch(&frame.slice(start as i64, group_rows))
            .unwrap();
    }
    writer.finish().unwrap();
    drop(writer);
    drop(frame);
    let file_bytes = fs::metadata(&fixture.path).unwrap().len();
    for offset in [0, 1_000_000, 1_999_750] {
        reset_project_read_counters();
        let page = read_page_dataframe(&fixture.path, &["exact".into()], offset, 250).unwrap();
        assert_eq!(page.height(), 250);
        for (index, value) in page
            .column("exact")
            .unwrap()
            .u64()
            .unwrap()
            .iter()
            .enumerate()
        {
            assert_eq!(value, Some(u64::MAX - (offset + index) as u64));
        }
        let stats = project_read_stats();
        assert_eq!(stats.decoded_row_groups, 1, "{stats:?}");
        assert_eq!(stats.decoded_rows, 250, "{stats:?}");
        assert_eq!(stats.max_batch_rows, 250, "{stats:?}");
        assert!(stats.column_bytes < file_bytes / 10, "{stats:?}");
        assert!(stats.io_bytes < file_bytes / 4, "{stats:?}");
    }
}

#[test]
fn contiguous_pages_decode_exactly_the_rows_requested_within_or_across_groups() {
    let _lock = guard();
    let fixture = Fixture::new(40_000, 12_000);
    for (offset, limit, expected) in [
        (0, 10, 10),
        (24_030, 7, 7),
        (23_995, 10, 10),
        (39_998, usize::MAX, 2),
    ] {
        reset_project_read_counters();
        let page = read_page_dataframe(&fixture.path, &columns(), offset, limit).unwrap();
        assert_rows(&page, &(offset..offset + expected).collect::<Vec<_>>());
        let stats = project_read_stats();
        assert_eq!(stats.decoded_rows, expected as u64, "{stats:?}");
        assert!(stats.max_batch_rows <= PROJECT_BATCH_ROWS as u64);
    }

    reset_project_read_counters();
    let mut reader =
        ProjectBatchReader::for_range(&fixture.path, &["seq".into()], 24_030, 36_007).unwrap();
    for (offset, height) in [(24_030, 8192), (32_222, 3778), (36_000, 7)] {
        let batch = reader.next().unwrap().unwrap();
        assert_eq!((batch.offset, batch.frame.height()), (offset, height));
        assert!(batch
            .frame
            .column("seq")
            .unwrap()
            .u64()
            .unwrap()
            .no_null_iter()
            .eq((offset..offset + height).map(|row| row as u64)));
    }
    assert!(reader.next().is_none());
    assert_eq!(project_read_stats().decoded_rows, 36_007 - 24_030);

    reset_project_read_counters();
    let expected = [39_999, 3, 24_001, 3];
    let sparse = read_page_rows_dataframe(&fixture.path, &columns(), &expected).unwrap();
    assert_rows(&sparse, &expected);
    assert_eq!(project_read_stats().decoded_row_groups, 3);
}

#[test]
fn sparse_requests_stop_decoding_at_the_last_requested_row() {
    let _lock = guard();
    let fixture = Fixture::new(25_000, 12_500);
    for (expected, decoded_rows) in [
        (vec![1, 1], 2),
        (vec![12_501, 3, 3], PROJECT_BATCH_ROWS + 2),
        (vec![12_502, 12_501, 12_502], 3),
        (vec![12_500, 12_499, 12_500], 12_501),
    ] {
        reset_project_read_counters();
        let page = read_page_rows_dataframe(&fixture.path, &columns(), &expected).unwrap();
        assert_rows(&page, &expected);
        let stats = project_read_stats();
        assert_eq!(stats.decoded_rows, decoded_rows as u64, "{stats:?}");
        assert!(stats.max_batch_rows <= PROJECT_BATCH_ROWS as u64);
        assert!(page.estimated_size() < 16_384);
    }
}
