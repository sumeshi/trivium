//! Reproducible before/after engine benchmark. Output is JSONL; fixture bytes
//! are shared between builds. Run each build serially after compilation.
use std::{fs, path::Path, process::Command, time::Instant};
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::ops::rows::QueryFilters;

use anyhow::{Context, Result};
use serde_json::json;
use trivium_engine::{
    ops::{
        cell::{get_cell, GetCellPayload},
        export::{export_project, ExportProjectPayload},
        flags::{update_annotation, UpdateAnnotationPayload},
        projects::{create_project, delete_project, CreateProjectPayload, ProjectRequest},
        rows::{clear_result_cache, query_project_rows, QueryRowsPayload, QuerySpec},
        stats::{column_stats, ColumnStatsPayload},
    },
    project_io::{read_page_dataframe, read_page_rows_dataframe, read_project_schema_columns},
    store::ProjectsStore,
};
use uuid::Uuid;

#[path = "bench/fixture.rs"]
mod fixture;
#[path = "architecture_bench/instrumentation.rs"]
mod instrumentation;
#[path = "architecture_bench/scenarios.rs"]
mod scenarios;

fn trials() -> usize {
    std::env::var("TRIVIUM_BENCH_TRIALS")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|runs| *runs > 0)
        .unwrap_or(3)
}
const PAGE: usize = 250;

fn pages(total: usize) -> [(&'static str, usize, usize); 3] {
    [
        ("first", 0, 0),
        ("middle", total / 2, total / 2),
        ("last", total.saturating_sub(PAGE), total - 1),
    ]
}

fn status_kib(name: &str) -> Option<u64> {
    fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|line| {
            line.strip_prefix(name)?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
}

fn measure<T>(label: &str, mut operation: impl FnMut() -> Result<T>) -> Result<T> {
    let runs = trials();
    let mut samples = Vec::new();
    let mut counters = Vec::new();
    let mut result = None;
    for _ in 0..runs {
        instrumentation::reset();
        let start = Instant::now();
        result = Some(operation()?);
        samples.push(start.elapsed().as_secs_f64() * 1000.0);
        counters.push(instrumentation::snapshot());
    }
    let mut sorted = samples.clone();
    sorted.sort_by(f64::total_cmp);
    println!(
        "{}",
        json!({"operation": label, "n": runs, "milliseconds": samples,
        "min_ms": sorted[0], "median_ms": sorted[(runs-1)/2].midpoint(sorted[runs/2]), "max_ms": sorted[sorted.len()-1],
        "peak_rss_kib": status_kib("VmHWM:"), "rss_kib": status_kib("VmRSS:"), "io": counters})
    );
    result.context("benchmark did not run")
}

fn query(store: &ProjectsStore, id: Uuid, spec: QuerySpec, offset: usize) -> Result<usize> {
    let result = query_project_rows(
        store,
        QueryRowsPayload {
            project_id: id,
            spec,
            offset: Some(offset),
            limit: Some(PAGE),
        },
    )?;
    anyhow::ensure!(result.rows.len() <= PAGE, "oversized query page");
    Ok(result.total_filtered_rows)
}

fn run_fixture(fixture: &str) -> Result<()> {
    let scratch = tempfile::tempdir()?;
    let root = scratch.path();
    let store = ProjectsStore::new(root.to_owned())?;
    println!(
        "{}",
        json!({"build_label":std::env::var("TRIVIUM_BENCH_LABEL").unwrap_or_else(|_| "current".into()),
        "fixture":fixture, "page_size":PAGE,
        "os_cache":"not dropped; generated/warm", "trials":trials(),
        "rss":"cumulative process VmHWM per fixture, engine only", "io_kind":instrumentation::kind()})
    );
    let mut imported_ids = Vec::new();
    let mut source_sha256 = None;
    let meta = measure("import", || {
        let summary = create_project(
            &store,
            CreateProjectPayload {
                import_options: None,
                path: fixture.to_string(),
                description: None,
                delimiter: None,
                restore_annotations: None,

                preview_token: None,
            },
        )?;
        let digest = summary
            .meta
            .source_sha256
            .as_ref()
            .context("missing source digest")?;
        anyhow::ensure!(
            source_sha256.get_or_insert_with(|| digest.clone()) == digest,
            "fixture changed between imports"
        );
        imported_ids.push(summary.meta.id);
        Ok(summary.meta)
    })?;
    anyhow::ensure!(meta.total_records > 0, "fixture must contain rows");
    let id = meta.id;
    for imported_id in imported_ids.into_iter().filter(|saved| *saved != id) {
        delete_project(
            &store,
            ProjectRequest {
                project_id: imported_id,
            },
        )?;
    }
    let path = store.project_dir(&id).join("data.parquet");
    let schema = read_project_schema_columns(&path)?;
    println!(
        "{}",
        json!({"source_sha256":source_sha256, "input_bytes":meta.source_size,
        "rows":meta.total_records,"columns":meta.columns.len(),
        "parquet_bytes":fs::metadata(&path)?.len()})
    );
    scenarios::isolated_searches(root, id)?;
    let column = |source: &str| fixture::source_column(&meta, source);
    measure("reopen_metadata", || {
        let fresh = ProjectsStore::new(root.to_owned())?;
        instrumentation::metadata_open(&fresh, id)
    })?;
    for (name, offset, _) in pages(meta.total_records) {
        measure(&format!("page_{name}"), || {
            let frame = read_page_dataframe(&path, &schema, offset, PAGE)?;
            anyhow::ensure!(
                frame.height() == PAGE.min(meta.total_records - offset),
                "unexpected page size"
            );
            Ok(())
        })?;
    }
    let datetime_column = column("ts")?;
    for (name, offset, row) in pages(meta.total_records) {
        measure(&format!("query_page_{name}"), || {
            query(&store, id, QuerySpec::default(), offset)
        })?;
        measure(&format!("full_cell_{name}"), || {
            get_cell(
                &store,
                GetCellPayload {
                    project_id: id,
                    row_index: row,
                    column_id: datetime_column.clone(),
                },
            )
            .map_err(Into::into)
        })?;
    }
    let sparse = [
        meta.total_records - 1,
        0,
        meta.total_records / 2,
        meta.total_records - 1,
    ];
    measure("page_sparse", || {
        let frame = read_page_rows_dataframe(&path, &schema, &sparse)?;
        anyhow::ensure!(
            frame.height() == sparse.len(),
            "unexpected sparse page size"
        );
        Ok(())
    })?;
    let spec = QuerySpec {
        filters: QueryFilters {
            search: Some(format!("{}:alice", column("user")?)),
            ..Default::default()
        },
        ..QuerySpec::default()
    };
    measure("query_scoped_cold", || {
        clear_result_cache();
        query(&store, id, spec.clone(), 0)
    })?;
    measure("query_scoped_cached", || query(&store, id, spec.clone(), 0))?;
    measure("stats_filtered", || {
        let result = column_stats(
            &store,
            ColumnStatsPayload {
                project_id: id,
                column: column("host")?,
                rare_max: 1,
                spec: spec.clone(),
            },
        )?;
        Ok(result)
    })?;
    // Fixed selectivity for every fixture: compare the same 100 source rows
    // with/without sorting. Annotation setup is outside the measurements.
    let sparse_count = meta.total_records.min(100);
    for index in 0..sparse_count {
        update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id: id,
                row_index: index * meta.total_records / sparse_count,
                patch: AnnotationPatch {
                    bookmarked: Some(true),
                    ..Default::default()
                },
            },
        )?;
    }
    for (label, sort_key) in [
        ("query_sparse_100_cold", None),
        ("query_sparse_100_sorted_cold", Some(column("ts")?)),
    ] {
        let sparse_spec = QuerySpec {
            filters: QueryFilters {
                bookmarked_only: Some(true),
                ..Default::default()
            },
            sort_key,
            sort_direction: Some("desc".into()),
        };
        measure(label, || {
            clear_result_cache();
            let matched = query(&store, id, sparse_spec.clone(), 0)?;
            anyhow::ensure!(matched == sparse_count, "unexpected sparse target size");
            Ok(())
        })?;
    }
    let sort = QuerySpec {
        sort_key: Some(column("ts")?),
        sort_direction: Some("desc".into()),
        ..QuerySpec::default()
    };
    measure("query_all_integer_sorted_cold", || {
        clear_result_cache();
        let matched = query(
            &store,
            id,
            QuerySpec {
                sort_key: Some(column("EventID")?),
                sort_direction: Some("desc".into()),
                ..QuerySpec::default()
            },
            0,
        )?;
        anyhow::ensure!(
            matched == meta.total_records,
            "unexpected all-row target size"
        );
        Ok(())
    })?;
    scenarios::sorted_pages(&store, id, &meta)?;
    scenarios::annotated_project(&store, id, &meta, root)?;
    measure("export_sorted_all", || {
        clear_result_cache();
        let result = export_project(
            &store,
            ExportProjectPayload {
                allow_overwrite: true,
                project_id: id,
                destination: root.join("sorted.csv").to_string_lossy().to_string(),
                scope: Some("filtered".into()),
                spec: sort.clone(),
                columns: None,
                row_indices: None,
                include_annotations: Some(true),
            },
        )?;
        Ok(result)
    })?;
    drop(store);
    scratch.close()?;
    println!(
        "{}",
        json!({"operation":"complete", "peak_rss_kib":status_kib("VmHWM:")})
    );
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("--search") {
        return scenarios::search_child(
            Path::new(args.get(1).context("missing project root")?),
            args.get(2).context("missing project id")?.parse()?,
            args.get(3).context("missing search scenario")?,
        );
    }
    if args.first().map(String::as_str) == Some("--single") {
        return run_fixture(args.get(1).context("missing fixture")?);
    }
    anyhow::ensure!(!args.is_empty(), "usage: architecture_bench FIXTURE...");
    for fixture in args {
        let status = Command::new(std::env::current_exe()?)
            .arg("--single")
            .arg(Path::new(&fixture))
            .status()?;
        anyhow::ensure!(status.success(), "fixture child failed: {status}");
    }
    Ok(())
}
