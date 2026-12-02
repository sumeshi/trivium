use super::{
    analysis_data::{AnalysisSource, SelectedRows},
    query::QuerySpec,
};
use crate::{
    analysis::stats::StatsAccumulator,
    error::AppError,
    export::{
        atomic::{validate_destination, write_atomically},
        ranks::RowRanks,
        sorted_runs::ExternalSorter,
    },
    jobs::JobContext,
    project_io::INTERNAL_ROW_ID,
    store::ProjectsStore,
};
use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::{io::Write, path::PathBuf};
use uuid::Uuid;
mod render;

const REPORT_STATS_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Deserialize)]
pub struct BuildReportPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    #[serde(default)]
    pub search: Option<String>,
    /// Columns included in the report, independent of the search scope.
    #[serde(default)]
    pub columns: Option<Vec<String>>,
    #[serde(default, rename = "searchColumns")]
    pub search_columns: Option<Vec<String>>,
    #[serde(default, rename = "flagFilter")]
    pub flag_filter: Option<String>,
    #[serde(default, rename = "bookmarkedOnly")]
    pub bookmarked_only: Option<bool>,
    #[serde(default, rename = "sortKey")]
    pub sort_key: Option<String>,
    #[serde(default, rename = "sortDirection")]
    pub sort_direction: Option<String>,
    #[serde(default)]
    pub condition: Option<crate::condition::Node>,
    pub destination: String,
    #[serde(default, rename = "allowOverwrite")]
    pub allow_overwrite: bool,
}

#[derive(Debug, Serialize)]
pub struct ReportMeta {
    pub total_rows: usize,
    /// Same value as `query_project_rows(...).total_filtered_rows`.
    pub hit_rows: usize,
    pub flagged_in_matches: usize,
}

/// Write an atomic report without retaining the source frame or all HTML rows.
pub fn build_report(
    store: &ProjectsStore,
    payload: BuildReportPayload,
) -> Result<ReportMeta, AppError> {
    build_report_with_job(store, payload, &JobContext::none())
}

pub fn build_report_with_job(
    store: &ProjectsStore,
    payload: BuildReportPayload,
    job: &JobContext,
) -> Result<ReportMeta, AppError> {
    build_with_stats_budget(store, payload, job, REPORT_STATS_BYTES)
}

fn build_with_stats_budget(
    store: &ProjectsStore,
    payload: BuildReportPayload,
    job: &JobContext,
    stats_budget: usize,
) -> Result<ReportMeta, AppError> {
    let spec = QuerySpec {
        search: payload.search.clone(),
        search_columns: payload.search_columns.clone(),
        condition: payload.condition.clone(),
        flag_filter: payload.flag_filter.clone(),
        bookmarked_only: payload.bookmarked_only,
        sort_key: payload.sort_key.clone(),
        sort_direction: payload.sort_direction.clone(),
    };
    let source = AnalysisSource::open(store, payload.project_id, &spec, job)?;
    let display = match &payload.columns {
        Some(columns) => source.columns(columns, "display columns")?,
        None => source.target.columns.clone(),
    };
    let mut projection = if display.is_empty() {
        vec![source
            .target
            .columns
            .first()
            .cloned()
            .unwrap_or_else(|| INTERNAL_ROW_ID.into())]
    } else {
        display.clone()
    };
    let mut unique = std::collections::HashSet::new();
    projection.retain(|column| unique.insert(column.clone()));
    let mut reader = source.selected_reader(&projection)?;
    let selected = SelectedRows::new(source.target.total_rows, &source.target.ids);
    let empty = reader.empty_frame().map_err(AppError::from)?;
    let mut stats = display
        .iter()
        .map(|column| {
            StatsAccumulator::new(
                column,
                empty
                    .column(column)
                    .expect("projected report column")
                    .dtype(),
            )
        })
        .collect::<Vec<_>>();
    let mut remaining = stats_budget
        .checked_sub(stats.iter().map(StatsAccumulator::accounted_bytes).sum())
        .ok_or_else(|| {
            AppError::Message(
                "Report statistics exceed the memory limit. Select fewer columns.".into(),
            )
        })?;
    let annotated = source
        .target
        .ids
        .iter()
        .copied()
        .filter(|id| {
            source
                .target
                .flags
                .get(id)
                .is_some_and(|entry| entry.is_annotated())
        })
        .collect::<Vec<_>>();
    let destination = PathBuf::from(&payload.destination);
    let validate = || validate_destination(&destination, store, payload.allow_overwrite);
    write_atomically(&destination, job, validate, |workspace, writer| {
        writer
            .write_all(render::prefix(&source, &spec).as_bytes())
            .context("failed to write report header")?;
        let ordered = annotated.windows(2).all(|ids| ids[0] < ids[1]);
        let mut ranks = (!ordered)
            .then(|| {
                RowRanks::new(
                    source.target.total_rows,
                    &annotated,
                    &workspace.join("ranks"),
                    job,
                )
            })
            .transpose()?;
        let mut ordinal = 0;
        let mut sorter = (!ordered)
            .then(|| ExternalSorter::new(&workspace.join("rows")))
            .transpose()?;
        if annotated.is_empty() {
            writer
                .write_all(b"<p>No annotated rows in the current filter.</p>\n")
                .context("failed to write empty report")?;
        } else {
            writer
                .write_all(render::rows_header(&display).as_bytes())
                .context("failed to write report table")?;
        }
        let mut written = 0;
        while let Some(batch) = reader.next_with_job(job) {
            let batch = batch.map_err(AppError::from)?;
            for (column, acc) in display.iter().zip(&mut stats) {
                // All other columns keep their allocations while this one grows.
                // Reuse the column's bounds on formatting, rehashing and output.
                let available = remaining + acc.accounted_bytes();
                acc.limit_bytes_to(available);
                acc.observe(
                    batch
                        .frame
                        .column(column)
                        .expect("projected report column")
                        .as_materialized_series(),
                    (0..batch.frame.height()).filter(|&row| selected.contains(batch.offset + row)),
                    job,
                )?;
                remaining = available - acc.accounted_bytes();
            }
            for row in 0..batch.frame.height() {
                if row.is_multiple_of(1024) {
                    job.check_cancelled()?;
                }
                let id = batch.offset + row;
                let rank = if let Some(ranks) = &mut ranks {
                    ranks.get(id, job)?
                } else if annotated.get(ordinal) == Some(&id) {
                    let rank = ordinal;
                    ordinal += 1;
                    Some(rank)
                } else {
                    None
                };
                if let Some(rank) = rank {
                    let html = render::row(
                        &display,
                        &batch.frame,
                        row,
                        id,
                        source.target.flags.get(&id),
                    )?;
                    if let Some(sorter) = &mut sorter {
                        sorter.push(rank as u64, html.as_bytes(), job)?;
                    } else {
                        writer
                            .write_all(html.as_bytes())
                            .context("failed to write report row")?;
                    }
                    written += 1;
                }
            }
        }
        if written != annotated.len() {
            return Err(AppError::Message("Missing annotated report rows.".into()));
        }
        if let Some(sorter) = sorter {
            let mut rows = sorter.finish(job)?;
            while rows.write_next(writer, false, job)?.is_some() {}
        }
        if !annotated.is_empty() {
            writer
                .write_all(b"</tbody></table>\n")
                .context("failed to finish report table")?;
        }
        let stats = stats
            .into_iter()
            .map(|acc| acc.finish(1, job))
            .collect::<Result<Vec<_>, _>>()?;
        writer
            .write_all(render::suffix(&stats).as_bytes())
            .context("failed to finish report")?;
        Ok(())
    })?;
    Ok(ReportMeta {
        total_rows: source.target.total_rows,
        hit_rows: source.target.ids.len(),
        flagged_in_matches: source.target.annotated_filtered,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::projects::create_project;
    use serde_json::json;
    use std::fs;

    #[test]
    fn report_shares_one_statistics_budget_across_columns_before_replacing_output() {
        let root = tempfile::tempdir().unwrap();
        let store = ProjectsStore::new(root.path().join("cases")).unwrap();
        let source = root.path().join("two.csv");
        fs::write(
            &source,
            format!("first,second\n{},{}\n", "a".repeat(1500), "b".repeat(1500)),
        )
        .unwrap();
        let case = create_project(
            &store,
            serde_json::from_value(json!({"path": source})).unwrap(),
        )
        .unwrap();
        let output = root.path().join("report.html");
        let report = |columns: &[&str]| {
            let payload = serde_json::from_value(json!({
                "projectId": case.meta.id, "destination": output, "allowOverwrite": true, "columns": columns
            })).unwrap();
            build_with_stats_budget(&store, payload, &JobContext::none(), 7_000)
        };
        for column in ["c000001", "c000002"] {
            assert_eq!(report(&[column]).unwrap().hit_rows, 1);
        }
        let complete = fs::read(&output).unwrap();
        let error = report(&["c000001", "c000002"]).unwrap_err();
        assert!(error.to_string().contains("aggregation memory"), "{error}");
        assert_eq!(fs::read(output).unwrap(), complete);
    }
}
