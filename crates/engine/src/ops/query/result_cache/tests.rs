use super::*;
use crate::ops::rows::QueryFilters;

fn key(project_id: Uuid, spec: &str) -> QueryCacheKey {
    QueryCacheKey {
        project_id,
        spec: Clauses::test_key(spec).into(),
        within: None,
        data_revision: DataRevision {
            path: Path::new("data.parquet").into(),
            identity: [0; 32],
        },
        datetime_formats: None,
        annotation_token: None,
    }
}

fn result(rows: usize) -> CachedResult {
    CachedResult::new((0..rows).collect::<Vec<_>>(), 0, Default::default())
}

#[test]
fn known_flag_counts_skip_the_recount_after_an_edit() {
    for (rows, flagged, expected) in [(0, 2, 0), (3, 0, 0), (3, 4, 3), (4, 2, 2)] {
        let count = result(rows)
            .filtered_flag_count(None, version(1), 4, flagged, |_| panic!("unexpected scan"))
            .unwrap();
        assert_eq!(count, expected);
    }
}

#[test]
fn single_edits_advance_only_known_counts_without_scanning_reordered_results() {
    let mut cached = CachedResult::new(vec![1, 3], 0, Some(version(0)));
    for (rev, row, delta, expected) in [(1, 1, 1, 1), (2, 2, 1, 1), (3, 1, -1, 0)] {
        cached.apply_flag_delta(version(rev - 1), version(rev), row, delta);
        let count = cached
            .filtered_flag_count(None, version(rev), 4, 1, |_| panic!("unexpected scan"))
            .unwrap();
        assert_eq!(count, expected);
    }
    cached.apply_flag_delta(version(4), version(5), 3, 1);
    assert_eq!(cached.annotation_version, Some(version(3)));

    let mut sorted = CachedResult::new(vec![3, 1], 1, Some(version(0)));
    sorted.apply_flag_delta(version(0), version(1), 1, 0);
    sorted.apply_flag_delta(version(1), version(2), 1, -1);
    assert_eq!(sorted.annotation_version, Some(version(1)));
}

#[test]
fn recount_reuses_reordered_membership_only_when_the_index_fits() {
    let key = key(Uuid::new_v4(), "sorted");
    for total in [8, 8192] {
        let entry = CachedResult::new(vec![3, 1], 0, None);
        let mut snapshot = entry.clone();
        snapshot
            .index_reordered(total, &crate::jobs::JobContext::none())
            .unwrap();
        let bytes = entry_bytes(&key, &snapshot);
        for budget in [bytes, bytes - 1] {
            let mut cache = ResultCache::new(1, budget);
            cache.insert(key.clone(), entry.clone());
            cache.refresh_filtered_count(&key, &snapshot, version(1), 1);
            let mut updated = cache.get(&key).unwrap();
            assert_eq!(cache.stats().total_bytes, entry_bytes(&key, &updated));
            assert!(cache.stats().total_bytes <= budget);
            updated.apply_flag_delta(version(1), version(2), 2, 1);
            updated.apply_flag_delta(version(2), version(3), 1, -1);
            let expected = if budget == bytes { (3, 0) } else { (1, 1) };
            assert_eq!(
                (
                    updated.annotation_version.unwrap().revision,
                    updated.annotated_filtered
                ),
                expected
            );
        }
    }
}

#[test]
fn lru_promotes_hits_before_evicting() {
    let mut cache = ResultCache::new(2, MAX_RESULT_BYTES);
    let project = Uuid::new_v4();
    cache.insert(key(project, "a"), result(4));
    cache.insert(key(project, "b"), result(4));
    assert_eq!(cache.get(&key(project, "a")).map(|c| c.ids.len()), Some(4));
    cache.insert(key(project, "c"), result(4));

    assert_eq!(cache.stats().entries, 2);
    assert!(cache.get(&key(project, "b")).is_none());
    assert!(cache.get(&key(project, "a")).is_some());
}

#[test]
fn many_logs_share_one_budget_without_displacing_each_others_searches() {
    let mut cache = ResultCache::new(MAX_RESULTS, MAX_RESULT_BYTES);
    let logs: Vec<_> = (0..16).map(|_| Uuid::new_v4()).collect();
    for spec in ["literal", "timeline"] {
        for &id in &logs {
            cache.insert(key(id, spec), result(2));
        }
    }
    for &id in &logs {
        assert!(cache.get(&key(id, "literal")).is_some());
        assert!(cache.get(&key(id, "timeline")).is_some());
    }
    for _ in 0..MAX_RESULTS {
        cache.insert(key(Uuid::new_v4(), "more"), result(2));
    }
    assert_eq!(cache.stats().entries, MAX_RESULTS);
    assert_eq!(cache.stats().evictions, 2 * logs.len() as u64);
}

#[test]
fn oversized_result_is_not_retained_or_reported_as_hit() {
    let mut cache = ResultCache::new(2, 1024);
    let project = Uuid::new_v4();
    // Spare capacity must not evict a small result.
    let mut ids = Vec::with_capacity(1024);
    ids.push(0);
    cache.insert(key(project, "small"), CachedResult::new(ids, 0, None));
    let before = cache.stats();
    cache.insert(key(project, "large"), result(1024));
    assert_eq!(cache.stats(), before);
    assert!(cache.get(&key(project, "small")).is_some());
    assert!(cache.get(&key(project, "large")).is_none());
}

#[test]
fn key_buffer_capacity_is_included_even_when_the_key_text_is_short() {
    let mut cache = ResultCache::new(MAX_RESULTS, 1024);
    let project = Uuid::new_v4();
    for field in ["spec", "within", "datetime_formats"] {
        let mut oversized = key(project, "a");
        let mut text = String::with_capacity(2048);
        text.push('a');
        match field {
            "spec" => {
                std::sync::Arc::get_mut(&mut oversized.spec)
                    .unwrap()
                    .options = text
            }
            "within" => oversized.within = Some(text),
            _ => oversized.datetime_formats = Some(text),
        }
        let lookup = oversized.clone();
        let entry = result(0);
        assert!(entry_bytes(&oversized, &entry) > cache.max_bytes);
        cache.insert(oversized, entry);
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().total_bytes, 0);
        assert!(cache.get(&lookup).is_none());
    }
}

#[test]
fn total_budget_evicts_the_oldest_result() {
    let project = Uuid::new_v4();
    let budget = 2 * entry_bytes(&key(project, "a"), &result(8));
    let mut cache = ResultCache::new(MAX_RESULTS, budget);
    cache.insert(key(project, "a"), result(8));
    cache.insert(key(project, "b"), result(8));
    assert!(cache.get(&key(project, "a")).is_some());
    cache.insert(key(project, "c"), result(8));

    let stats = cache.stats();
    assert_eq!(stats.entries, 2);
    assert_eq!(stats.total_bytes, budget);
    assert_eq!(stats.evictions, 1);
    assert!(cache.get(&key(project, "b")).is_none());
    assert!(cache.get(&key(project, "a")).is_some());
}

#[test]
fn deleting_a_project_keeps_other_projects() {
    let mut cache = ResultCache::new(MAX_RESULTS, MAX_RESULT_BYTES);
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    cache.insert(key(first, "a"), result(4));
    cache.insert(key(first, "b"), result(4));
    cache.insert(key(second, "a"), result(4));
    assert_eq!(cache.stats().entries, 3);
    cache.remove_project(&first);

    assert_eq!(cache.stats().entries, 1);
    assert_eq!(
        cache.stats().total_bytes,
        entry_bytes(&key(second, "a"), &result(4))
    );
    assert!(cache.get(&key(first, "a")).is_none());
    assert!(cache.get(&key(first, "b")).is_none());
    assert!(cache.get(&key(second, "a")).is_some());
}

#[test]
fn replacing_a_key_releases_its_previous_buffers_and_clear_resets_the_budget() {
    let mut cache = ResultCache::new(MAX_RESULTS, MAX_RESULT_BYTES);
    let project = Uuid::new_v4();
    let mut oversized_capacity = key(project, "a");
    std::sync::Arc::get_mut(&mut oversized_capacity.spec)
        .unwrap()
        .options
        .reserve(4096);
    cache.insert(oversized_capacity, result(8));
    let previous_bytes = cache.stats().total_bytes;
    let replacement = key(project, "a");
    let entry = result(4);
    let bytes = entry_bytes(&replacement, &entry);
    cache.insert(replacement, entry);
    assert_eq!(cache.stats().entries, 1);
    assert_eq!(cache.stats().total_bytes, bytes);
    assert!(bytes < previous_bytes);
    cache.clear();
    assert_eq!(cache.stats().entries, 0);
    assert_eq!(cache.stats().total_bytes, 0);
}

#[test]
fn retained_history_cannot_cross_data_or_annotation_revisions() {
    let mut cache = ResultCache::new(MAX_RESULTS, MAX_RESULT_BYTES);
    let mut first = key(Uuid::new_v4(), "annotation-dependent");
    first.annotation_token = Some(version(1));
    cache.insert(
        first.clone(),
        CachedResult::new(vec![3], 1, Some(version(1))),
    );
    let mut next = first.clone();
    next.annotation_token = Some(version(2));
    assert!(cache.get(&next).is_none());
    cache.insert(
        next.clone(),
        CachedResult::new(vec![9], 1, Some(version(2))),
    );
    assert_eq!(cache.get(&first).unwrap().ids.into_ids().as_slice(), &[3]);
    assert_eq!(cache.get(&next).unwrap().ids.into_ids().as_slice(), &[9]);
    next.data_revision.identity[0] += 1;
    assert!(cache.get(&next).is_none());
    next.data_revision = first.data_revision.clone();
    next.data_revision.path = Path::new("copy.parquet").into();
    assert!(cache.get(&next).is_none());
}

#[test]
fn normalization_matches_equivalent_specs() {
    let empty_scope = QuerySpec {
        filters: QueryFilters {
            search_columns: Some(Vec::new()),
            ..Default::default()
        },
        ..Default::default()
    };
    let omitted_scope = QuerySpec::default();
    assert_eq!(Clauses::new(&empty_scope), Clauses::new(&omitted_scope));

    let defaults_spelled_out = QuerySpec {
        filters: QueryFilters {
            flag_filter: Some("all".to_string()),
            bookmarked_only: Some(false),
            ..Default::default()
        },
        sort_direction: Some("asc".to_string()),
        ..Default::default()
    };
    assert_eq!(
        Clauses::new(&defaults_spelled_out),
        Clauses::new(&omitted_scope)
    );
    assert!(!spec_depends_on_annotations(&defaults_spelled_out));
    assert!(spec_depends_on_annotations(&QuerySpec {
        filters: QueryFilters {
            bookmarked_only: Some(true),
            ..Default::default()
        },
        ..Default::default()
    }));
}

#[test]
fn annotation_dependencies_follow_tag_operands_not_literal_source_text() {
    for search in [
        "@tag:review",
        "-@tag:*",
        "@TAG:\"triage: mail|review\"",
        "@tag:one|two",
    ] {
        assert!(
            spec_depends_on_annotations(&QuerySpec {
                filters: QueryFilters {
                    search: Some(search.into()),
                    ..Default::default()
                },
                ..Default::default()
            }),
            "{search}"
        );
    }
    for search in ["tag:review", "\"@tag:review\"", "message:@tag:review"] {
        assert!(
            !spec_depends_on_annotations(&QuerySpec {
                filters: QueryFilters {
                    search: Some(search.into()),
                    ..Default::default()
                },
                ..Default::default()
            }),
            "{search}"
        );
    }
}

#[test]
fn late_annotation_count_refresh_cannot_roll_back_a_newer_snapshot_or_copy_ids() {
    let mut cache = ResultCache::new(2, MAX_RESULT_BYTES);
    let key = key(Uuid::new_v4(), "data-only");
    let entry = result(8);
    let ids = entry.ids.clone();
    let bytes = entry_bytes(&key, &entry);
    cache.insert(key.clone(), entry.clone());
    cache.refresh_filtered_count(&key, &entry, version(3), 1);
    cache.refresh_filtered_count(&key, &entry, version(2), 99);
    let refreshed = cache.get(&key).unwrap();
    assert_eq!(
        (
            refreshed.annotation_version.unwrap().revision,
            refreshed.annotated_filtered
        ),
        (3, 1)
    );
    assert!(std::sync::Arc::ptr_eq(
        &ids.into_ids(),
        &refreshed.ids.clone().into_ids()
    ));
    cache.refresh_filtered_count(&key, &refreshed, version(1), 0);
    let restored = cache.get(&key).unwrap();
    assert_eq!(
        (restored.annotation_version, restored.annotated_filtered),
        (Some(version(1)), 0)
    );
    assert_eq!(cache.stats().total_bytes, bytes);
}

#[test]
fn broad_searches_fit_the_budget_without_losing_hidden_gaps_or_sort_order() {
    let job = crate::jobs::JobContext::none();
    let mut cache = ResultCache::new(2, 1024);
    let key = key(Uuid::new_v4(), "wide");
    let mut ids: Vec<_> = (0..8193)
        .filter(|id| !matches!(id, 0 | 1 | 4096 | 4097 | 8192))
        .collect();
    let rows = RowSet::matches(ids.clone(), 8193, &job).unwrap();
    cache.insert(key.clone(), CachedResult::new(rows, 0, None));
    let cached = cache.get(&key).unwrap().ids;
    assert_eq!(cached.len(), ids.len());
    for start in [0, 4092, 4094, ids.len() - 4] {
        let page = start..start + 4;
        assert_eq!(&*cached.page(page.clone()), &ids[page]);
        assert_eq!(cached.position(ids[start], &job).unwrap(), Some(start));
    }
    assert_eq!(cached.position(4096, &job).unwrap(), None);
    assert_eq!(
        cached.reconcile(&[8191, 2, 4097, 2, 8193], &job).unwrap(),
        [2, 8191]
    );
    ids.reverse();
    let sorted = RowSet::matches(ids.clone(), 8193, &job).unwrap();
    assert_eq!(&*sorted.page(0..4), &ids[..4]);
}
