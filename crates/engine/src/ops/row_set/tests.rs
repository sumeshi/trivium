use super::*;

#[test]
fn a_larger_replacement_cannot_supply_rows_outside_the_project() {
    for ids in [vec![0, 1, 2, 3], vec![0, 1, 3], vec![3, 1]] {
        assert!(matches!(
            RowSet::matches(ids, 3, &JobContext::none()),
            Err(AppError::StaleResult(_))
        ));
    }
}

#[test]
fn dense_result_tokens_agree_across_query_paths_and_bind_exclusions_and_order() {
    let job = JobContext::none();
    let token = |rows: RowSet| rows.token(Sha256::new(), &job).unwrap();
    let scanned = |ids| token(RowSet::matches(ids, 5, &job).unwrap());
    let direct = token(RowSet::ordered(5, vec![2], true));
    assert_eq!(direct, scanned(vec![0, 1, 3, 4]));
    assert_ne!(direct, scanned(vec![0, 2, 3, 4]));
    assert_ne!(direct, scanned(vec![4, 3, 1, 0]));
    assert_ne!(direct, token(RowSet::ordered(6, vec![2], true)));
    assert_ne!(direct, scanned(vec![2]));
}

#[test]
fn bitmap_spans_skip_empty_words_and_clip_both_edges() {
    let rows =
        SelectedRows::from_ids(201, &[0, 3, 63, 128, 191, 195, 200], &JobContext::none()).unwrap();
    assert!(rows.spans(1..200).eq([3..64, 128..192, 195..196]));
    assert!(rows.spans(64..128).next().is_none());
    assert!(rows.spans(63..63).next().is_none());
    assert_eq!(rows.spans(129..usize::MAX).next_back(), Some(195..201));
}

#[test]
fn restored_order_preserves_display_order_and_selection_across_bitmap_boundaries() {
    let job = JobContext::none();
    let total = 8193;
    for count in [2, 128, 129, 4096, 4097, 8192, total] {
        let ids: Vec<_> = (0..count).map(|i| i * (total - 1) / (count - 1)).collect();
        let displayed = RowSet::matches(ids.iter().rev().copied().collect(), total, &job).unwrap();
        let source = displayed.in_source_order(total, &job).unwrap();
        assert!(source.iter().eq(ids.iter().copied()));
        assert!(displayed.iter().eq(ids.iter().rev().copied()));
        for (rows, first, last) in [(&source, 0, total - 1), (&displayed, total - 1, 0)] {
            let index = RowIndex::new(total, rows, &job).unwrap();
            assert!((0..=total)
                .filter(|&id| index.contains(id))
                .eq(ids.iter().copied()));
            assert!(index.heap_bytes() <= count.min(total.div_ceil(64)) * size_of::<u64>());
            for repeats in [1, 3] {
                let mut request = [last, first, last].repeat(repeats);
                let mut selected = rows.clone();
                let include = || SelectionMode::Include { unfiltered: false };
                selected.select(request.clone(), include(), &job).unwrap();
                assert!(selected.iter().eq([first, last]));
                request.push(total);
                assert_eq!(rows.reconcile(&request, &job).unwrap(), [first, last]);
                assert!(matches!(
                    rows.clone().select(request, include(), &job),
                    Err(AppError::StaleResult(_))
                ));
            }
            assert_eq!(rows.position(last, &job).unwrap(), Some(count - 1));
            assert_eq!(rows.reconcile(&[last], &job).unwrap(), [last]);
            assert!(rows.reconcile(&[total], &job).unwrap().is_empty());
        }
    }
}
