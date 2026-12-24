use std::collections::HashMap;

use crate::jobs::JobContext;

use super::{HistogramTagBreakdown, HistogramTagSeries};

const VISIBLE_TAGS: usize = 6;
const MAX_DISTINCT_TAGS: usize = 16_384;

#[derive(Default)]
struct TagRank {
    rows: u64,
    last_position: Option<usize>,
}

pub(super) struct TagCounts<'a> {
    ranks: HashMap<&'a str, TagRank>,
    untagged: Vec<u64>,
}

impl<'a> TagCounts<'a> {
    pub(super) fn new(buckets: usize) -> Self {
        Self {
            ranks: HashMap::new(),
            untagged: vec![0; buckets],
        }
    }

    pub(super) fn record(
        &mut self,
        bucket: usize,
        position: usize,
        tags: &'a [String],
    ) -> Result<(), String> {
        if tags.is_empty() {
            self.untagged[bucket] += 1;
        }
        for tag in tags {
            let rank = self.ranks.entry(tag).or_default();
            if rank.last_position != Some(position) {
                rank.rows += 1;
                rank.last_position = Some(position);
            }
            if self.ranks.len() > MAX_DISTINCT_TAGS {
                return Err(
                    "Too many distinct tags in this timeline. Narrow the results or time window."
                        .into(),
                );
            }
        }
        Ok(())
    }

    pub(super) fn finish(
        self,
        mut count_series: impl FnMut(
            &HashMap<&'a str, usize>,
            &mut [HistogramTagSeries],
        ) -> Result<(), String>,
        job: &JobContext,
    ) -> Result<HistogramTagBreakdown, String> {
        let mut ranked: Vec<_> = self.ranks.into_iter().collect();
        ranked.sort_unstable_by(|(name, rank), (other, other_rank)| {
            other_rank
                .rows
                .cmp(&rank.rows)
                .then_with(|| name.cmp(other))
        });
        let omitted_tags = ranked.len().saturating_sub(VISIBLE_TAGS);
        ranked.truncate(VISIBLE_TAGS);
        let lookup: HashMap<_, _> = ranked
            .iter()
            .enumerate()
            .map(|(index, (name, _))| (*name, index))
            .collect();
        let mut series: Vec<_> = ranked
            .iter()
            .map(|(name, _)| HistogramTagSeries {
                tag: (*name).to_owned(),
                counts: vec![0; self.untagged.len()],
            })
            .collect();
        if !series.is_empty() {
            count_series(&lookup, &mut series)?;
        }
        job.check_cancelled().map_err(|error| error.to_string())?;
        Ok(HistogramTagBreakdown {
            series,
            untagged: self.untagged,
            omitted_tags,
        })
    }
}

pub(super) fn add_series_counts(
    lookup: &HashMap<&str, usize>,
    series: &mut [HistogramTagSeries],
    bucket: usize,
    tags: &[String],
) {
    let mut seen = [false; VISIBLE_TAGS];
    for tag in tags {
        if let Some(&index) = lookup.get(tag.as_str()) {
            if !seen[index] {
                series[index].counts[bucket] += 1;
                seen[index] = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::FlagEntry;

    use crate::analysis::histogram::integer::IntegerBins;

    #[test]
    fn limited_ranking_breaks_ties_by_exact_tag_name() {
        let mut flags = HashMap::new();
        let points = [(1, 0), (2, 1)];
        flags.insert(
            0,
            FlagEntry {
                flag: "".into(),
                memo: None,
                tags: [
                    "beta", "alpha", "epsilon", "zeta", "gamma", "Alpha", "eta", "theta",
                ]
                .map(str::to_owned)
                .to_vec(),
                bookmarked: false,
            },
        );
        flags.insert(
            1,
            FlagEntry {
                tags: vec!["zeta".into()],
                ..flags[&0].clone()
            },
        );
        let mut counts = TagCounts::new(2);
        for index in 0..points.len() {
            counts.record(index, index, &flags[&index].tags).unwrap();
        }
        let bins = IntegerBins::new(1, 2, 2);
        let result = counts
            .finish(
                |lookup, series| {
                    for &(point, row) in &points {
                        let Some(bucket) = bins.index(i128::from(point)) else {
                            continue;
                        };
                        if let Some(entry) = flags.get(&row) {
                            add_series_counts(lookup, series, bucket, &entry.tags);
                        }
                    }
                    Ok(())
                },
                &JobContext::none(),
            )
            .unwrap();
        let names: Vec<_> = result
            .series
            .iter()
            .map(|series| series.tag.as_str())
            .collect();
        assert_eq!(names, ["zeta", "Alpha", "alpha", "beta", "epsilon", "eta"]);
        assert_eq!(result.series[0].counts, [1, 1]);
        assert_eq!(result.omitted_tags, 2);
        assert_eq!(result.untagged, [0, 0]);
    }
}
