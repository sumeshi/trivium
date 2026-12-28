use std::collections::HashMap;

use crate::{error::AppError, jobs::JobContext};

use super::{HistogramTagBreakdown, HistogramTagSeries, MAX_HISTOGRAM_BUCKETS};

const VISIBLE_TAGS: usize = 6;
const MAX_TAG_COUNTERS: usize = VISIBLE_TAGS * MAX_HISTOGRAM_BUCKETS;
const MAX_DISTINCT_TAGS: usize = 16_384;

#[derive(Default)]
struct TagRank {
    rows: u64,
    last_position: Option<usize>,
    counts: Vec<u64>,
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
            // Short histograms can track more candidates and avoid replaying timestamps.
            let track = (self.ranks.len() + 1) * self.untagged.len() <= MAX_TAG_COUNTERS;
            let rank = self.ranks.entry(tag).or_insert_with(|| TagRank {
                counts: if track {
                    vec![0; self.untagged.len()]
                } else {
                    Vec::new()
                },
                ..TagRank::default()
            });
            if rank.last_position != Some(position) {
                rank.rows += 1;
                if let Some(count) = rank.counts.get_mut(bucket) {
                    *count += 1;
                }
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
        scan: impl FnOnce(&mut dyn FnMut(usize, &[String])) -> Result<(), AppError>,
        job: &JobContext,
    ) -> Result<HistogramTagBreakdown, AppError> {
        let mut ranked: Vec<_> = self.ranks.into_iter().collect();
        ranked.sort_unstable_by(|(name, rank), (other, other_rank)| {
            other_rank
                .rows
                .cmp(&rank.rows)
                .then_with(|| name.cmp(other))
        });
        let omitted_tags = ranked.len().saturating_sub(VISIBLE_TAGS);
        ranked.truncate(VISIBLE_TAGS);
        let mut series = Vec::with_capacity(ranked.len());
        let mut lookup = HashMap::new();
        for (tag, rank) in ranked {
            let mut counts = rank.counts;
            if counts.is_empty() {
                lookup.insert(tag, series.len());
                counts.resize(self.untagged.len(), 0);
            }
            series.push(HistogramTagSeries {
                tag: tag.to_owned(),
                counts,
            });
        }
        if !lookup.is_empty() {
            scan(&mut |bucket, tags| {
                let mut seen = [false; VISIBLE_TAGS];
                for tag in tags {
                    if let Some(&index) = lookup.get(tag.as_str()) {
                        if !seen[index] {
                            series[index].counts[bucket] += 1;
                            seen[index] = true;
                        }
                    }
                }
            })?;
        }
        job.check_cancelled()?;
        Ok(HistogramTagBreakdown {
            series,
            untagged: self.untagged,
            omitted_tags,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_top_tags_only_need_replay_when_bucket_counts_exceed_the_budget() {
        let first = [
            "beta", "alpha", "epsilon", "eta", "gamma", "Alpha", "zeta", "theta",
        ]
        .map(str::to_owned);
        let second = ["zeta", "zeta"].map(str::to_owned);
        for (buckets, needs_replay) in [(2, false), (MAX_HISTOGRAM_BUCKETS, true)] {
            let mut counts = TagCounts::new(buckets);
            counts.record(0, 0, &first).unwrap();
            counts.record(1, 1, &second).unwrap();
            let mut replayed = false;
            let result = counts
                .finish(
                    |record| {
                        replayed = true;
                        record(0, &first);
                        record(1, &second);
                        Ok(())
                    },
                    &JobContext::none(),
                )
                .unwrap();
            assert_eq!(replayed, needs_replay);
            let names: Vec<_> = result
                .series
                .iter()
                .map(|series| series.tag.as_str())
                .collect();
            assert_eq!(names, ["zeta", "Alpha", "alpha", "beta", "epsilon", "eta"]);
            assert_eq!(result.series[0].counts[..2], [1, 1]);
            assert_eq!(result.omitted_tags, 2);
            assert_eq!(result.untagged, vec![0; buckets]);
        }
    }
}
